"""Credential-free tests for the ingestion acceptance probe and evidence gates."""

import io
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import fastavro
import pytest


@pytest.fixture
def ingestion_probe(diagnostic, cloud_boundary, monkeypatch, tmp_path):
    m, c = diagnostic('validate_ingestion'), cloud_boundary
    path = tmp_path / 'receipt.json'
    m.prepare(path, 'operator')
    state = m.checked_state(path)
    routes = {sub: {'feed': feed, 'table': state['dataset'] + '.' + m.TABLES[feed]} for feed, sub in state['subscriptions'].items()}
    response = Mock()
    response.json.return_value = {'state': 'ACTIVE', 'serviceConfig': {'uri': 'https://probe.test',
        'environmentVariables': {'INGESTION_ROUTES': json.dumps(routes)}}}
    vm = Mock()
    vm.json.return_value = {'status': 'TERMINATED'}
    c.http.get.side_effect = [response, vm]
    monkeypatch.setattr(m.time, 'sleep', Mock())
    return SimpleNamespace(module=m, cloud=c, path=path, state=state)


def test_prepare_records_names_before_creating_expiring_tables(ingestion_probe):
    p = ingestion_probe
    m, c = p.module, p.cloud
    assert c.bq.create_table.call_count == 3 and c.publisher.create_topic.call_count == 3
    dataset = c.bq.create_dataset.call_args.args[0]
    assert dataset.default_table_expiration_ms == 86400000
    assert dataset.labels['purpose'] == 'ingestion-validation'
    routes = json.loads(p.path.with_suffix('.tfvars.json').read_text())['ingestion_validation_routes']
    m.check_routes(routes, p.state)
    for call in c.bq.create_table.call_args_list:
        assert {'producer_acquired_at', 'consumer_received_at', 'delivery_id', 'observation_id'} <= {f.name for f in call.args[0].schema}
    with pytest.raises(ValueError, match='replace'):
        m.prepare(p.path, 'operator')


def test_exercise_requires_stopped_vm_and_unauthenticated_denial_before_publish(ingestion_probe, monkeypatch):
    p = ingestion_probe
    m, c = p.module, p.cloud
    import requests

    monkeypatch.setattr(requests, 'post', Mock(return_value=SimpleNamespace(status_code=403)))
    monkeypatch.setattr(m, 'read_logs', lambda *_: [{'event': 'ingestion_retry', 'error_type': 'HTTPError'}])
    c.publisher.publish.return_value.result.return_value = 'message'
    c.bq.query.return_value.result.return_value = [{'n': 0}]
    c.bq.get_dataset.return_value.access_entries = []
    verify = Mock()
    monkeypatch.setattr(m, 'verify', verify)
    m.exercise(p.path, 'operator')
    state = m.checked_state(p.path)
    assert state['vm_stopped'] and state['unauthenticated_denied'] and state['initial_sink_rows'] == 0
    assert state['production_writes'] == 0
    assert c.subscriber.create_subscription.call_count == 3
    assert c.publisher.publish.call_count == 6
    # Inspect the wire payload rather than trusting publication call counts.
    for call in c.publisher.publish.call_args_list:
        feed = next(f for f in m.TABLES if call.args[0].endswith('-' + f))
        row = fastavro.schemaless_reader(io.BytesIO(call.args[1]), json.loads((m.ROOT / f'schemas/{feed}_schema.avsc').read_text()))
        assert json.loads(row['raw_payload'])['validation'] == state['token']
        assert row['date'] in ('2026-10-20', '2026-10-21')
        assert all(row[field] == (None if row['date'] == '2026-10-21' else value) for field, value in m.MEASUREMENTS[feed].items())
    verify.assert_called_once_with(p.path, 'operator')


def test_verify_reconciles_values_and_requires_retry_plus_acceptance_logs(ingestion_probe, monkeypatch):
    p = ingestion_probe
    m, c = p.module, p.cloud
    state = {**p.state, 'vm_stopped': True, 'unauthenticated_denied': True, 'initial_sink_rows': 0, 'initial_delivery_id': 'a'*64}
    p.path.write_text(json.dumps(state))

    def query(sql):
        feed = next(feed for feed, table in m.TABLES.items() if '.' + table + '`' in sql)
        rows = [{'date': day, 'raw_payload': json.dumps({'validation': state['token']}),
                 **{field: None if day == '2026-10-21' else value for field, value in m.MEASUREMENTS[feed].items()}}
                for day in ('2026-10-20', '2026-10-21')]
        return SimpleNamespace(result=lambda: rows)

    c.bq.query.side_effect = query
    monkeypatch.setattr(m, 'read_logs', lambda *_: [{'event': 'ingestion_accepted'}, {'event': 'ingestion_retry', 'error_type': 'HTTPError'}])
    m.verify(p.path, 'operator')
    final = m.checked_state(p.path)
    assert final['passed'] and final['sink_denial_recovered']
    assert final['rows_by_feed'] == {'cocoa': 2, 'oil': 2, 'weather': 2}


def test_timestamp_probe_checks_normalization_and_separate_replay_receipts(ingestion_probe):
    p = ingestion_probe
    m, c = p.module, p.cloud
    p.state.update(passed=True, vm_stopped=True)
    p.path.write_text(json.dumps(p.state))
    rows = {feed: [] for feed in m.TABLES}
    source = datetime(2026, 10, 20, 10, 15, 30, tzinfo=timezone.utc)
    tick = 0

    def publish(topic, data, **kwargs):
        nonlocal tick
        tick += 1
        feed = next(feed for feed in m.TABLES if topic.endswith('-' + feed))
        row = fastavro.schemaless_reader(io.BytesIO(data), json.loads((m.ROOT / f'schemas/{feed}_schema.avsc').read_text()))
        case = json.loads(row['raw_payload'])['timestamp_case']
        acquired = source if case in ('offset', 'replay') or case == 'naive' and feed == 'weather' else None
        status = {'offset': 'valid', 'replay': 'valid', 'missing': 'missing', 'invalid': 'invalid', 'future': 'future',
                  'naive': 'legacy_naive_utc' if feed == 'weather' else 'invalid'}[case]
        rows[feed].append({**row, 'producer_timestamp_raw': row['ingestion_time'], 'producer_acquired_at': acquired,
                           'ingestion_time': acquired, 'timestamp_status': status,
                           'consumer_received_at': source + timedelta(seconds=tick), 'source_published_at': None})
        return SimpleNamespace(result=lambda **_: 'message')

    c.publisher.publish.side_effect = publish
    c.bq.query.side_effect = lambda sql: SimpleNamespace(result=lambda: rows[next(feed for feed, table in m.TABLES.items() if '.' + table + '`' in sql)])
    m.exercise_timestamps(p.path, 'operator')
    final = m.checked_state(p.path)
    assert final['timestamp_checks_passed']
    assert all(cases['replay'] == 2 and len(cases) == 6 for cases in final['timestamp_case_counts'].values())


@pytest.mark.parametrize('missing', [False, True])
def test_cleanup_handles_already_absent_transport(ingestion_probe, missing):
    p = ingestion_probe
    m, c = p.module, p.cloud
    if missing:
        c.subscriber.delete_subscription.side_effect = c.NotFound()
        c.publisher.delete_topic.side_effect = c.NotFound()
    m.cleanup(p.path, 'operator')
    assert m.checked_state(p.path)['isolated_resources_deleted']
    assert c.subscriber.delete_subscription.call_count == 3
    c.bq.delete_dataset.assert_called_once_with(p.state['dataset'], delete_contents=True, not_found_ok=True)


def test_logs_strip_unapproved_fields_and_validate_identity(ingestion_probe):
    p = ingestion_probe
    m, c = p.module, p.cloud
    c.http.post.return_value.json.return_value = {'entries': [{'timestamp': 'now', 'resource': {'labels': {'revision_name': 'revision'}},
        'jsonPayload': {'event': 'ingestion_retry', 'error_type': 'HTTPError', 'private_payload': 'secret'}}]}
    assert m.read_logs('operator', 'a'*64) == [{'timestamp': 'now', 'revision': 'revision', 'event': 'ingestion_retry', 'error_type': 'HTTPError'}]
    assert c.http.post.call_args.kwargs['json']['pageSize'] == 100
    with pytest.raises(ValueError, match='identity'):
        m.read_logs('operator', 'injected" OR true')
