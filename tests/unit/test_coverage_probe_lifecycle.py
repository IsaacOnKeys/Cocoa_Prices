"""Validate producer-probe orchestration using encoded Avro fixture messages."""

import hashlib
import io
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import fastavro
import pytest


@pytest.fixture
def coverage_probe(diagnostic, cloud_boundary, monkeypatch):
    m = diagnostic('validate_coverage')
    c = cloud_boundary
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.publisher, c.subscriber))
    monkeypatch.setattr(m, 'api', Mock(return_value={'name': 'operations/create', 'done': True}))
    monkeypatch.setattr(m, 'grant', Mock())
    buckets = {}

    def bucket(name):
        if name not in buckets:
            value = Mock()
            value.name = name
            value.get_iam_policy.return_value.bindings = []
            value.objects = {}

            def blob(key, generation=None):
                if key not in value.objects:
                    obj = Mock()
                    obj.name, obj.bucket, obj.generation = key, value, 7
                    obj.upload_from_string.side_effect = lambda data, **_: setattr(obj, 'data', data.encode() if isinstance(data, str) else data)
                    obj.download_as_bytes.side_effect = lambda **_: obj.data
                    value.objects[key] = obj
                return value.objects[key]

            value.blob.side_effect = blob
            buckets[name] = value
        return buckets[name]

    c.gcs.bucket.side_effect = bucket
    live = {'function': {'name': 'projects/p/locations/r/functions/isolated', 'labels': m.LABELS,
                         'serviceConfig': {'service': 'projects/p/services/probe', 'environmentVariables': {'TOKEN': 'same'}}},
            'subscription': {'name': 'projects/p/subscriptions/transport'}}
    monkeypatch.setattr(m, 'topology', lambda *_: live)
    return SimpleNamespace(module=m, cloud=c, buckets=buckets, live=live)


def test_prepare_packages_current_bytes_and_seeds_outage_frontier(coverage_probe, tmp_path):
    p = coverage_probe
    m, c = p.module, p.cloud
    path = tmp_path / 'receipt.json'
    m.prepare(path)
    state = m.checked(path)
    assert state['phase'] == 'ready' and state['production_writes'] is False
    assert state['members_sha256'] == {name: hashlib.sha256(data).hexdigest() for name, data in m.source_inputs().items()}
    source = state['source']
    assert hashlib.sha256(c.gcs.bucket(source['bucket']).blob(source['object']).data).hexdigest() == source['sha256']
    assert c.publisher.create_topic.call_count == 4
    assert c.subscriber.create_subscription.call_count == 3
    seeds = p.buckets[state['names']['buckets']['state']].objects
    assert len(seeds) == 3
    for blob in seeds.values():
        doc = json.loads(blob.data)
        assert doc['window_end'] == state['simulated_previous_frontier']
    body = m.api.call_args.kwargs['json']
    assert body['serviceConfig']['maxInstanceCount'] == 1
    assert body['eventTrigger']['retryPolicy'] == 'RETRY_POLICY_DO_NOT_RETRY'
    with pytest.raises(ValueError, match='overwrite'):
        m.prepare(path)


@pytest.mark.parametrize('bad_phase', [None, 'exercised', 'cases'])
def test_refresh_preserves_environment_transport_and_prior_source(coverage_probe, tmp_path, bad_phase):
    p = coverage_probe
    m = p.module
    path = tmp_path / 'receipt.json'
    m.prepare(path)
    before = m.checked(path)
    if bad_phase:
        if bad_phase == 'cases':
            before['cases'] = {'cocoa': {}}
        else:
            before['phase'] = bad_phase
        m.save(path, before)
        with pytest.raises(ValueError, match='unexercised'):
            m.refresh(path)
        return
    original = m.source_inputs
    monkey_contents = {**original(), 'fixture.txt': b'changed fixture'}
    # Patch only this module boundary and restore even if an assertion fails.
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(m, 'source_inputs', lambda: monkey_contents)
        m.refresh(path)
    after = m.checked(path)
    assert after['prior_sources'] == [before['source']]
    assert after['source']['sha256'] != before['source']['sha256']
    assert after['members_sha256']['fixture.txt'] == hashlib.sha256(b'changed fixture').hexdigest()
    assert m.api.call_args.kwargs['params'] == {'updateMask': 'build_config.source'}
    assert set(m.api.call_args.kwargs['json']) == {'buildConfig'}


def test_exercise_reconciles_corrected_revisions_and_one_partial_batch(coverage_probe, tmp_path, monkeypatch):
    p = coverage_probe
    m, c = p.module, p.cloud
    path = tmp_path / 'receipt.json'
    m.prepare(path)
    state = m.checked(path)
    p.live['function']['buildConfig'] = {'source': {'storageSource': state['source']}}
    policy = m.runpy.run_path(str(m.ROOT / 'functions/shared/request_policy.py'))
    queues = {}
    for feed, source in m.SOURCES.items():
        schema = json.loads((m.ROOT / f'schemas/{feed}_schema.avsc').read_text())
        measurements = {'cocoa': {'cocoa_price': 5000.0}, 'oil': {'oil_price': 70.0},
                        'weather': {'precipitation': 2.0, 'soil_moisture': 0.4}}[feed]
        observed = '2026-12-01'
        messages = []
        for case in ('live', 'fixture_initial', 'source_failure', 'partial_publish', 'fixture_corrected'):
            values = {**measurements}
            if case in ('fixture_corrected', 'partial_publish'):
                values[next(iter(values))] += 1 if case == 'fixture_corrected' else 2
            revision = policy['observation_identity'](source, observed, values)
            accepted = case not in ('source_failure', 'partial_publish')
            acquisition = 'fixture' if case.startswith('fixture_') else case
            result = {'accepted': accepted, 'target_date': observed,
                      'receipt': {'published': 1, 'observations': [{'date': observed, 'observation_id': revision}],
                                  'stage': 'publish_acknowledged', 'acquisition_id': acquisition,
                                  'window_start': (datetime.now(timezone.utc).date()-timedelta(days=35)).isoformat()},
                      'before': {'frontier': 'unchanged'}, 'after': {'frontier': 'unchanged'}, 'controlled_publish_attempts': 2}
            obj = c.gcs.bucket(state['names']['buckets']['state']).blob(f'probe-results/{feed}/{case}.json')
            obj.data = json.dumps(result).encode()
            obj.exists.return_value = True
            if case != 'source_failure':
                row = {'date': observed, **values, 'ingestion_time': '2026-12-09T10:00:00Z', 'raw_payload': '{}'}
                stream = io.BytesIO()
                fastavro.schemaless_writer(stream, schema, row)
                messages.append(SimpleNamespace(ack_id=case, message=SimpleNamespace(data=stream.getvalue(),
                    attributes={'acquisition_id': acquisition, 'observation_id': revision}, message_id=case)))
        queues[state['names']['subscriptions'][feed]] = messages
    c.subscriber.pull.side_effect = lambda request, **_: SimpleNamespace(received_messages=queues[request['subscription'].rsplit('/', 1)[1]])
    m.exercise(path)
    result = m.checked(path)
    assert result['phase'] == 'passed' and result['failed_batches_preserved_coverage']
    assert c.subscriber.acknowledge.call_count == 3
    assert c.publisher.publish.call_count == 15
    assert all(r['expected_revisions'] == 3 and r['controlled_partial_revisions'] == 1 for r in result['reconciliation'].values())
    # A resumed exercise uses saved cases and deliveries without publishing again.
    c.publisher.publish.reset_mock()
    c.subscriber.pull.reset_mock()
    m.exercise(path)
    c.publisher.publish.assert_not_called()
    c.subscriber.pull.assert_not_called()


@pytest.mark.parametrize('bad', [None, 'function', 'transport', 'bucket', 'object', 'dataset', 'missing'])
def test_cleanup_checks_every_disposable_resource_boundary(diagnostic, cloud_boundary, object_store, monkeypatch, tmp_path, bad):
    m, c = diagnostic('validate_coverage'), cloud_boundary
    token = '20261209_abcdef12'
    n = m.names(token)
    source = {'bucket': f'gcf-v2-sources-{m.NUMBER}-{m.REGION}', 'sha256': 'a'*64,
              'object': n['function'] + '/probe-' + 'a'*64 + '.zip', 'generation': '1'}
    state = {'token': token, 'names': n, 'source': source, 'prior_sources': [source],
             'transport': f'projects/{m.PROJECT}/subscriptions/eventarc-{m.REGION}-{n["function"]}-123',
             'replay_dataset': m.PROJECT + '.raw_replay_validation_' + token}
    path = tmp_path / 'receipt.json'
    m.save(path, state)
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.publisher, c.subscriber))
    ingestion = diagnostic('validate_ingestion')
    monkeypatch.setattr(ingestion, 'credentials', lambda: 'operator')
    c.bq.get_dataset.return_value.labels = {'purpose': 'foreign' if bad == 'dataset' else 'raw-replay-validation'}
    if bad == 'missing':
        c.bq.get_dataset.side_effect = c.NotFound()
    for name in n['buckets'].values():
        bucket = object_store.bucket(name)
        bucket.labels = {'purpose': 'foreign' if bad == 'bucket' else m.LABELS['purpose']}
        bucket.blob('foreign/secret' if bad == 'object' else 'daily-inputs/v1/record.json').upload_from_string(b'evidence', if_generation_match=0)
    object_store.bucket(source['bucket']).blob(source['object']).upload_from_string(b'package', if_generation_match=0)
    function_deleted = False

    def api(_, method, url, **kwargs):
        nonlocal function_deleted
        if '/functions/' in url:
            if method == 'DELETE':
                function_deleted = True
                return {'done': True}
            return None if function_deleted else {'labels': {'purpose': 'foreign' if bad == 'function' else m.LABELS['purpose']}}
        if '/subscriptions/eventarc-' in url:
            return None
        if method == 'GET':
            return {'labels': {'purpose': 'foreign' if bad == 'transport' else m.LABELS['purpose']}}
        return {}

    monkeypatch.setattr(m, 'api', api)
    if bad not in (None, 'missing'):
        with pytest.raises(ValueError):
            m.cleanup(path)
        assert not m.checked(path).get('resources_deleted')
    else:
        m.cleanup(path)
        assert m.checked(path)['resources_deleted']
        assert all(object_store.bucket(name).deleted for name in n['buckets'].values())
        assert not object_store.bucket(source['bucket']).blob(source['object']).exists()
