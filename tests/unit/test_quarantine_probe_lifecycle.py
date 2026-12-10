"""Probe fixture contracts and reconciliation, with encoded supplier messages."""

import base64
import hashlib
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def quarantine(diagnostic, cloud_boundary, object_store, monkeypatch, tmp_path):
    m, c = diagnostic('validate_quarantine'), cloud_boundary
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.publisher, c.subscriber))
    monkeypatch.setattr(m, 'credentials', lambda: 'operator')
    monkeypatch.setattr(m, 'grant', Mock())
    path = tmp_path / 'receipt.json'
    function = {}

    def api(_, method, url, **kwargs):
        if method == 'POST' and 'storage.googleapis' in url:
            object_store.bucket(kwargs['json']['name']).labels = kwargs['json']['labels']
            return {}
        if method == 'POST' and 'cloudfunctions' in url:
            function.update(kwargs['json'])
            return {'name': 'operations/create', 'done': True}
        if method == 'GET' and 'cloudfunctions' in url:
            return {**function, 'state': 'ACTIVE', 'serviceConfig': {'service': 'projects/p/services/probe', 'uri': 'https://probe.test', 'revision': 'probe-rev'}}
        raise AssertionError((method, url))

    monkeypatch.setattr(m, 'api', Mock(side_effect=api))
    c.bq.get_table.return_value.schema = [c.sdk.SchemaField('date', 'DATE'), c.sdk.SchemaField('oil_price', 'FLOAT64')]
    return SimpleNamespace(module=m, cloud=c, store=object_store, path=path)


def test_prepare_uses_exact_candidate_and_routes_sink_fault_to_isolated_table(quarantine):
    p = quarantine
    m, c = p.module, p.cloud
    m.prepare(p.path)
    state = m.checked(p.path)
    assert state['phase'] == 'ready' and state['production_writes'] is False
    assert c.bq.create_table.call_count == 4
    invalid = c.bq.create_table.call_args_list[2].args[0]
    assert invalid.value.endswith('.invalid_oil_schema')
    assert next(f for f in invalid.schema if f.name == 'oil_price').field_type == 'BOOL'
    source = state['source']
    assert hashlib.sha256(p.store.bucket(source['bucket']).blob(source['object'], generation=source['generation']).download_as_bytes()).hexdigest() == source['sha256']
    create = next(call for call in m.api.call_args_list if call.args[1] == 'POST' and 'cloudfunctions' in call.args[2])
    routes = json.loads(create.kwargs['json']['serviceConfig']['environmentVariables']['INGESTION_ROUTES'])
    assert len(routes) == 4 and all(v['table'].startswith(state['names']['dataset'] + '.') for v in routes.values())
    assert c.subscriber.create_subscription.call_count == 4
    for call in c.subscriber.create_subscription.call_args_list:
        push = call.kwargs['request']['push_config']
        assert push['oidc_token']['audience'] == push['push_endpoint']
    with pytest.raises(ValueError, match='overwrite'):
        m.prepare(p.path)


@pytest.mark.parametrize('creator', [False, True])
def test_storage_policy_removes_broad_runtime_grants_but_keeps_other_members(quarantine, creator):
    m = quarantine.module
    bucket = quarantine.store.bucket('test')
    member = 'serviceAccount:' + m.RUNTIME
    bucket.policy.bindings = [{'role': 'roles/storage.objectAdmin', 'members': {member, 'other'}},
                              {'role': 'roles/storage.objectCreator', 'members': {member}}]
    m.storage_access(bucket, creator)
    assert bucket.policy.version == 3
    assert bucket.policy.bindings[0] == {'role': 'roles/storage.objectAdmin', 'members': {'other'}}
    grants = [b for b in bucket.policy.bindings if member in b['members']]
    assert {b['role'] for b in grants} == {'roles/storage.objectViewer', *(['roles/storage.objectCreator'] if creator else [])}
    assert all("/objects/quarantine/v1/" in b['condition']['expression'] for b in grants)


@pytest.mark.parametrize('corrupt', [False, True])
def test_exercise_accounts_for_every_accepted_and_quarantined_envelope(quarantine, monkeypatch, corrupt):
    p = quarantine
    m, c = p.module, p.cloud
    m.prepare(p.path)
    state = m.checked(p.path)
    wires = {}

    def publish(topic, data, **attributes):
        identity = attributes['acquisition_id']
        message_id = 'message-' + str(len(wires))
        wires[identity] = (data, message_id)
        return SimpleNamespace(result=lambda **_: message_id)

    c.publisher.publish.side_effect = publish
    c.bq.get_dataset.return_value.access_entries = []
    monkeypatch.setattr(m, 'api', Mock(return_value={'entries': [{'jsonPayload': {'event': 'ingestion_retry'}}]}))
    bucket = p.store.bucket(state['names']['bucket'])
    generated = False
    original_list = bucket.list_blobs

    def list_blobs(**kwargs):
        nonlocal generated
        current = m.checked(p.path)
        if not generated:
            generated = True
            for case, evidence in current['cases'].items():
                if case.startswith('healthy_') or case == 'sink_denied_then_recovered':
                    continue
                wire, message = wires[evidence['acquisition_id']]
                envelope = json.dumps({'subscription': evidence['subscription'], 'message': {'messageId': message,
                                      'data': base64.b64encode(wire).decode()}}).encode()
                document = {'acquisition_id': evidence['acquisition_id'], 'envelope_base64': base64.b64encode(envelope).decode(),
                            'input_sha256': hashlib.sha256(envelope).hexdigest(), 'envelope_complete': True,
                            'pubsub_message_id': message, 'disposition': 'quarantined', 'error_category': 'sink',
                            'error_details': {'reason_codes': ['invalid']}}
                data = json.dumps(document).encode()
                digest = 'wrong' if corrupt else hashlib.sha256(data).hexdigest()
                bucket.blob('quarantine/v1/' + evidence['acquisition_id'] + '/' + digest + '.json').upload_from_string(data, if_generation_match=0)
        return original_list(**kwargs)

    bucket.list_blobs = list_blobs

    def query(sql, **kwargs):
        current = m.checked(p.path)
        feed = next(feed for feed, table in m.TABLES.items() if sql.endswith('.' + table + '`'))
        rows = [{'acquisition_id': ev['acquisition_id']} for name, ev in current['cases'].items()
                if ev['feed'] == feed and (name.startswith('healthy_') or name == 'sink_denied_then_recovered')]
        return SimpleNamespace(result=lambda **_: rows)

    c.bq.query.side_effect = query
    if corrupt:
        with pytest.raises(AssertionError):
            m.exercise(p.path)
        assert m.checked(p.path)['phase'] == 'ready'
    else:
        m.exercise(p.path)
        final = m.checked(p.path)
        assert final['phase'] == 'passed' and final['accounted_cases'] == 15
        assert final['accepted'] == 4 and final['quarantined'] == 11
        assert final['exact_envelopes_and_checksums_verified']
        assert c.bq.update_dataset.call_count == 1
        assert c.publisher.publish.call_count == 15


@pytest.mark.parametrize('bad', [None, 'transport', 'function', 'bucket', 'dataset', 'object', 'missing'])
def test_cleanup_never_deletes_foreign_resources(quarantine, monkeypatch, bad):
    p = quarantine
    m, c = p.module, p.cloud
    m.prepare(p.path)
    state = m.checked(p.path)
    bucket = p.store.bucket(state['names']['bucket'])
    bucket.blob('foreign/secret' if bad == 'object' else 'quarantine/v1/record.json').upload_from_string(b'evidence', if_generation_match=0)
    if bad == 'bucket':
        bucket.labels = {'purpose': 'foreign'}
    c.bq.get_dataset.return_value.labels = {'purpose': m.LABELS['purpose'], 'token': 'foreign' if bad == 'dataset' else state['token']}
    if bad == 'missing':
        c.bq.get_dataset.side_effect = c.NotFound()
        bucket.objects.clear()
        bucket.live.clear()
        bucket.deleted = True
    deleted_function = False
    transport_deletes = []

    def api(_, method, url, **kwargs):
        nonlocal deleted_function
        if '/functions/' in url:
            if method == 'DELETE':
                deleted_function = True
                return {'done': True}
            return None if deleted_function else {'labels': {'purpose': 'foreign' if bad == 'function' else m.LABELS['purpose']}}
        if method == 'GET':
            return {'labels': {'purpose': 'foreign' if bad == 'transport' else m.LABELS['purpose']}}
        assert method == 'DELETE'
        transport_deletes.append(url)
        return {}

    monkeypatch.setattr(m, 'api', api)
    if bad not in (None, 'missing'):
        with pytest.raises(ValueError):
            m.cleanup(p.path)
        assert not m.checked(p.path).get('resources_deleted')
        if bad == 'transport':
            assert transport_deletes == []
    else:
        m.cleanup(p.path)
        assert m.checked(p.path)['resources_deleted']
        assert bucket.deleted and len(transport_deletes) == 8
