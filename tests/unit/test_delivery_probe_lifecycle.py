"""Exercise the probe orchestrator without permitting any cloud connections."""

import base64
import hashlib
import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def delivery():
    path = Path(__file__).resolve().parents[2] / 'scripts/diagnostics/validate_delivery.py'
    spec = importlib.util.spec_from_file_location('delivery_lifecycle', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def receipt(delivery, tmp_path):
    token = '20261209_abcdef12'
    path = tmp_path / 'receipt.json'
    state = {'token': token, 'names': delivery.names(token), 'phase': 'ready'}
    path.write_text(json.dumps(state))
    return path


@pytest.mark.parametrize('content,status,missing,expected', [
    (b'', 204, False, {}), (b'{}', 200, False, {'ok': True}),
    (b'error', 404, True, None),
])
def test_api_bounds_and_missing(delivery, content, status, missing, expected):
    response = Mock(content=content, status_code=status)
    response.json.return_value = {'ok': True}
    session = Mock()
    session.request.return_value = response
    assert delivery.api(session, 'GET', 'https://example.test', allow_missing=missing) == expected
    session.request.assert_called_once_with('GET', 'https://example.test', timeout=30)
    assert response.raise_for_status.call_count == (expected is not None)


def test_api_propagates_http_errors(delivery):
    session = Mock()
    session.request.return_value.raise_for_status.side_effect = RuntimeError('denied')
    with pytest.raises(RuntimeError, match='denied'):
        delivery.api(session, 'POST', 'test', json={'safe': True})


@pytest.mark.parametrize('failure', [None, 'error', 'timeout'])
def test_operation_bounded_polling(delivery, monkeypatch, failure):
    clock = iter([0, 601] if failure == 'timeout' else [0, 1])
    monkeypatch.setattr(delivery.time, 'monotonic', lambda: next(clock))
    sleep = Mock()
    monkeypatch.setattr(delivery.time, 'sleep', sleep)
    api = Mock(return_value={'done': True, **({'error': {'code': 403}} if failure == 'error' else {})})
    monkeypatch.setattr(delivery, 'api', api)
    if failure:
        with pytest.raises(RuntimeError, match='timed out' if failure == 'timeout' else 'failed'):
            delivery.operation(None, {'name': 'projects/p/operations/probe'})
    else:
        delivery.operation(None, {'name': 'projects/p/operations/probe'})
        api.assert_called_once_with(None, 'GET', 'https://cloudfunctions.googleapis.com/v2/projects/p/operations/probe')
        sleep.assert_called_once_with(5)
    if failure == 'timeout':
        api.assert_not_called()


@pytest.mark.parametrize('existing', ['absent', 'other', 'same', 'conditional'])
def test_grant_preserves_policy_and_is_idempotent(delivery, monkeypatch, existing):
    policy = {'etag': 'etag', 'bindings': []}
    if existing != 'absent':
        policy['bindings'].append({'role': 'viewer', 'members': ['member' if existing == 'same' else 'other'],
                                   **({'condition': {'title': 'restricted'}} if existing == 'conditional' else {})})
    api = Mock(return_value=policy)
    monkeypatch.setattr(delivery, 'api', api)
    delivery.grant(None, 'resource', 'member', 'viewer')
    assert api.call_count == (1 if existing == 'same' else 2)
    assert policy['etag'] == 'etag'
    assert any(b['role'] == 'viewer' and not b.get('condition') and 'member' in b['members'] for b in policy['bindings'])
    if existing == 'conditional':
        assert policy['bindings'][0]['members'] == ['other']


def test_configure_limits_retry_and_preserves_subscription(delivery, monkeypatch):
    grant, api = Mock(), Mock()
    monkeypatch.setattr(delivery, 'grant', grant)
    monkeypatch.setattr(delivery, 'api', api)
    delivery.configure(None, {'subscription': {'name': 'projects/p/subscriptions/isolated'}}, 'dead')
    body = api.call_args.kwargs['json']
    assert body['updateMask'] == 'retry_policy,dead_letter_policy'
    assert body['subscription']['name'] == 'projects/p/subscriptions/isolated'
    assert body['subscription']['deadLetterPolicy']['maxDeliveryAttempts'] == 5
    assert body['subscription']['retryPolicy'] == {'minimumBackoff': '10s', 'maximumBackoff': '60s'}
    assert [c.args[-1] for c in grant.call_args_list] == ['roles/pubsub.publisher', 'roles/pubsub.subscriber']


@pytest.mark.parametrize('payload,expected', [
    (b'original', True), (b'invalid', False), (b'[]', False), (b'{"data":"!"}', False),
    (json.dumps({'message': {'data': base64.b64encode(b'original').decode()}}).encode(), True),
    (json.dumps({'data': base64.b64encode(b'other').decode()}).encode(), False),
])
def test_payload_verification(delivery, payload, expected):
    assert delivery.original_payload_matches(payload, b'original') is expected


@pytest.mark.parametrize('replay', [False, True])
def test_wait_counter_requires_acceptance_and_replay_identity(delivery, monkeypatch, replay):
    records = [[], [{'scenario': 'transient', 'attempts': 1, 'accepted': False, 'event_ids': ['one']}],
               [{'scenario': 'transient', 'attempts': 2, 'accepted': True, 'event_ids': ['one', 'two']}]]
    monkeypatch.setattr(delivery, 'counters', Mock(side_effect=records))
    monkeypatch.setattr(delivery.time, 'monotonic', lambda: 0)
    monkeypatch.setattr(delivery.time, 'sleep', Mock())
    assert delivery.wait_counter(None, 'isolated/', 'transient', 10, replay=replay)['attempts'] == 2


def test_counter_timeout(delivery, monkeypatch):
    monkeypatch.setattr(delivery.time, 'monotonic', lambda: 11)
    with pytest.raises(RuntimeError, match='bounded'):
        delivery.wait_counter(None, 'isolated/', 'permanent', 10)


def test_exercise_persists_retry_dlq_and_replay_evidence(delivery, receipt, monkeypatch):
    state = json.loads(receipt.read_text())
    data = b'exact deployed package'
    source = {'bucket': f'gcf-v2-sources-{delivery.NUMBER}-{delivery.REGION}', 'sha256': hashlib.sha256(data).hexdigest(), 'generation': '7'}
    source['object'] = state['names']['function'] + '/probe-' + source['sha256'] + '.zip'
    state['source'] = source
    receipt.write_text(json.dumps(state))
    http, gcs, publisher, subscriber = Mock(), Mock(), Mock(), Mock()
    gcs.bucket.return_value.blob.return_value.download_as_bytes.return_value = data
    publisher.publish.return_value.result.side_effect = ['transient', 'poison', 'replay']
    subscriber.pull.return_value.received_messages = [SimpleNamespace(ack_id='ack', message=SimpleNamespace(
        data=b'{"scenario": "permanent"}', message_id='dead', attributes={'source': 'isolated'}))]
    monkeypatch.setattr(delivery, 'clients', lambda: (http, gcs, publisher, subscriber))
    monkeypatch.setattr(delivery, 'topology', lambda *_: {
        'function': {'state': 'ACTIVE', 'buildConfig': {'runtime': 'python311', 'source': {'storageSource': source}},
                     'eventTrigger': {'retryPolicy': 'RETRY_POLICY_RETRY'}},
        'subscription': {'deadLetterPolicy': {'maxDeliveryAttempts': 5},
                         'retryPolicy': {'minimumBackoff': '10s', 'maximumBackoff': '60s'}}})
    transient = {'scenario': 'transient', 'attempts': 2, 'event_ids': ['one'], 'accepted': True}
    permanent = {'scenario': 'permanent', 'attempts': 5, 'event_ids': ['poison'], 'accepted': False, 'acquisition_id': 'stable'}
    replay = {**permanent, 'accepted': True, 'event_ids': ['poison', 'replay']}
    monkeypatch.setattr(delivery, 'wait_counter', Mock(side_effect=[transient, replay]))
    monkeypatch.setattr(delivery, 'counters', lambda *_: [permanent])
    delivery.exercise(receipt)
    final = json.loads(receipt.read_text())
    assert final['phase'] == 'verified'
    assert final['dead_letter']['original_payload_verified'] is True
    assert final['replay']['acquisition_id'] == final['permanent']['acquisition_id']
    assert [c.kwargs['acquisition_key'] for c in publisher.publish.call_args_list] == [
        'transient-' + state['token'], 'permanent-' + state['token'], 'permanent-' + state['token']]
    subscriber.acknowledge.assert_called_once()
    gcs.bucket.return_value.blob.return_value.upload_from_string.assert_called_once_with(
        b'accepted controlled remediation', if_generation_match=0, timeout=10)


def test_exercise_refuses_partial_receipt(delivery, receipt):
    state = json.loads(receipt.read_text())
    state['phase'] = 'exercising'
    receipt.write_text(json.dumps(state))
    with pytest.raises(ValueError, match='partially'):
        delivery.exercise(receipt)


def test_prepare_records_immutable_package_and_reconfigures_transport(delivery, tmp_path, monkeypatch):
    http, gcs, publisher, subscriber = Mock(), Mock(), Mock(), Mock()
    bucket = gcs.bucket.return_value
    bucket.name = f'gcf-v2-sources-{delivery.NUMBER}-{delivery.REGION}'
    blob = bucket.blob.return_value
    blob.generation = 9
    bucket.blob.side_effect = lambda name, **_: (setattr(blob, 'name', name) or blob)
    monkeypatch.setattr(delivery, 'clients', lambda: (http, gcs, publisher, subscriber))
    api = Mock(return_value={'name': 'operations/create', 'done': True})
    monkeypatch.setattr(delivery, 'api', api)
    grant, configure = Mock(), Mock()
    monkeypatch.setattr(delivery, 'grant', grant)
    monkeypatch.setattr(delivery, 'configure', configure)
    before = {'function': {'eventTrigger': {'trigger': 'old', 'retryPolicy': 'RETRY_POLICY_DO_NOT_RETRY'},
                           'serviceConfig': {'service': 'projects/p/locations/r/services/probe'}},
              'subscription': {'name': 'isolated-before'}}
    after = {'function': {'eventTrigger': {'retryPolicy': 'RETRY_POLICY_RETRY'}},
             'subscription': {'name': 'isolated-after'}}
    monkeypatch.setattr(delivery, 'topology', Mock(side_effect=[before, after]))
    path = tmp_path / 'new/receipt.json'
    delivery.prepare(path)
    state = delivery.checked(path)
    assert state['phase'] == 'ready' and state['retry_toggle_kept_transport'] is False
    archive = blob.upload_from_string.call_args.args[0]
    assert hashlib.sha256(archive).hexdigest() == state['source']['sha256']
    assert state['source']['generation'] == '9'
    assert configure.call_count == 2
    patch = api.call_args_list[-1]
    assert patch.args[1] == 'PATCH'
    assert patch.kwargs['json'] == {'eventTrigger': {'retryPolicy': 'RETRY_POLICY_RETRY'}}
    assert publisher.create_topic.call_count == 2
    assert subscriber.create_subscription.call_args.kwargs['request']['expiration_policy'] == {}
    with pytest.raises(ValueError, match='replace'):
        delivery.prepare(path)


def test_topology_resolves_eventarc_transport(delivery, monkeypatch):
    api = Mock(side_effect=[{'eventTrigger': {'trigger': 'projects/p/triggers/t'}},
                            {'transport': {'pubsub': {'subscription': 'projects/p/subscriptions/s'}}},
                            {'name': 'projects/p/subscriptions/s'}])
    monkeypatch.setattr(delivery, 'api', api)
    result = delivery.topology(None, 'isolated')
    assert result['subscription']['name'] == 'projects/p/subscriptions/s'
    assert api.call_args_list[-1].args[-1].endswith('/projects/p/subscriptions/s')


def test_counters_parse_only_scoped_attempt_objects(delivery):
    blob = Mock()
    blob.download_as_bytes.return_value = b'{"attempts":2}'
    storage = Mock()
    storage.list_blobs.return_value = [blob]
    assert delivery.counters(storage, 'probe/') == [{'attempts': 2}]
    storage.list_blobs.assert_called_once_with(delivery.BUCKET, prefix='probe/attempts/', timeout=10)


@pytest.mark.parametrize('unsafe', [None, 'function', 'pubsub', 'prefix', 'pending'])
def test_cleanup_scoped_and_guarded(delivery, receipt, monkeypatch, unsafe):
    state = json.loads(receipt.read_text())
    http, gcs = Mock(), Mock()
    blob = Mock(name='object')
    blob.name, blob.generation = ('production/secret' if unsafe == 'prefix' else state['names']['prefix'] + 'attempts/a.json'), 4
    gcs.list_blobs.return_value = [blob]
    monkeypatch.setattr(delivery, 'clients', lambda: (http, gcs, None, None))
    reads = 0

    def api(_, method, url, **kwargs):
        nonlocal reads
        if '/functions/' in url:
            if method == 'DELETE':
                return {'done': True}
            reads += 1
            if reads == 1 or unsafe == 'pending':
                return {'labels': {'purpose': 'production' if unsafe == 'function' else 'delivery-validation'}}
            return None
        if method == 'GET':
            return {'labels': {'purpose': 'production' if unsafe == 'pubsub' else 'delivery-validation'}}
        return {}

    monkeypatch.setattr(delivery, 'api', api)
    if unsafe:
        with pytest.raises((ValueError, RuntimeError)):
            delivery.cleanup(receipt)
        assert not json.loads(receipt.read_text()).get('resources_deleted')
        blob.delete.assert_not_called()
    else:
        delivery.cleanup(receipt)
        assert json.loads(receipt.read_text())['resources_deleted']
        blob.delete.assert_called_once_with(if_generation_match=4, timeout=10)
