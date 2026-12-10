"""Bounded DLQ probe state transitions, export outage and replay budgets."""

import hashlib
import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def dlq(diagnostic, cloud_boundary, monkeypatch, tmp_path):
    m, c = diagnostic('validate_dead_letter_recovery'), cloud_boundary
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.publisher, c.subscriber))
    monkeypatch.setattr(m.time, 'sleep', Mock())
    path = tmp_path / 'receipt.json'
    token = '20261209_abcdef12'
    state = {'token': token, 'names': m.names(token), 'phase': 'ready'}
    path.write_text(json.dumps(state))
    return SimpleNamespace(module=m, cloud=c, path=path, state=state)


def test_prepare_configures_private_versioned_export_and_records_receipt(dlq, monkeypatch):
    m, c = dlq.module, dlq.cloud
    dlq.path.unlink()
    bucket = c.gcs.create_bucket.return_value
    bucket.get_iam_policy.return_value.bindings = []
    api = Mock(return_value={'cloudStorageConfig': {'state': 'ACTIVE'}})
    monkeypatch.setattr(m, 'api', api)
    m.prepare(dlq.path)
    state = m.checked(dlq.path)
    assert state['phase'] == 'ready'
    requested_bucket = c.gcs.create_bucket.call_args.args[0]
    assert requested_bucket.versioning_enabled is True
    assert requested_bucket.iam_configuration.public_access_prevention == 'enforced'
    assert requested_bucket.soft_delete_policy.retention_duration_seconds == 0
    bodies = [call.kwargs['json'] for call in api.call_args_list]
    assert bodies[0]['cloudStorageConfig']['avroConfig']['writeMetadata'] is True
    assert bodies[1]['deadLetterPolicy']['maxDeliveryAttempts'] == 5
    assert c.publisher.create_topic.call_count == 2
    with pytest.raises(ValueError, match='replace'):
        m.prepare(dlq.path)


def test_reject_until_export_repairs_storage_only_after_denial_evidence(dlq, monkeypatch):
    m, c = dlq.module, dlq.cloud
    blob = Mock()
    blob.name, blob.generation = 'messages/v1/' + dlq.state['names']['dead'] + '/batch.avro', 4
    blob.download_as_bytes.return_value = b'export'
    c.gcs.list_blobs.side_effect = [[], [blob]]
    c.gcs.bucket.return_value.get_iam_policy.return_value.bindings = []
    c.subscriber.pull.return_value.received_messages = [SimpleNamespace(delivery_attempt=i, ack_id=str(i)) for i in range(1, 6)]
    monkeypatch.setattr(m, 'api', Mock(return_value={'cloudStorageConfig': {'state': 'PERMISSION_DENIED'}}))
    verify = Mock(return_value=[{'data': b'poison'}])
    monkeypatch.setitem(m.RECOVERY, 'verified_records', verify)
    record, ref = m.reject_until_export(dlq.path, dlq.state, c.http, c.subscriber, c.gcs, require_denied=True)
    assert record['data'] == b'poison'
    assert ref['generation'] == '4' and ref['sha256'] == hashlib.sha256(b'export').hexdigest()
    assert dlq.state['poison_attempts_before_storage_repair'] == [1, 2, 3, 4, 5]
    assert dlq.state['denied_export_verified']['cloudStorageConfig']['state'] == 'PERMISSION_DENIED'
    assert c.subscriber.modify_ack_deadline.call_count == 5
    c.gcs.bucket.return_value.set_iam_policy.assert_called_once()
    verify.assert_called_once_with(b'export', ref['sha256'])


@pytest.mark.parametrize('bad', ['multiple', 'timeout'])
def test_export_rejects_ambiguous_or_missing_poison(dlq, monkeypatch, bad):
    m, c = dlq.module, dlq.cloud
    c.subscriber.pull.return_value.received_messages = []
    blob = Mock()
    blob.name, blob.generation = 'messages/v1/export.avro', 1
    blob.download_as_bytes.return_value = b'export'
    c.gcs.list_blobs.return_value = [blob]
    monkeypatch.setitem(m.RECOVERY, 'verified_records', lambda *_: [{}, {}])
    if bad == 'timeout':
        clock = iter([0, 601])
        monkeypatch.setattr(m.time, 'monotonic', lambda: next(clock))
    with pytest.raises((ValueError, RuntimeError), match='one isolated|timed out'):
        m.reject_until_export(dlq.path, dlq.state, c.http, c.subscriber, c.gcs)


def test_exercise_persists_uncertain_phase_before_first_publish(dlq, monkeypatch):
    m, c = dlq.module, dlq.cloud
    c.gcs.bucket.return_value.get_iam_policy.return_value.bindings = [
        {'role': 'roles/storage.objectCreator'}, {'role': 'roles/storage.legacyBucketReader'}]
    c.publisher.publish.return_value.result.return_value = 'original'
    monkeypatch.setattr(m, 'reject_until_export', Mock(return_value=({'data': b'poison'}, {'name': 'export'})))
    complete = Mock()
    monkeypatch.setattr(m, 'complete_replay', complete)
    m.exercise(dlq.path)
    state = m.checked(dlq.path)
    assert state['phase'] == 'exercising' and state['original_message_id'] == 'original'
    assert c.gcs.bucket.return_value.get_iam_policy.return_value.bindings == [{'role': 'roles/storage.legacyBucketReader'}]
    assert c.publisher.publish.call_args.args[1] == b'\x00original-poison-avro\xff'
    assert m.reject_until_export.call_args.kwargs['require_denied'] is True
    complete.assert_called_once()
    with pytest.raises(ValueError, match='uncertain'):
        m.exercise(dlq.path)


def test_complete_replay_enforces_shared_budget_then_confirms_ledger(dlq, monkeypatch):
    m, c = dlq.module, dlq.cloud
    data = b'\x00original-poison-avro\xff'
    attrs = {'acquisition_id': 'a'*64, 'observation_id': 'b'*64, 'acquisition_key': dlq.state['token'],
             'producer_timestamp': '2026-10-29T10:00:00+00:00'}
    record = {'data': data, 'attributes': attrs, 'message_id': 'poison'}
    root = 'c'*64
    monkeypatch.setitem(m.RECOVERY, 'identity', lambda *_: (root, {}, 'source'))
    second = {'data': data, 'attributes': {**attrs, 'recovery_root': root}}
    monkeypatch.setattr(m, 'reject_until_export', lambda *_: (second, {'name': 'second'}))
    calls = []

    def invoke(*args, **kwargs):
        calls.append((args, kwargs))
        if kwargs.get('key', '').endswith('-blocked'):
            raise ValueError('replay budget exhausted')

    monkeypatch.setattr(m, 'invoke', invoke)
    c.subscriber.pull.return_value.received_messages = [SimpleNamespace(ack_id='accepted',
        message=SimpleNamespace(data=data, attributes={**attrs, 'recovery_attempt': '2'}))]
    ledger = {'attempts': [{'status': 'confirmed'}, {'status': 'confirmed'}]}
    c.gcs.bucket.return_value.blob.return_value.download_as_bytes.return_value = json.dumps(ledger).encode()
    m.complete_replay(dlq.path, dlq.state, c.http, c.gcs, c.publisher, c.subscriber, record, {'name': 'first'})
    final = m.checked(dlq.path)
    assert final['phase'] == 'verified' and final['original_and_replayed_archives_share_budget']
    assert len(calls) == 5 and calls[-1][1]['max_replays'] == 2
    assert final['ledger_root'] == root and final['ledger'] == ledger
    c.subscriber.acknowledge.assert_called_once()


@pytest.mark.parametrize('prior', [False, True])
def test_resume_requires_no_prior_reserved_replay(dlq, monkeypatch, prior):
    m, c = dlq.module, dlq.cloud
    ref = {'name': f'messages/v1/{dlq.state["names"]["dead"]}/batch.avro', 'generation': '4', 'sha256': 'd'*64}
    dlq.state.update(phase='exercising', exports=[ref], denied_export_verified=True)
    dlq.path.write_text(json.dumps(dlq.state))
    monkeypatch.setitem(m.RECOVERY, 'verified_records', Mock(return_value=[{'data': b'poison'}]))
    monkeypatch.setitem(m.RECOVERY, 'identity', lambda *_: ('e'*64, {}, 'source'))
    c.gcs.bucket.return_value.blob.return_value.exists.return_value = prior
    complete = Mock()
    monkeypatch.setattr(m, 'complete_replay', complete)
    if prior:
        with pytest.raises(ValueError, match='already reserved'):
            m.resume(dlq.path)
        complete.assert_not_called()
    else:
        m.resume(dlq.path)
        assert m.checked(dlq.path)['resume_verified_no_prior_replay_ledger']
        complete.assert_called_once()


@pytest.mark.parametrize('unsafe', [None, 'transport', 'bucket', 'prefix', 'notempty'])
def test_cleanup_retains_receipt_on_scope_violation(dlq, unsafe):
    m, c = dlq.module, dlq.cloud
    response = c.http.get.return_value
    response.status_code = 200
    response.json.return_value = {'labels': {'purpose': 'foreign' if unsafe == 'transport' else 'recovery-validation'}}
    bucket = c.gcs.get_bucket.return_value
    bucket.labels = {'purpose': 'foreign' if unsafe == 'bucket' else 'recovery-validation'}
    blob = Mock()
    blob.name, blob.generation = ('foreign' if unsafe == 'prefix' else f'messages/v1/{dlq.state["names"]["dead"]}/export.avro'), 4
    c.gcs.list_blobs.side_effect = [[blob], [blob] if unsafe == 'notempty' else []]
    if unsafe:
        with pytest.raises(ValueError):
            m.cleanup(dlq.path)
        assert not m.checked(dlq.path).get('resources_deleted')
        bucket.delete.assert_not_called()
    else:
        m.cleanup(dlq.path)
        assert m.checked(dlq.path)['resources_deleted']
        blob.delete.assert_called_once_with(if_generation_match=4, timeout=10)
        bucket.delete.assert_called_once_with(timeout=30)


@pytest.mark.parametrize('publish', [False, True])
def test_invoke_passes_exact_export_reference_and_resolves_original_subscription(dlq, monkeypatch, publish):
    m, c = dlq.module, dlq.cloud
    c.subscriber.get_subscription.return_value.topic = 'projects/unit-project/topics/isolated-input'
    ref = {'name': 'messages/v1/isolated-dead-letter/export.avro', 'generation': '7', 'sha256': 'a'*64}
    captured = []
    monkeypatch.setitem(m.RECOVERY, 'main', lambda: captured.append(sys.argv[:]))
    m.invoke(c.gcs, c.publisher, c.subscriber, ref, 'private-archive', publish=publish, key='operator-key', max_replays=2)
    argv = captured[0]
    assert argv[:2] == ['replay_dead_letters.py', 'gs://private-archive/' + ref['name']]
    assert argv[argv.index('--generation') + 1] == '7'
    assert argv[argv.index('--sha256') + 1] == 'a'*64
    if publish:
        assert argv[argv.index('--topic') + 1] == 'projects/unit-project/topics/isolated-input'
        assert argv[argv.index('--max-replays') + 1] == '2'
        assert argv[argv.index('--ledger-bucket') + 1] == m.LEDGER_BUCKET
        assert c.subscriber.get_subscription.call_args.kwargs['request']['subscription'].endswith('/isolated-input-sub')
    else:
        c.subscriber.get_subscription.assert_not_called()
        assert '--publish' not in argv


def test_pubsub_api_enforces_timeout_and_propagates_denial(dlq):
    m, c = dlq.module, dlq.cloud
    response = c.http.request.return_value
    response.content = b'{}'
    response.json.return_value = {'state': 'ACTIVE'}
    assert m.api(c.http, 'GET', 'projects/p/subscriptions/s') == {'state': 'ACTIVE'}
    c.http.request.assert_called_once_with('GET', 'https://pubsub.googleapis.com/v1/projects/p/subscriptions/s', timeout=30)
    response.content = b''
    assert m.api(c.http, 'DELETE', 'projects/p/subscriptions/s') == {}
    response.raise_for_status.side_effect = RuntimeError('denied')
    with pytest.raises(RuntimeError, match='denied'):
        m.api(c.http, 'GET', 'projects/p/subscriptions/s')
