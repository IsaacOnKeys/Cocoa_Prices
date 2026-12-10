"""CLI previews verify the entire pinned archive before any replay request."""

import base64
from datetime import datetime, timezone
import hashlib
import io
import json
import sys
from unittest.mock import Mock

import fastavro
import pytest

from test_dead_letter_recovery import SCHEMA


@pytest.mark.parametrize('publish', [False, True])
def test_daily_replay_cli_verifies_exact_generation_and_can_export_without_publish(diagnostic, cloud_boundary, object_store, monkeypatch, tmp_path, capsys, publish):
    m, c = diagnostic('replay_daily_inputs'), cloud_boundary
    acquired = '2026-12-09T10:00:00+00:00'
    schema = json.loads((m.ROOT / 'schemas/oil_schema.avsc').read_text())
    row = {'date': '2026-12-08', 'oil_price': 70.0, 'ingestion_time': acquired, 'raw_payload': '{}'}
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, schema, row)
    binary = buffer.getvalue()
    attrs = {'googclient_schemaencoding': 'BINARY', 'acquisition_id': 'a'*64,
             'observation_id': m.POLICY['observation_identity']('EIA', row['date'], {'oil_price': 70.0})}
    batch = {'version': 1, 'source': 'EIA', 'stage': 'prepared', 'encoding': 'avro_binary', 'acquisition_id': 'a'*64,
             'acquired_at': acquired, 'fetched_at': acquired, 'window_start': '2026-12-08', 'window_end': '2026-12-09',
             'request': m.POLICY['SOURCE_REQUESTS']['EIA'], 'schema': schema,
             'schema_sha256': hashlib.sha256(m.POLICY['_json_bytes'](schema)).hexdigest(),
             'messages': [{'data': base64.b64encode(binary).decode(), 'sha256': hashlib.sha256(binary).hexdigest(), 'attributes': attrs}]}
    data = json.dumps(batch).encode()
    checksum = hashlib.sha256(data).hexdigest()
    key = 'daily-inputs/v1/EIA/2026-12-09/' + 'a'*64 + '/batches/' + checksum + '.json'
    object_store.bucket('archive').blob(key).upload_from_string(data, if_generation_match=0)
    output = tmp_path / 'records.jsonl'
    args = ['replay', 'gs://archive/' + key, '--generation', '1', '--output', str(output)]
    if publish:
        args += ['--publish', '--topic', 'projects/unit-project/topics/recovery', '--replay-key', 'operator-key']
    monkeypatch.setattr(sys, 'argv', args)
    m.main()
    result = json.loads(capsys.readouterr().out)
    assert result['records_verified'] == 1 and result['replayed'] == int(publish)
    assert json.loads(output.read_text()) == row
    assert c.publisher.publish.call_count == int(publish)
    if publish:
        call = c.publisher.publish.call_args
        assert call.args[1] == binary
        assert call.kwargs['acquisition_id'] == attrs['acquisition_id']
        assert call.kwargs['replay_id'] == hashlib.sha256(b'operator-key').hexdigest()
    with pytest.raises(FileExistsError):
        m.main()


@pytest.mark.parametrize('publish', [False, True])
def test_dead_letter_cli_checks_container_subscription_then_passes_pinned_evidence(diagnostic, cloud_boundary, object_store, monkeypatch, capsys, publish):
    m = diagnostic('replay_dead_letters')
    record = {'subscription_name': 'projects/unit-project/subscriptions/input-dead-letter-sub',
              'message_id': '123', 'publish_time': datetime(2026, 12, 9, tzinfo=timezone.utc),
              'attributes': {'acquisition_id': 'a'*64}, 'data': b'original'}
    buffer = io.BytesIO()
    fastavro.writer(buffer, SCHEMA, [record])
    data = buffer.getvalue()
    checksum = hashlib.sha256(data).hexdigest()
    key = 'messages/v1/input-dead-letter/export.avro'
    object_store.bucket('archive').blob(key).upload_from_string(data, if_generation_match=0)
    args = ['replay', 'gs://archive/' + key, '--generation', '1', '--sha256', checksum, '--project', 'unit-project']
    if publish:
        args += ['--publish', '--record', '0', '--topic', 'projects/unit-project/topics/input', '--replay-key', 'repair', '--ledger-bucket', 'ledger']
    replay = Mock(return_value={'attempt': 1})
    monkeypatch.setattr(m, 'replay', replay)
    monkeypatch.setattr(sys, 'argv', args)
    m.main()
    result = json.loads(capsys.readouterr().out)
    assert result['records_verified'] == 1
    assert result['data_sha256'] == [hashlib.sha256(b'original').hexdigest()]
    assert replay.call_count == int(publish)
    if publish:
        assert replay.call_args.args[0] == record
        assert replay.call_args.kwargs['evidence'] == {'uri': 'gs://archive/' + key, 'generation': '1', 'sha256': checksum, 'record': 0}
        assert replay.call_args.kwargs['max_replays'] == 1
        assert replay.call_args.kwargs['bucket'].name == 'ledger'


@pytest.mark.parametrize('module,args', [
    ('replay_daily_inputs', ['gs://archive/not-batch', '--generation', '1']),
    ('replay_daily_inputs', ['gs://archive/not-batch', '--generation', '1', '--topic', 'extra']),
    ('replay_dead_letters', ['gs://archive/messages/v1/input-dead-letter/export.avro', '--generation', '0', '--sha256', 'a'*64]),
    ('replay_dead_letters', ['gs://archive/messages/v1/input-dead-letter/export.avro', '--generation', '1', '--sha256', 'a'*64, '--publish']),
])
def test_replay_cli_rejects_unpinned_requests_before_storage(diagnostic, cloud_boundary, monkeypatch, module, args):
    m, c = diagnostic(module), cloud_boundary
    monkeypatch.setattr(sys, 'argv', ['replay', *args])
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 2
    c.modules['google.cloud.storage'].Client.assert_not_called()
