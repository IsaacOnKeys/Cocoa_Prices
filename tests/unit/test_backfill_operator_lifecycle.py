"""Completed backfills are verified before repair plans or approvals are written."""

from dataclasses import asdict, replace
from datetime import date
import gzip
import hashlib
import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def history(diagnostic, cloud_boundary, monkeypatch, tmp_path):
    m, c = diagnostic('backfill_history'), cloud_boundary
    contract = m.CONTRACT
    request = contract.BackfillRequest('oil', 'gs://raw-historic-data/snapshots/oil.json', 7, 'a'*64,
        '2014-01-02', '2014-01-03', m.PROJECT + '.backfill_20261209_abcdef12', str(tmp_path / 'completed.json'),
        '2026-12-09T10:00:00+00:00', contract.fingerprints('oil'))
    monkeypatch.setattr(m, 'client', lambda: c.bq)
    return SimpleNamespace(module=m, cloud=c, contract=contract, request=request)


@pytest.mark.parametrize('bad', [None, 'label', 'location', 'expiry', 'rows', 'view', 'missing'])
def test_backfill_destination_must_be_owned_empty_and_regional(history, bad):
    p = history
    c, contract, request = p.cloud, p.contract, p.request
    c.bq.get_dataset.return_value = SimpleNamespace(labels={'purpose': 'foreign' if bad == 'label' else 'historical-backfill', 'token': request.token},
        location='US' if bad == 'location' else 'EUROPE-WEST3', default_table_expiration_ms=1 if bad == 'expiry' else 172800000)
    c.bq.get_table.return_value = SimpleNamespace(num_rows=1 if bad == 'rows' else 0, table_type='VIEW' if bad == 'view' else 'TABLE')
    if bad == 'missing':
        c.bq.get_table.side_effect = c.NotFound()
    if bad in ('label', 'location', 'expiry', 'rows', 'view'):
        with pytest.raises(ValueError):
            contract.verify_destination(request)
    else:
        contract.verify_destination(request)
        assert c.bq.get_table.call_count == 2


@pytest.mark.parametrize('mode', ['success', 'failed', 'changed', 'missing'])
def test_finish_writes_counts_only_after_success_and_unchanged_code(history, mode):
    p = history
    request = p.request if mode != 'changed' else replace(p.request, transform_hashes={})
    p.cloud.bq.get_table.side_effect = p.cloud.NotFound() if mode == 'missing' else [SimpleNamespace(num_rows=5), SimpleNamespace(num_rows=2)]
    if mode in ('failed', 'changed'):
        with pytest.raises(RuntimeError, match='complete|code changed'):
            p.contract.finish(request, SimpleNamespace(state='FAILED' if mode == 'failed' else 'DONE'))
        assert not p.module.Path(request.manifest_output).exists()
    else:
        p.contract.finish(request, SimpleNamespace(state='DONE'))
        manifest = json.loads(p.module.Path(request.manifest_output).read_text())
        assert manifest['status'] == 'completed'
        assert manifest['counts'] == ({'valid': 0, 'invalid': 0} if mode == 'missing' else {'valid': 5, 'invalid': 2})
        assert manifest['request']['transform_hashes'] == request.transform_hashes
        with pytest.raises(FileExistsError):
            p.cloud.bq.get_table.side_effect = [SimpleNamespace(num_rows=5), SimpleNamespace(num_rows=2)]
            p.contract.finish(request, SimpleNamespace(state='DONE'))


@pytest.mark.parametrize('mode', ['new', 'existing', 'collision', 'empty'])
def test_rejection_archive_is_compressed_immutable_and_idempotent(history, mode):
    p, c = history, history.cloud
    blob = c.gcs.bucket.return_value.blob.return_value
    records = [{'error': 'invalid', 'raw': 'original'}]
    if mode in ('existing', 'collision'):
        blob.upload_from_string.side_effect = c.PreconditionFailed()
        payload = gzip.compress(json.dumps(records[0], sort_keys=True).encode(), mtime=0)
        blob.metadata = {'sha256': hashlib.sha256(payload).hexdigest()}

        def reload(**_):
            if mode == 'collision':
                blob.metadata = {'sha256': 'changed'}

        blob.reload.side_effect = reload
    if mode == 'collision':
        with pytest.raises(ValueError, match='collision'):
            p.contract.persist_invalid(records, p.request)
    elif mode == 'empty':
        assert p.contract.persist_invalid([], p.request) is None
        blob.upload_from_string.assert_not_called()
    else:
        p.contract.persist_invalid(records, p.request)
        call = blob.upload_from_string.call_args
        assert json.loads(gzip.decompress(call.args[0])) == records[0]
        assert call.kwargs['if_generation_match'] == 0
        key = c.gcs.bucket.return_value.blob.call_args.args[0]
        assert key.startswith(p.request.quarantine_prefix) and key.endswith('.jsonl.gz')


@pytest.mark.parametrize('bad', [None, 'invalid', 'label', 'count', 'interval'])
def test_prepare_plan_verifies_manifest_ownership_and_candidate_count(history, tmp_path, monkeypatch, bad):
    p = history
    m, c = p.module, p.cloud
    manifest_path = tmp_path / 'manifest.json'
    manifest_path.write_text(json.dumps({'request': asdict(p.request), 'status': 'completed', 'counts': {'valid': 2, 'invalid': 1 if bad == 'invalid' else 0}}))
    output = tmp_path / 'plan.json'
    args = SimpleNamespace(manifest=manifest_path, output=output, start_date='2013-01-01' if bad == 'interval' else None,
                           end_date=None, validation_token='20261209_abcdef12')
    verify = Mock()
    monkeypatch.setattr(p.contract, 'verify_source', verify)
    c.bq.get_dataset.return_value.labels = {'purpose': 'foreign' if bad == 'label' else 'historical-backfill', 'token': p.request.token}
    c.bq.get_table.return_value.num_rows = 3 if bad == 'count' else 2
    query = Mock(side_effect=[[{'date': date(2014, 1, 2), 'price': 70.0}, {'date': date(2014, 1, 3), 'price': 71.0}],
                              [{'date': date(2014, 1, 2), 'price': 69.0}]])
    monkeypatch.setattr(m, 'query', query)
    if bad:
        with pytest.raises(ValueError):
            m.prepare(args)
        assert not output.exists()
        query.assert_not_called()
    else:
        m.prepare(args)
        plan = json.loads(output.read_text())
        assert plan['summary']['inserted_dates'] == 1 and plan['summary']['changed_dates'] == 1
        assert plan['source']['transform_hashes'] == p.request.transform_hashes
        assert len(plan['source']['candidate_fingerprint']) == 64
        assert query.call_args_list[0].args[0].startswith('SELECT date AS date,brent_price_eu AS price')
        assert p.request.dataset in query.call_args_list[0].args[0]
        assert 'backfill_baseline_' in query.call_args_list[1].args[0]
        with pytest.raises(ValueError, match='new repair'):
            m.prepare(args)


def test_approval_pins_exact_plan_and_cancel_only_affects_approved(history, tmp_path, monkeypatch):
    p, m = history, history.module
    source = {'uri': p.request.input_uri, 'generation': p.request.generation, 'sha256': p.request.sha256,
              'candidate_dataset': p.request.dataset, 'acquired_at': p.request.acquired_at}
    plan = m.build_plan('oil', [{'date': '2014-01-02', 'price': 70}], [], p.request.start, p.request.end, source, m.context())
    path = tmp_path / 'plan.json'
    path.write_text(json.dumps(plan))
    verify = Mock()
    monkeypatch.setattr(p.contract, 'verify_source', verify)
    query = Mock(return_value=[{'status': 'approved'}])
    monkeypatch.setattr(m, 'query', query)
    args = SimpleNamespace(plan=path, approve=m.identity(plan), reason='reviewed correction')
    m.approve(args)
    params = query.call_args.args[1]
    assert params[0].args[-1] == m.identity(plan)
    assert params[1].args[-1] == m.canonical(plan)
    assert 'BEGIN TRANSACTION' in query.call_args.args[0] and 'Historical baseline changed' in query.call_args.args[0]
    args.approve = 'f'*64
    with pytest.raises(ValueError, match='exact reviewed'):
        m.approve(args)
    m.cancel(SimpleNamespace(validation_token=None, repair_id=m.identity(plan), reason='superseded'))
    assert "status='approved'" in query.call_args.args[0]
    assert query.call_args.args[1][0].args[-1] == m.identity(plan)


@pytest.mark.parametrize('unsafe', [False, True])
def test_cleanup_removes_only_matching_candidate_dataset(history, unsafe):
    p, m = history, history.module
    p.cloud.bq.get_dataset.return_value.labels = {'purpose': 'historical-backfill', 'token': 'foreign' if unsafe else p.request.token}
    if unsafe:
        with pytest.raises(ValueError, match='ownership'):
            m.cleanup(SimpleNamespace(dataset=p.request.dataset))
        p.cloud.bq.delete_dataset.assert_not_called()
    else:
        m.cleanup(SimpleNamespace(dataset=p.request.dataset))
        p.cloud.bq.delete_dataset.assert_called_once()


def test_create_run_prints_pinned_command_without_starting_pipeline(history, tmp_path, monkeypatch, capsys):
    p, m = history, history.module
    output = tmp_path / 'future.json'
    args = SimpleNamespace(output=output, feed='oil', input=p.request.input_uri, input_generation=7, input_sha256='a'*64,
        start_date=p.request.start, end_date=p.request.end, source_acquired_at=p.request.acquired_at)
    verify = Mock()
    monkeypatch.setattr(p.contract, 'verify_source', verify)
    m.create_run(args)
    text = capsys.readouterr().out
    assert '--runner=DirectRunner' in text and '--input-generation 7' in text
    assert '--source-acquired-at 2026-12-09T10:00:00+00:00' in text
    assert str(output) in text and not output.exists()
    dataset = p.cloud.bq.create_dataset.call_args.args[0]
    assert dataset.labels['purpose'] == 'historical-backfill' and dataset.default_table_expiration_ms == 172800000
    assert verify.call_args.args[0].dataset == dataset.value
    output.write_text('{}')
    with pytest.raises(ValueError, match='new completed'):
        m.create_run(args)


@pytest.mark.parametrize('action,arguments,function', [
    ('create', ['--feed', 'oil', '--input', 'gs://raw-historic-data/archive.json', '--input-generation', '7', '--input-sha256', 'a'*64,
                '--start-date', '2014-01-02', '--end-date', '2014-01-03', '--output', 'new.json'], 'create_run'),
    ('prepare', ['--manifest', 'manifest.json', '--output', 'plan.json'], 'prepare'),
    ('approve', ['--plan', 'plan.json', '--approve', 'a'*64, '--reason', 'reviewed'], 'approve'),
    ('cancel', ['--repair-id', 'a'*64, '--reason', 'superseded'], 'cancel'),
    ('cleanup', ['--dataset', 'isolated'], 'cleanup'),
])
def test_history_cli_dispatches_typed_arguments(history, monkeypatch, action, arguments, function):
    m = history.module
    handler = Mock()
    monkeypatch.setattr(m, function, handler)
    monkeypatch.setattr(sys, 'argv', ['history', action, *arguments])
    m.main()
    handler.assert_called_once()
    args = handler.call_args.args[0]
    assert args.action == action
    if action == 'create':
        assert args.input_generation == 7 and args.output.name == 'new.json'
