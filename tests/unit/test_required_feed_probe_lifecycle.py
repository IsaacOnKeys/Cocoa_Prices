"""Verify fixture inventories, one-time advancement and guarded deletion."""

import hashlib
import json
from unittest.mock import Mock

import pytest


@pytest.fixture
def probe(diagnostic, cloud_boundary, monkeypatch):
    m = diagnostic('validate_required_feeds')
    c = cloud_boundary
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.bq))
    monkeypatch.setattr(m, 'api', Mock())
    c.bq.load_table_from_json.return_value.job_id = 'fixture-load'
    return m, c


def test_prepare_distinguishes_missing_stale_prior_and_delayed(probe, tmp_path):
    m, c = probe
    path = tmp_path / 'receipt.json'
    m.prepare(path, '2026-12-09')
    state = m.checked(path)
    assert state['phase'] == 'ready' and state['production_writes'] is False
    assert set(state['runs']) == set(m.CASES)
    assert len(c.bq.load_table_from_json.call_args_list) == 3
    assert c.gcs.bucket.return_value.blob.return_value.upload_from_string.call_count == 14
    weather = c.bq.load_table_from_json.call_args_list[-1]
    rows = weather.args[0]
    assert len(rows) == 5 * 31 - 1
    assert weather.args[1] == state['names']['dataset'] + '.weather'
    assert weather.kwargs['job_config'].write_disposition == 'WRITE_EMPTY'
    delayed_acquisition = state['delayed_row']['acquisition_id']
    assert not any(r['acquisition_id'] == delayed_acquisition and r['date'] == state['delayed_row']['date'] for r in rows)
    assert any(r['soil_moisture'] is None for r in rows)
    assert any(r['producer_acquired_at'] < state['created_at'] for r in rows)
    for call in c.gcs.bucket.return_value.blob.return_value.upload_from_string.call_args_list:
        document = json.loads(call.args[0])
        assert document['published'] == len(document['observations'])
        assert len(document['acquisition_id']) == 64
        assert call.kwargs['if_generation_match'] == 0
    for call in c.gcs.bucket.return_value.blob.call_args_list:
        key = call.args[0]
        assert key.startswith('acquisition-coverage/v1/') and '/receipts/' in key
    with pytest.raises(ValueError, match='new receipt'):
        m.prepare(path, '2026-12-09')


def test_advance_persists_job_before_wait_and_rejects_repeated_append(probe, tmp_path):
    m, c = probe
    path = tmp_path / 'receipt.json'
    m.prepare(path, '2026-12-09')
    c.bq.load_table_from_json.reset_mock()

    def wait(**kwargs):
        state = json.loads(path.read_text())
        assert state['delayed_load_job'] == 'fixture-load'
        assert not state.get('delayed_row_added')
        assert kwargs['timeout'] == 120

    c.bq.load_table_from_json.return_value.result.side_effect = wait
    m.advance(path)
    assert m.checked(path)['delayed_row_added'] is True
    call = c.bq.load_table_from_json.call_args
    assert call.kwargs['job_config'].write_disposition == 'WRITE_APPEND'
    assert len(call.args[0]) == 1
    with pytest.raises(ValueError, match='already'):
        m.advance(path)
    assert c.bq.load_table_from_json.call_count == 1


@pytest.mark.parametrize('unsafe', [None, 'dataset', 'bucket', 'object', 'missing'])
def test_cleanup_checks_labels_and_object_scope(probe, tmp_path, unsafe):
    m, c = probe
    path = tmp_path / 'receipt.json'
    m.prepare(path, '2026-12-09')
    bucket = c.gcs.bucket.return_value
    bucket.exists.side_effect = [True, False]
    bucket.labels = {'purpose': 'foreign' if unsafe == 'bucket' else m.LABELS['purpose']}
    dataset = c.bq.get_dataset.return_value
    dataset.labels = {'purpose': 'foreign' if unsafe == 'dataset' else m.LABELS['purpose']}
    blob = Mock()
    blob.name = 'foreign/object' if unsafe == 'object' else 'acquisition-coverage/v1/test.json'
    blob.generation = 8
    bucket.list_blobs.return_value = [blob]
    if unsafe == 'missing':
        c.bq.get_dataset.side_effect = c.NotFound()
        bucket.exists.side_effect = [False, False]
    if unsafe in ('dataset', 'bucket', 'object'):
        with pytest.raises(ValueError):
            m.cleanup(path)
        assert not json.loads(path.read_text()).get('resources_deleted')
        blob.delete.assert_not_called()
    else:
        m.cleanup(path)
        assert m.checked(path)['resources_deleted']
        if unsafe != 'missing':
            blob.delete.assert_called_once_with(if_generation_match=8, timeout=10)
            bucket.delete.assert_called_once_with(timeout=30)


def test_receipt_objects_are_content_addressed(probe, tmp_path):
    m, c = probe
    paths = []
    uploads = []
    c.gcs.bucket.return_value.blob.side_effect = lambda name: (paths.append(name) or c.gcs.bucket.return_value._blob)
    c.gcs.bucket.return_value._blob.upload_from_string.side_effect = lambda data, **_: uploads.append(data)
    m.prepare(tmp_path / 'receipt.json', '2026-12-09')
    assert len(paths) == len(uploads) == 14
    for path, data in zip(paths, uploads, strict=True):
        assert path.endswith('/' + hashlib.sha256(data).hexdigest() + '.json')
