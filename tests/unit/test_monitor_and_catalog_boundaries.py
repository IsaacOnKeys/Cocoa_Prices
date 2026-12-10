"""Endpoint and metadata orchestration tests complement the pure policy tests."""

import json
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.mark.parametrize('mode', ['checked', 'probe', 'outside', 'pagination', 'http'])
def test_monitor_endpoint_bounds_requests_and_reports_failures(cloud_boundary, monkeypatch, capsys, mode):
    c = cloud_boundary
    ns = runpy.run_path(str(Path(__file__).resolve().parents[2] / 'functions/monitor/main.py'))
    fn = ns['check_analytics_delivery']
    # functions-framework wraps the endpoint; its original globals own policies.
    scope = ns['get_snapshot'].__globals__
    monkeypatch.setitem(scope, 'operating_window', lambda _: mode != 'outside')
    snapshot = {'delivery_status': 'current'}
    monkeypatch.setitem(scope, 'get_snapshot', Mock(return_value=snapshot))
    assess = Mock(return_value=[('WARNING', 'test_warning', 'test')])
    monkeypatch.setitem(scope, 'assess', assess)
    emit = Mock()
    monkeypatch.setitem(scope, 'emit', emit)
    monkeypatch.setenv('GCP_PROJECT', 'cocoa-prices-430315')
    monkeypatch.setenv('WATCH_SUBSCRIPTIONS', '["isolated-sub"]')
    auth = Mock(return_value=('credentials', None))
    c.modules['google.auth'].default = auth
    vm, metric = Mock(), Mock()
    vm.json.return_value = {'status': 'RUNNING'}
    metric.json.return_value = {'timeSeries': [{'points': [{'value': {'int64Value': '301'}}]}, {'points': []}],
                                **({'nextPageToken': 'more'} if mode == 'pagination' else {})}
    c.http.get.side_effect = [vm, metric]
    c.http.post.return_value.json.return_value = {'entries': [{'event': 'run_started'}]}
    if mode == 'http':
        vm.raise_for_status.side_effect = RuntimeError('private exception')
    request = SimpleNamespace(get_json=lambda **_: {'probe': mode == 'probe'})
    body, status = fn(request)
    if mode == 'outside':
        assert body == {'status': 'outside_operating_window'} and status == 200
        auth.assert_not_called()
        return
    if mode in ('pagination', 'http'):
        assert status == 503 and body['status'] == 'monitor_failed'
        assert emit.call_args.args[3] == 'monitor_failed'
        assert 'private exception' not in str(emit.call_args)
        return
    assert status == 200 and body['alerts'] == (0 if mode == 'probe' else 1)
    assert body['status'] == ('probe_checked' if mode == 'probe' else 'checked')
    assert assess.call_count == (0 if mode == 'probe' else 1)
    if mode == 'checked':
        assert assess.call_args.args[-1] == 301
    params = c.http.get.call_args.kwargs['params']
    assert params['pageSize'] == 100 and 'isolated-sub' in params['filter']
    assert c.http.post.call_args.kwargs['json']['pageSize'] == 1
    assert 'watchdog_complete' in capsys.readouterr().out


@pytest.mark.parametrize('mode', ['preview', 'apply', 'drift', 'verification'])
def test_catalog_inspects_all_assets_before_first_write(diagnostic, cloud_boundary, mode):
    m, c = diagnostic('curate_catalog'), cloud_boundary
    catalog = {'project': 'project', 'assets': {name: {'description': 'documented', 'columns': {
        'value': {'type': 'FLOAT', 'mode': 'NULLABLE', 'description': 'measurement'}}} for name in ('dataset.one', 'dataset.two')}}
    tables = {name: SimpleNamespace(reference='project.' + name, full_table_id=name, description='old', etag='original',
        schema=[c.sdk.SchemaField('value', 'FLOAT')]) for name in catalog['assets']}
    if mode == 'drift':
        tables['dataset.two'].schema = []
    reads = []

    def get_table(reference, **kwargs):
        reads.append(reference)
        table = tables[reference.removeprefix('project.')]
        if mode == 'verification' and len(reads) > 2:
            return SimpleNamespace(**{**table.__dict__, 'description': 'still wrong'})
        return table

    c.bq.get_table.side_effect = get_table

    def update(table, fields, **kwargs):
        assert len(reads) >= 2
        assert fields == ['description', 'schema'] and table.etag == 'original'
        assert kwargs['retry'] is None

    c.bq.update_table.side_effect = update
    if mode in ('drift', 'verification'):
        with pytest.raises(ValueError, match='Schema drift|verification failed'):
            m.curate(c.bq, catalog, apply=True)
        assert c.bq.update_table.call_count == (0 if mode == 'drift' else 1)
    else:
        receipt = m.curate(c.bq, catalog, apply=mode == 'apply')
        assert receipt['applied'] is (mode == 'apply')
        assert all(asset['columns'] == ['value'] for asset in receipt['assets'])
        assert c.bq.update_table.call_count == (2 if mode == 'apply' else 0)
        if mode == 'apply':
            assert all(t.description == 'documented' and t.schema[0].description == 'measurement' for t in tables.values())


@pytest.mark.parametrize('apply', [False, True])
def test_catalog_cli_persists_diff_and_sets_dry_run_exit_status(diagnostic, cloud_boundary, tmp_path, monkeypatch, apply):
    m = diagnostic('curate_catalog')
    monkeypatch.setattr(m.subprocess, 'run', Mock(return_value=SimpleNamespace(stdout='private-token')))
    monkeypatch.setattr(m.shutil, 'which', lambda _: 'gcloud')
    monkeypatch.setattr(m, 'curate', Mock(return_value={'applied': apply, 'assets': [{'table_description': True, 'columns': ['value']}]}))
    path = tmp_path / 'catalog.json'
    monkeypatch.setattr(sys, 'argv', ['catalog', '--output', str(path), *(['--apply'] if apply else [])])
    if apply:
        m.main()
    else:
        with pytest.raises(SystemExit) as error:
            m.main()
        assert error.value.code == 1
    assert json.loads(path.read_text())['applied'] is apply
    with pytest.raises(FileExistsError):
        m.main()


def test_local_column_trace_needs_no_auth(diagnostic, monkeypatch, capsys):
    m = diagnostic('curate_catalog')
    catalog = m.load_catalog()
    column = next(iter(catalog['assets']))
    column += '.' + next(iter(catalog['assets'][column]['columns']))
    monkeypatch.setattr(sys, 'argv', ['catalog', '--column', column])
    m.main()
    assert json.loads(capsys.readouterr().out)['column'] == column
    monkeypatch.setattr(sys, 'argv', ['catalog', '--column', column, '--apply'])
    with pytest.raises(SystemExit):
        m.main()
