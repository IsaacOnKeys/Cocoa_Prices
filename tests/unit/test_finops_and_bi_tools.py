"""Read-only inventory tools enforce bounds and report incomplete evidence."""

import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlparse

import pytest


@pytest.mark.parametrize('status,optional', [(200, False), (403, True), (500, False)])
def test_finops_http_status_handling(diagnostic, status, optional):
    m = diagnostic('finops_snapshot')
    session = Mock()
    session.get.return_value.status_code = status
    session.get.return_value.json.return_value = {'data': 'available'}
    if status != 200 and not optional:
        with pytest.raises(RuntimeError, match='500'):
            m.read(session, 'url')
    else:
        assert m.read(session, 'url', optional=optional) == ({'data': 'available'} if status == 200 else {'unavailable_http_status': 403})
    assert session.get.call_args.kwargs['timeout'] == 30


def test_finops_metric_rejects_truncation(diagnostic):
    m = diagnostic('finops_snapshot')
    session = Mock()
    session.get.return_value.status_code = 200
    session.get.return_value.json.return_value = {'nextPageToken': 'more'}
    with pytest.raises(RuntimeError, match='bounded page'):
        m.metric(session, 'metric', 'resource', 'start', 'end', 'ALIGN_SUM')
    params = session.get.call_args.kwargs['params']
    assert params['pageSize'] == 1000 and params['aggregation.crossSeriesReducer'] == 'REDUCE_SUM'


@pytest.mark.parametrize('count', [1, 201])
def test_table_sizes_limits_metadata_inventory(diagnostic, count):
    m = diagnostic('finops_snapshot')
    client = Mock()
    client.list_datasets.return_value = [SimpleNamespace(reference='dataset')]
    client.list_tables.return_value = [SimpleNamespace(reference='table')] * count
    client.get_table.return_value = SimpleNamespace(dataset_id='dataset', table_id='table', table_type='TABLE', num_bytes=42, num_rows=2)
    if count > 200:
        with pytest.raises(RuntimeError, match='200 tables'):
            m.table_sizes(client)
        client.get_table.assert_not_called()
    else:
        assert m.table_sizes(client) == [{'dataset': 'dataset', 'table': 'table', 'type': 'TABLE', 'logical_bytes': 42, 'rows': 2}]
        client.get_table.assert_called_once_with('table', timeout=30, retry=None)


def test_warehouse_usage_bounds_queries_and_discloses_storage_limits(diagnostic, cloud_boundary):
    m, c = diagnostic('finops_snapshot'), cloud_boundary
    c.bq.list_datasets.return_value = []
    job = c.bq.query.return_value
    job.result.return_value = [{'kind': 'source_volume', 'payload': '{"rows":3}'}]
    job.job_id, job.total_bytes_processed, job.total_bytes_billed = 'bounded', 10, 20
    result = m.warehouse_usage(c.bq, 7)
    assert result['warehouse_usage'] == [{'kind': 'source_volume', 'data': {'rows': 3}}]
    assert result['snapshot_query']['cap_bytes'] == 128 * 1024**2
    assert result['storage_excludes_models_deleted_tables_and_time_travel']
    config = c.bq.query.call_args.kwargs['job_config']
    assert config.query_parameters[0].args == ('INT64', 7)
    assert "statement_type IS DISTINCT FROM 'SCRIPT'" in c.bq.query.call_args.args[0]


@pytest.mark.parametrize('mode', ['metadata', 'usage', 'partial', 'disk', 'pagination'])
def test_finops_cli_persists_metadata_and_marks_partial_results(diagnostic, cloud_boundary, monkeypatch, tmp_path, mode):
    m, c = diagnostic('finops_snapshot'), cloud_boundary
    c.modules['google.auth'].default = Mock(return_value=('credentials', None))
    root = f'https://compute.googleapis.com/compute/v1/projects/{m.PROJECT}'
    vm = {'status': 'TERMINATED', 'disks': [{'source': ('https://evil.test/disk' if mode == 'disk' else root + '/zones/r/disks/d')} ]}
    responses = [vm, {'sizeGb': '20'}, {'nextPageToken': 'more'} if mode == 'pagination' else {'services': []}, {}, {}]
    read = Mock(side_effect=responses)
    monkeypatch.setattr(m, 'read', read)
    monkeypatch.setattr(m, 'metric', Mock(return_value={'timeSeries': []}))
    usage = Mock(return_value={'warehouse_usage': [], 'snapshot_query': {'job_id': 'usage'}})
    if mode == 'partial':
        usage.side_effect = ValueError('sensitive details')
    monkeypatch.setattr(m, 'warehouse_usage', usage)
    output = tmp_path / 'snapshot.json'
    monkeypatch.setattr(sys, 'argv', ['finops', '--output', str(output), *(['--query-usage'] if mode in ('usage', 'partial') else [])])
    if mode in ('disk', 'pagination', 'partial'):
        with pytest.raises((ValueError, RuntimeError, SystemExit)):
            m.main()
        if mode != 'partial':
            assert not output.exists()
            return
    else:
        m.main()
    receipt = json.loads(output.read_text())
    assert receipt['billing_costs_verified'] is False
    if mode == 'partial':
        assert receipt['warehouse_error'] == {'type': 'ValueError'}
        assert 'sensitive' not in output.read_text()
    assert ('warehouse_usage' in receipt) is (mode == 'usage')
    assert m.metric.call_count == 5


@pytest.mark.parametrize('days', ['0', '32'])
def test_finops_rejects_invalid_window_before_auth(diagnostic, monkeypatch, tmp_path, days):
    m = diagnostic('finops_snapshot')
    monkeypatch.setattr(sys, 'argv', ['finops', '--output', str(tmp_path / 'new.json'), '--days', days])
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 2


@pytest.mark.parametrize('mismatch', [None, 'type', 'columns', 'execute'])
def test_bi_validator_checks_view_contract_and_only_dry_runs(diagnostic, cloud_boundary, mismatch):
    m, c = diagnostic('validate_bi_sources'), cloud_boundary
    contract = {'project': 'p', 'dataset': 'd', 'location': 'region', 'sources': {'view': ['date']}, 'probes': {'chart': 'SELECT date FROM p.d.view'}}
    table = c.bq.get_table.return_value
    table.table_type = 'TABLE' if mismatch == 'type' else 'VIEW'
    table.schema = [] if mismatch == 'columns' else [SimpleNamespace(name='date', field_type='DATE')]
    c.bq.query.return_value.dry_run = mismatch != 'execute'
    c.bq.query.return_value.total_bytes_processed = 42
    if mismatch:
        with pytest.raises((ValueError, RuntimeError)):
            m.validate(c.bq, contract)
    else:
        report = m.validate(c.bq, contract)
        assert report['sources'] == {'view': {'date': 'DATE'}}
        assert report['probes']['chart']['estimated_bytes_processed'] == 42
        assert report['report_rendered'] is False and report['actual_report_query_cost_measured'] is False
        config = c.bq.query.call_args.kwargs['job_config']
        assert config.dry_run is True and config.use_query_cache is False
    if mismatch in ('type', 'columns'):
        c.bq.query.assert_not_called()


@pytest.mark.parametrize('links_only', [True, False])
def test_bi_cli_writes_new_receipt_and_drafts_do_not_claim_rendering(diagnostic, cloud_boundary, monkeypatch, tmp_path, links_only):
    m, c = diagnostic('validate_bi_sources'), cloud_boundary
    c.modules['google.auth'].default = Mock(return_value=('credentials', None))
    validate = Mock(return_value={'report_rendered': False})
    monkeypatch.setattr(m, 'validate', validate)
    output = tmp_path / 'bi.json'
    monkeypatch.setattr(sys, 'argv', ['bi', '--output', str(output), *(['--links-only'] if links_only else [])])
    m.main()
    receipt = json.loads(output.read_text())
    contract = json.loads(m.CONTRACT.read_text())
    assert set(receipt['connector_links']) == set(contract['sources'])
    for view, link in receipt['connector_links'].items():
        query = parse_qs(urlparse(link).query)
        assert query['ds.ds0.tableId'] == [view]
        assert query['ds.ds0.projectId'] == [contract['project']]
    assert validate.call_count == (0 if links_only else 1)
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 2


def test_source_quality_fixtures_replace_production_reads_with_temp_tables(diagnostic, cloud_boundary, monkeypatch, tmp_path):
    m, c = diagnostic('validate_source_quality'), cloud_boundary
    sql = m.fixture_sql()
    assert sql.count('ASSERT ') == 6
    assert 'CREATE TEMP TABLE fixture_registry' in sql
    # Production schema is copied without any rows; all mutations target fixtures.
    assert 'WHERE FALSE;' in sql and 'INSERT fixture_registry' in sql
    token = Mock(return_value=SimpleNamespace(stdout='private-token\n'))
    monkeypatch.setattr(m.subprocess, 'run', token)
    monkeypatch.setattr(m.shutil, 'which', lambda _: 'gcloud')
    job = c.bq.query.return_value
    job.job_id, job.total_bytes_processed, job.total_bytes_billed = 'fixture-query', 10, 20
    output = tmp_path / 'quality.json'
    monkeypatch.setattr(sys, 'argv', ['quality', '--output', str(output)])
    m.main()
    receipt = json.loads(output.read_text())
    assert receipt['passed'] and receipt['assertions'] == 6
    assert c.bq.query.call_args.args[0] == sql
    assert c.bq.query.call_args.kwargs['job_config'].maximum_bytes_billed == 268435456
    job.result.assert_called_once_with(timeout=90)
    with pytest.raises(FileExistsError):
        m.main()
