"""Archive/export evidence and idempotent rollback requests at service boundaries."""

import csv
import hashlib
import json
import sys
from datetime import date
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.mark.parametrize('failure', [None, 'cli', 'exit', 'empty'])
def test_eia_secret_access_is_bounded_and_sanitized(diagnostic, monkeypatch, failure):
    m = diagnostic('acquire_eia_history')
    monkeypatch.setattr(m.shutil, 'which', lambda _: None if failure == 'cli' else 'gcloud')
    run = Mock(return_value=SimpleNamespace(returncode=int(failure == 'exit'), stdout='' if failure == 'empty' else 'private-key\n'))
    monkeypatch.setattr(m.subprocess, 'run', run)
    if failure:
        with pytest.raises(RuntimeError) as error:
            m.read_key('project')
        assert 'private-key' not in str(error.value)
    else:
        assert m.read_key('project') == 'private-key'
        assert run.call_args.kwargs['timeout'] == 30
        assert run.call_args.kwargs['env']['CLOUDSDK_CORE_DISABLE_FILE_LOGGING'] == 'true'


def test_eia_comparison_preserves_absent_dates_and_filters_missing(diagnostic, tmp_path):
    m = diagnostic('acquire_eia_history')
    old = tmp_path / 'old.json'
    old.write_text(json.dumps({'observations': [{'date': '2014-01-01', 'value': '70'}, {'date': '2014-01-02', 'value': '71'},
        {'date': '2014-01-03', 'value': '.'}, {'date': '2014-01-04', 'value': None}]}))
    assert m.compare_prices(old, [{'date': '2014-01-01', 'oil_price': 70.0000001}, {'date': '2014-01-02', 'oil_price': None}]) == {
        'previous_valid_observations': 2, 'compared_observations': 1, 'different_values': 0,
        'difference_dates': [], 'previous_dates_absent_from_new_source': 1}
    assert m.compare_prices(old, [{'date': '2014-01-01', 'oil_price': 72}])['difference_dates'] == ['2014-01-01']


@pytest.mark.parametrize('interface,empty', [('published-table', False), ('api', False), ('api', True)])
def test_eia_archive_contains_source_rows_and_verified_digest(diagnostic, monkeypatch, tmp_path, capsys, interface, empty):
    m = diagnostic('acquire_eia_history')
    rows = [] if empty else [{'date': '2014-01-02', 'oil_price': 70.0, 'source_row': {'period': '2014-01-02', 'value': '70.0'}}]
    producer = SimpleNamespace(SERIES='RBRTE', UNITS='$/BBL', URL='api', PUBLISHED_URL='table',
        fetch_observations=Mock(return_value=rows), fetch_published_observations=Mock(return_value=rows), verify_against_published=Mock())
    monkeypatch.setattr(m, 'load_producer', lambda: producer)
    monkeypatch.setattr(m, 'read_key', lambda _: 'private-key')
    output = tmp_path / 'archive.json'
    comparison = tmp_path / 'old.json'
    comparison.write_text('{"observations": []}')
    monkeypatch.setattr(sys, 'argv', ['archive', '--start', '2014-01-01', '--end', '2014-01-03', '--output', str(output),
                                     '--interface', interface, '--compare', str(comparison)])
    if empty:
        with pytest.raises(RuntimeError, match='No valid'):
            m.main()
        assert not output.exists()
        return
    m.main()
    report = json.loads(capsys.readouterr().out)
    archive = json.loads(output.read_text())
    assert archive['response']['data'] == [rows[0]['source_row']]
    assert archive['acquisition_interface'] == interface and archive['request']['start'] == '2014-01-01'
    assert report['sha256'] == hashlib.sha256(output.read_bytes()).hexdigest()
    assert 'private-key' not in output.read_text()
    assert producer.verify_against_published.call_count == (1 if interface == 'api' else 0)
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 2


@pytest.mark.parametrize('accepted', [True, False])
def test_export_pins_release_and_writes_matching_csv_metadata(diagnostic, cloud_boundary, monkeypatch, tmp_path, accepted):
    m, c = diagnostic('export_evaluation_inputs'), cloud_boundary
    release = 'a'*64
    registry = SimpleNamespace(job_id='registry', total_bytes_billed=10, result=lambda **_: [{'release_id': release}] if accepted else [])
    export = SimpleNamespace(job_id='export', total_bytes_billed=20, result=lambda **_: [
        {'date': date(2014, 1, 2), 'cocoa_price': 2000, 'oil_price': None, 'precipitation': 2.5, 'soil_moisture': 0.4}])
    c.bq.query.side_effect = [registry, export]
    output = tmp_path / 'inputs.csv'
    monkeypatch.setattr(sys, 'argv', ['export', '--release', release, '--business-date', '2026-12-09', '--output', str(output)])
    if not accepted:
        with pytest.raises(ValueError, match='accepted published'):
            m.main()
        assert not output.exists()
        assert c.bq.query.call_count == 1
        return
    m.main()
    metadata = json.loads(output.with_suffix('.metadata.json').read_text())
    assert metadata['bytes_billed'] == 30 and metadata['historical_vintages_verified'] is False
    assert metadata['input_sha256'] == hashlib.sha256(output.read_bytes()).hexdigest()
    with output.open(newline='') as stream:
        assert list(csv.DictReader(stream))[0]['oil_price'] == ''
    for call in c.bq.query.call_args_list:
        assert call.kwargs['job_config'].maximum_bytes_billed == 52428800
        assert call.kwargs['job_config'].query_parameters[0].args[-1] == release
        assert call.kwargs['retry'] is None and call.kwargs['job_retry'] is None
    with pytest.raises(SystemExit):
        m.main()


@pytest.mark.parametrize('mode', ['preview', 'new', 'existing', 'collision', 'rejected'])
def test_rollback_preview_and_idempotent_incident_job(diagnostic, cloud_boundary, monkeypatch, capsys, mode):
    m, c = diagnostic('rollback_release'), cloud_boundary
    target, current = 'a'*64, 'b'*64
    argv = ['rollback', target]
    if mode != 'preview':
        argv += ['--apply', '--expected-current', current, '--incident-key', 'incident', '--reason', 'reviewed recovery']
    monkeypatch.setattr(sys, 'argv', argv)
    event = hashlib.sha256(b'incident').hexdigest()
    sql = 'CALL `cocoa-prices-430315.analytics_delivery.rollback_release`(@target,@current,@event,@reason)'
    params = [c.sdk.ScalarQueryParameter(name, 'STRING', value).to_api_repr() for name, value in
              [('target', target), ('current', current), ('event', event), ('reason', 'reviewed recovery')]]
    job = Mock(job_id='cocoa_rollback_' + event)
    job.to_api_repr.return_value = {'configuration': {'query': {'query': 'different' if mode == 'collision' else sql, 'queryParameters': params}}}
    job.result.return_value = [{'release_id': target}]
    preview = SimpleNamespace(result=lambda **_: [{'status': 'failed' if mode == 'rejected' else 'published', 'current_release': current}])
    c.bq.query.side_effect = [preview, job]
    if mode == 'new':
        c.bq.get_job.side_effect = c.NotFound()
    else:
        c.bq.get_job.return_value = job
    if mode in ('collision', 'rejected'):
        with pytest.raises(ValueError, match='different rollback|accepted release'):
            m.main()
        job.result.assert_not_called()
    else:
        m.main()
        result = json.loads(capsys.readouterr().out)
        assert result['applied'] is (mode != 'preview')
        if mode == 'preview':
            c.bq.get_job.assert_not_called()
        else:
            assert result['event_id'] == event
            job.result.assert_called_once_with(timeout=180, job_retry=None)
        assert c.bq.query.call_count == (2 if mode == 'new' else 1)


@pytest.mark.parametrize('args', [['invalid'], ['a'*64, '--apply'], ['a'*64, '--reason', 'extra'], ['a'*64, '--delivery', 'bad;sql']])
def test_rollback_rejects_unpinned_or_injected_requests_before_cloud(diagnostic, cloud_boundary, monkeypatch, args):
    m, c = diagnostic('rollback_release'), cloud_boundary
    monkeypatch.setattr(sys, 'argv', ['rollback', *args])
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 2
    c.sdk.Client.assert_not_called()
