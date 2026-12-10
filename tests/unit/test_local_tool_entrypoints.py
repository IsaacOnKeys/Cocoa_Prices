"""CLI contracts for local artifacts, dependency checks and quality receipts."""

import hashlib
import json
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


ROOT = Path(__file__).resolve().parents[2]


def test_syntax_command_compiles_source_without_imports(capsys):
    runpy.run_path(str(ROOT / 'scripts/development/check_syntax.py'), run_name='__main__')
    assert 'files passed (no application imports)' in capsys.readouterr().out


def test_badge_cli_writes_svg_and_appends_github_summary(monkeypatch, tmp_path):
    ns = runpy.run_path(str(ROOT / 'scripts/development/coverage_badge.py'))
    report, output, summary = (tmp_path / name for name in ('report.json', 'badge.svg', 'summary.md'))
    report.write_text(json.dumps({'totals': {'percent_covered': 92.5, 'covered_lines': 9, 'num_statements': 10, 'covered_branches': 9, 'num_branches': 10}}))
    summary.write_text('Existing summary\n')
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    monkeypatch.setattr(sys, 'argv', ['badge', '--report', str(report), '--output', str(output)])
    ns['main']()
    assert '92.5%' in output.read_text() and '#4c1' in output.read_text()
    assert summary.read_text().startswith('Existing summary\n')
    assert 'Lines: 9/10' in summary.read_text()


def test_render_sql_cli_creates_reviewable_file_without_overwrite(monkeypatch, tmp_path):
    ns = runpy.run_path(str(ROOT / 'scripts/deploy/render_delivery_sql.py'))
    output = tmp_path / 'migration.sql'
    monkeypatch.setattr(sys, 'argv', ['render', 'migration', '--output', str(output)])
    ns['main']()
    assert output.read_text() == ns['render']('migration')
    with pytest.raises(FileExistsError):
        ns['main']()


@pytest.mark.parametrize('bad_pin', [False, True])
def test_function_runtime_verifies_pins_and_imports_without_invocation(diagnostic, monkeypatch, tmp_path, capsys, bad_pin):
    m = diagnostic('validate_function_runtime')
    (tmp_path / 'constraints-python311.txt').write_text('# resolved\npackage==1.0\n')
    monkeypatch.setattr(m.importlib.metadata, 'version', lambda _: '2.0' if bad_pin else '1.0')
    handler = Mock()
    monkeypatch.setattr(m.importlib, 'import_module', Mock(return_value=SimpleNamespace(entrypoint=handler)))
    monkeypatch.setattr(sys, 'argv', ['runtime', str(tmp_path), 'entrypoint'])
    old_path = sys.path[:]
    try:
        if bad_pin:
            with pytest.raises(AssertionError, match='differs from constraints'):
                m.main()
        else:
            m.main()
            receipt = json.loads(capsys.readouterr().out)
            assert receipt['imported'] and receipt['invoked'] is False
            assert receipt['resolved_packages'] == 1
            handler.assert_not_called()
    finally:
        sys.path[:] = old_path


@pytest.mark.parametrize('failure', [False, True])
def test_quality_snapshot_collect_caps_query_and_sanitizes_auth(diagnostic, cloud_boundary, monkeypatch, failure):
    m, c = diagnostic('data_quality_snapshot'), cloud_boundary
    monkeypatch.setattr(m.shutil, 'which', lambda _: 'gcloud')
    monkeypatch.setattr(m.subprocess, 'run', Mock(return_value=SimpleNamespace(returncode=int(failure), stdout='private-token')))
    job = c.bq.query.return_value
    job.job_id, job.total_bytes_processed, job.total_bytes_billed = 'snapshot', 10, 20
    job.result.return_value = [{'row': 'evidence'}]
    if failure:
        with pytest.raises(RuntimeError, match='suppressed') as error:
            m.collect(7)
        assert 'private-token' not in str(error.value)
        c.bq.query.assert_not_called()
    else:
        rows, evidence = m.collect(7)
        assert rows == [{'row': 'evidence'}] and evidence['job_id'] == 'snapshot'
        config = c.bq.query.call_args.kwargs['job_config']
        assert config.maximum_bytes_billed == 67108864 and config.query_parameters[0].args[-1] == 6
        job.result.assert_called_once_with(timeout=90, job_retry=None)


@pytest.mark.parametrize('mode', ['success', 'failure', 'days'])
def test_quality_snapshot_cli_refuses_false_health_conclusions(diagnostic, monkeypatch, tmp_path, mode):
    m = diagnostic('data_quality_snapshot')
    collect = Mock(return_value=([], {'job_id': 'snapshot'}))
    if mode == 'failure':
        collect.side_effect = ValueError('private exception')
    monkeypatch.setattr(m, 'collect', collect)
    output = tmp_path / 'quality.json'
    monkeypatch.setattr(sys, 'argv', ['snapshot', '--output', str(output), '--days', '0' if mode == 'days' else '7'])
    if mode != 'success':
        with pytest.raises(SystemExit) as error:
            m.main()
        assert 'private exception' not in str(error.value)
        assert not output.exists()
    else:
        m.main()
        receipt = json.loads(output.read_text())
        assert receipt['query_job']['job_id'] == 'snapshot'
        assert receipt['recent_runs'] == []
        with pytest.raises(SystemExit):
            m.main()


@pytest.mark.parametrize('changed', [False, True])
def test_backtest_cli_pins_input_metadata_and_code(diagnostic, monkeypatch, tmp_path, changed):
    m = diagnostic('backtest_forecasts')
    source, output = tmp_path / 'input.csv', tmp_path / 'report.json'
    source.write_text('date,cocoa_price,oil_price,precipitation,soil_moisture\n2014-01-02,2000,70,2,0.4\n')
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    source.with_suffix('.metadata.json').write_text(json.dumps({'input_sha256': 'changed' if changed else digest}))
    monkeypatch.setattr(m, 'simulate', Mock(return_value={'status': 'insufficient_training', 'metrics': {}}))
    monkeypatch.setattr(m.importlib.metadata, 'version', lambda _: 'test-version')
    monkeypatch.setattr(sys, 'argv', ['backtest', str(source), '--as-of', '2026-12-09', '--start', '2014-01-02',
                                     '--end', '2014-02-02', '--output', str(output)])
    if changed:
        with pytest.raises(ValueError, match='no longer matches'):
            m.main()
        assert not output.exists()
    else:
        m.main()
        receipt = json.loads(output.read_text())
        assert receipt['input_sha256'] == digest
        assert receipt['code_sha256'] == hashlib.sha256(Path(m.__file__).read_bytes()).hexdigest()
        assert receipt['dependencies']['scikit-learn'] == 'test-version'
        with pytest.raises(SystemExit):
            m.main()


def test_release_cli_builds_then_verifies_same_artifact(monkeypatch, tmp_path, capsys):
    ns = runpy.run_path(str(ROOT / 'scripts/deploy/package_release.py'))
    folder = tmp_path / 'release'
    monkeypatch.setattr(sys, 'argv', ['release', '--output', str(folder), '--namespace', 'application_validation_20261209_abcdef12'])
    ns['main']()
    built = json.loads(capsys.readouterr().out)
    monkeypatch.setattr(sys, 'argv', ['release', '--verify', str(folder)])
    ns['main']()
    assert json.loads(capsys.readouterr().out) == built
    assert built['status'] == 'candidate_not_deployed' and built['files_verified'] > 40
    monkeypatch.setattr(sys, 'argv', ['release', '--verify', str(folder), '--output', 'extra'])
    with pytest.raises(SystemExit):
        ns['main']()
    monkeypatch.setattr(sys, 'argv', ['release'])
    with pytest.raises(SystemExit):
        ns['main']()


def test_cocoa_repair_cli_writes_exact_reviewable_plan(monkeypatch, tmp_path, capsys):
    from test_cocoa_date_repair_plan import inputs

    ns = runpy.run_path(str(ROOT / 'scripts/operations/plan_cocoa_date_repair.py'))
    staging, curated, publisher = inputs()
    paths = [tmp_path / name for name in ('staging.json', 'curated.json', 'publisher.json')]
    for path, body in zip(paths, [{'rows': staging}, {'rows': curated}, publisher], strict=True):
        path.write_text(json.dumps(body))
    output = tmp_path / 'plan.json'
    monkeypatch.setattr(sys, 'argv', ['repair', '--staging', str(paths[0]), '--curated', str(paths[1]), '--publisher', str(paths[2]),
        '--archive-reference', 'gs://private/verified.json#7', '--output', str(output)])
    ns['main']()
    plan = json.loads(output.read_text())
    assert plan['summary'] == json.loads(capsys.readouterr().out)
    assert plan['removed_dates'] == ['2026-10-26'] and plan['changed_dates'] == ['2026-10-27']
    with pytest.raises(FileExistsError):
        ns['main']()
