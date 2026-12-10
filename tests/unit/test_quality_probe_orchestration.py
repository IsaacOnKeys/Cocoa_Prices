"""Probe orchestration must retain gate reports and fail on unexpected SQL errors."""

import json
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('unexpected', [False, True])
def test_quality_probe_retains_each_job_and_classifies_gate_errors(diagnostic, cloud_boundary, monkeypatch, tmp_path, unexpected):
    m, c = diagnostic('validate_quality'), cloud_boundary
    monkeypatch.setattr(m, 'client', lambda: c.bq)
    path = tmp_path / 'receipt.json'
    index = 0
    expected_error = None
    case_name = None
    calls = []

    def query(sql, job_config):
        nonlocal index, expected_error, case_name
        calls.append(sql)
        is_report = sql.startswith('SELECT quality_results')
        if not is_report:
            case_name, _, _, _, expected_error = m.CASES[index]
            index += 1
        name, error = case_name, expected_error

        def result(**kwargs):
            assert path.exists() and name in json.loads(path.read_text())['cases']
            if not is_report:
                assert kwargs['timeout'] == 120
                if unexpected:
                    raise c.BadRequest('Permission denied')
                if error:
                    raise c.BadRequest('quality gate failed')
                return []
            checks = [{'check_name': error or 'valid', 'severity': 'error', 'violations': int(bool(error))},
                      {'check_name': 'forecast_scale', 'severity': 'warning', 'violations': int(name == 'gross_forecast_scale_warning')}]
            return [{'quality_results': {'checks': checks}}]

        assert job_config.maximum_bytes_billed == 1073741824
        return SimpleNamespace(job_id='job-' + str(index), result=result)

    c.bq.query.side_effect = query
    if unexpected:
        with pytest.raises(c.BadRequest, match='Permission denied'):
            m.exercise(path)
        state = m.checked(path)
        assert state['phase'] == 'preparing' and len(state['cases']) == 1
        assert not next(iter(state['cases'].values())).get('verified')
        assert len(calls) == 1
    else:
        m.exercise(path)
        state = m.checked(path)
        assert state['phase'] == 'verified' and len(state['cases']) == len(m.CASES)
        assert all(case['verified'] for case in state['cases'].values())
        assert state['cases']['gross_forecast_scale_warning']['warnings'] == ['forecast_scale']
        assert all('INSERT `' + state['dataset'] in sql for sql in calls[::2])
        with pytest.raises(ValueError, match='overwrite'):
            m.exercise(path)


@pytest.mark.parametrize('module,purpose', [('validate_quality', 'quality-validation'), ('validate_imputation', 'imputation-validation')])
@pytest.mark.parametrize('bad', [False, True])
def test_quality_cleanup_checks_token_and_purpose(diagnostic, cloud_boundary, monkeypatch, tmp_path, module, purpose, bad):
    m, c = diagnostic(module), cloud_boundary
    monkeypatch.setattr(m, 'client', lambda: c.bq)
    token = '20261209_abcdef12'
    path = tmp_path / 'receipt.json'
    path.write_text(json.dumps({'token': token, 'dataset': m.PROJECT + '.' + m.names(token)}))
    c.bq.get_dataset.return_value.labels = {'purpose': purpose, 'token': 'foreign' if bad else token}
    if bad:
        with pytest.raises(ValueError, match='unlabelled'):
            m.cleanup(path)
        c.bq.delete_dataset.assert_not_called()
    else:
        m.cleanup(path)
        assert m.checked(path)['resources_deleted']
        assert c.bq.delete_dataset.call_args.kwargs['delete_contents'] is True
