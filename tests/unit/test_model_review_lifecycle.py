"""Manual training and promotion keep identity, holdout and review gates separate."""

import json
import sys
from datetime import date
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('mode', ['train', 'bad_gate', 'holdout', 'training', 'promote', 'restore', 'collision', 'changed_model'])
def test_model_lifecycle_gates_and_pins_every_job(diagnostic, cloud_boundary, monkeypatch, tmp_path, capsys, mode):
    m, c = diagnostic('manage_models'), cloud_boundary
    card = m.scope('a'*64, date(2026, 12, 9), date(2026, 8, 1), 'candidate')
    card['model_etag'] = 'reviewed-etag'
    path = tmp_path / 'candidate.json'
    command = 'promote' if mode in ('promote', 'changed_model') else 'restore' if mode == 'restore' else 'train'
    if command != 'train':
        path.write_text(json.dumps(card))
        argv = ['models', command, str(path) if command == 'promote' else 'b'*64,
                '--expected-review', 'c'*64, '--reviewer', 'reviewer', '--reason', 'validated holdout', '--key', 'decision', '--execute']
        if command == 'promote':
            argv += ['--acknowledge-revised-history']
    else:
        argv = ['models', 'train', '--source-release', 'a'*64, '--business-date', '2026-12-09', '--cutoff', '2026-08-01',
                '--key', 'candidate', '--output', str(path), '--execute']
    monkeypatch.setattr(sys, 'argv', argv)
    model = SimpleNamespace(model_type='LINEAR_REGRESSION', feature_columns=[SimpleNamespace(name=name) for name in m.FEATURES],
                            label_columns=[SimpleNamespace(name='predicted_target_40')],
                            etag='changed' if mode == 'changed_model' else 'reviewed-etag')
    c.bq.get_model.return_value = model
    metrics = {'holdout_rows': 40, 'invalid_predictions': 0, 'model_mae': 200 if mode == 'bad_gate' else 1,
               'persistence_mae': 2, 'seasonal_mae': 3}
    requests = []

    def job(sql, config, job_id=None):
        if sql.startswith('CREATE MODEL'):
            rows = []
        elif 'SELECT COUNT(*) AS n' in sql:
            rows = [{'n': (10 if mode == 'holdout' else 40) if 'JOIN' in sql and 'features` f' in sql and '.cocoa` c' in sql else 100 if mode == 'training' else 1000}]
        elif 'ML.PREDICT' in sql:
            rows = [metrics]
        elif 'SELECT model_card' in sql:
            rows = [{'model_card': json.dumps(card)}]
        else:
            rows = []
        query = {'query': 'foreign request' if mode == 'collision' else sql,
                 'queryParameters': config.to_api_repr()['query'].get('queryParameters', [])}
        return SimpleNamespace(job_id=job_id or 'read-job', state='DONE', error_result=None,
                               to_api_repr=lambda: {'configuration': {'query': query}},
                               result=lambda **_: rows)

    def query(sql, job_config, job_id=None, **kwargs):
        requests.append((sql, job_config, job_id, kwargs))
        return job(sql, job_config, job_id)

    c.bq.query.side_effect = query
    params = [('source', 'STRING', card['source_release_id']), ('business', 'DATE', card['business_date']), ('cutoff', 'DATE', card['training_cutoff'])]
    training_config = c.sdk.QueryJobConfig(query_parameters=[c.sdk.ScalarQueryParameter(*p) for p in params])
    training_job = job(m.train_sql(card['model_id']), training_config, card['training_job_id'])
    c.bq.get_job.side_effect = lambda identity, **_: training_job if command == 'promote' and identity == card['training_job_id'] else (_ for _ in ()).throw(c.NotFound())
    if mode in ('holdout', 'training', 'collision', 'changed_model'):
        with pytest.raises(ValueError, match='holdout|training|different request|changed after'):
            m.main()
        assert not any(sql.startswith('CALL ') for sql, *_ in requests)
        if mode in ('holdout', 'training'):
            assert not any(sql.startswith('CREATE MODEL') for sql, *_ in requests)
        return
    m.main()
    result = json.loads(capsys.readouterr().out)
    if command == 'train':
        receipt = json.loads(path.read_text())
        assert receipt['gate_passed'] is (mode != 'bad_gate')
        assert receipt['historical_vintages_verified'] is False
        assert result['trained'] and result['promoted'] is False
        assert not any(sql.startswith('CALL ') for sql, *_ in requests)
    else:
        assert result['selected_for_new_releases'] == card['model_id']
        selection = next(row for row in requests if row[0].startswith('CALL '))
        assert selection[2] == 'cocoa_model_review_' + result['review_id']
        assert selection[1].to_api_repr()['query']['queryParameters'][0]['parameterValue']['value'] == 'c'*64
    for sql, config, _, kwargs in requests:
        assert kwargs['retry'] is None and kwargs['job_retry'] is None
        assert config.to_api_repr()['query']['maximumBytesBilled'] == '134217728'


@pytest.mark.parametrize('command', ['train', 'promote', 'restore'])
def test_model_preview_never_constructs_cloud_client(diagnostic, cloud_boundary, monkeypatch, tmp_path, capsys, command):
    m, c = diagnostic('manage_models'), cloud_boundary
    if command == 'train':
        args = ['train', '--source-release', 'a'*64, '--business-date', '2026-12-09', '--cutoff', '2026-08-01',
                '--key', 'candidate', '--output', str(tmp_path / 'new.json')]
    else:
        path = tmp_path / 'receipt.json'
        path.write_text('{}')
        args = [command, str(path) if command == 'promote' else 'b'*64, '--expected-review', 'a'*64,
                '--reviewer', 'reviewer', '--reason', 'reason', '--key', 'decision']
        if command == 'promote':
            args += ['--acknowledge-revised-history']
    monkeypatch.setattr(sys, 'argv', ['models', *args])
    m.main()
    assert json.loads(capsys.readouterr().out)['executed'] is False
    c.sdk.Client.assert_not_called()
