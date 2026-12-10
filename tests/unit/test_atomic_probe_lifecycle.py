"""Atomic publication probe request/evidence handling; SQL runs in component CI."""

import json
import hashlib
import sys
from datetime import date
from unittest.mock import Mock

import pytest


@pytest.fixture
def atomic(diagnostic, cloud_boundary, monkeypatch):
    m = diagnostic('validate_atomic_delivery')
    monkeypatch.setattr(m, 'client', lambda: cloud_boundary.bq)
    monkeypatch.setattr(m, 'RECEIPT', None)
    return m, cloud_boundary


@pytest.mark.parametrize('failed', [False, True])
def test_query_records_job_before_wait_and_retains_failure(atomic, tmp_path, monkeypatch, failed):
    m, c = atomic
    path = tmp_path / 'receipt.json'
    monkeypatch.setattr(m, 'RECEIPT', path)
    state = {'token': '20261209_abcdef12'}
    job = c.bq.query.return_value
    job.job_id = 'query-id'

    def result(**kwargs):
        assert json.loads(path.read_text())['jobs']['test'] == 'query-id'
        assert kwargs['timeout'] == 17
        if failed:
            raise c.BadRequest('rejected')
        return [{'n': 1}]

    job.result.side_effect = result
    if failed:
        with pytest.raises(c.BadRequest):
            m.query(c.bq, state, 'SELECT @n', params=['parameter'], name='test', timeout=17)
        assert json.loads(path.read_text())['failed_jobs'] == {'test': 'query-id'}
    else:
        assert m.query(c.bq, state, 'SELECT @n', params=['parameter'], name='test', timeout=17) == [{'n': 1}]
    config = c.bq.query.call_args.kwargs['job_config']
    assert config.maximum_bytes_billed == 2147483648
    assert config.query_parameters == ['parameter']
    assert config.labels['token'] == state['token']


@pytest.mark.parametrize('gaps,revisions', [(False, False), (True, True)])
def test_prepare_uses_disposable_datasets_and_fixture_model(atomic, tmp_path, monkeypatch, gaps, revisions):
    m, c = atomic
    c.bq.get_table.return_value.view_query = 'SELECT * FROM `cocoa-prices-430315.cocoa_related.cocoa`'
    queries = []

    def query(client, state, sql, *, name, **kwargs):
        queries.append((name, sql, kwargs))
        assert client is c.bq
        if name.startswith('fingerprints_'):
            return [{'name': name, 'row_count': 1, 'fingerprint': 'same'} for name in m.SERVING]
        return []

    monkeypatch.setattr(m, 'query', query)
    path = tmp_path / 'receipt.json'
    m.prepare(path, historical_gaps=gaps, revision_cases=revisions)
    state = m.checked(path)
    assert state['phase'] == 'ready' and len(state['baseline']) == 6
    assert c.bq.create_dataset.call_count == 3 and c.bq.create_table.call_count == 3
    for call in c.bq.create_dataset.call_args_list:
        dataset = call.args[0]
        assert dataset.labels['token'] == state['token']
        assert dataset.default_table_expiration_ms == 86400000
        assert '.atomic_validation_' in dataset.value
    seed = next(sql for name, sql, _ in queries if name == 'seed_serving')
    assert ('DELETE ' in seed) is gaps
    assert ('INSERT ' in seed) is revisions
    train = next(sql for name, sql, _ in queries if name == 'train_reviewed_fixture_model')
    assert state['names']['models'] + '.fixture_reviewed_model' in train
    assert all('.cocoa_related.' not in sql for _, sql, _ in queries)
    with pytest.raises(ValueError, match='replace'):
        m.prepare(path)


def test_prepare_rejects_unmapped_production_view(atomic, tmp_path, monkeypatch):
    m, c = atomic
    c.bq.get_table.return_value.view_query = 'SELECT * FROM `cocoa-prices-430315.stream_staging.oil_prices`'
    monkeypatch.setattr(m, 'query', Mock(return_value=[]))
    path = tmp_path / 'receipt.json'
    with pytest.raises(ValueError, match='Unmapped live'):
        m.prepare(path)
    assert m.checked(path)['phase'] == 'preparing'


@pytest.mark.parametrize('inject', [True, False])
def test_exercise_freezes_request_and_checks_noop_retry(atomic, tmp_path, monkeypatch, inject):
    m, c = atomic
    path = tmp_path / 'receipt.json'
    token = '20261209_abcdef12'
    baseline = [{'name': 'cocoa', 'fingerprint': 'before'}]
    published = [{'name': 'cocoa', 'fingerprint': 'after'}]
    state = {'token': token, 'names': m.names(token), 'phase': 'ready', 'fixture_acquired_at': '2026-12-09T10:00:00+00:00',
             'business_date': '2026-12-09', 'baseline': baseline, 'seed_release_id': 's'*64, 'revision_cases': True}
    path.write_text(json.dumps(state))
    monkeypatch.setattr(m, 'RECEIPT', path)
    c.bq.get_routine.return_value.body = 'reviewed procedure'
    c.bq.get_model.return_value.etag = 'immutable-model'
    accepted = False
    requests = []

    def query(client, state, sql, *, name, params=(), **kwargs):
        nonlocal accepted
        requests.append((name, sql, params))
        if name.startswith('source_manifest_'):
            return [{'date': date(2026, 12, 9), 'observation_id': 'revision', 'cocoa_price_missing': False,
                     'oil_price_missing': False, 'precipitation_missing': False, 'soil_moisture_missing': False}]
        if name.startswith('inject_'):
            assert params[-1].args[-1] == name.removeprefix('inject_')
            raise c.BadRequest('Injected failure')
        if name.startswith('marker_'):
            return [{'release_id': 's'*64}]
        if name in ('publish', 'published_retry'):
            if name == 'publish':
                accepted = True
            assert params[-1].args[-1] is None
            return [{'status': 'published', 'is_active': True, 'model_id': 'fixture-model'}]
        if name == 'published_quality_evidence':
            return [{'quality_results': {'checks': [{'severity': 'error', 'violations': 0}],
                                        'revision_policy': {'null_policy': 'preserve_known_value'},
                                        'preserved_missing_measurements': 3}}]
        if name == 'verify_frozen_value':
            return [{'frozen_value_published': True}]
        if name == 'reject_changed_frozen_request':
            raise c.BadRequest('Retry scope/code/source receipts differ')
        return []

    monkeypatch.setattr(m, 'query', query)
    monkeypatch.setattr(m, 'fingerprints', lambda *_: published if accepted else baseline)
    m.exercise(path, inject_failures=inject)
    result = m.checked(path)
    assert result['phase'] == 'publication_verified'
    assert result['completed_retry_is_noop'] and result['changed_request_rejected']
    assert result.get('injected_failures_verified', []) == (['after_freeze', 'after_candidates', 'after_first_publish'] if inject else [])
    calls = {name: params for name, _, params in requests}
    assert [p.args for p in calls['publish']] == [p.args for p in calls['published_retry']]
    assert calls['reject_changed_frozen_request'][4].args[-1] == calls['publish'][4].args[-1] + ' '
    assert sum(name.startswith('stage_') for name, _, _ in requests) == 3


@pytest.mark.parametrize('count', [1, 91])
def test_source_manifest_preserves_missing_measurements_and_bounds_inventory(atomic, monkeypatch, count):
    m, _ = atomic
    monkeypatch.setattr(m, 'query', Mock(return_value=[{'date': date(2026, 12, 9), 'observation_id': 'revision',
                                                      'precipitation_missing': True, 'soil_moisture_missing': False}] * count))
    if count > 90:
        with pytest.raises(ValueError, match='exceeds'):
            m.source_manifest(None, {'names': {'staging': 'isolated'}}, 'weather', 'weather', 'acquisition')
    else:
        assert m.source_manifest(None, {'names': {'staging': 'isolated'}}, 'weather', 'weather', 'acquisition') == [
            {'date': '2026-12-09', 'observation_id': 'revision', 'missing_measurements': ['precipitation']}]


@pytest.mark.parametrize('unsafe', [False, True, 'missing'])
def test_cleanup_requires_matching_token_and_label(atomic, tmp_path, unsafe):
    m, c = atomic
    token = '20261209_abcdef12'
    path = tmp_path / 'receipt.json'
    path.write_text(json.dumps({'token': token, 'names': m.names(token)}))
    c.bq.get_dataset.return_value.labels = {'purpose': 'atomic-validation', 'token': 'foreign' if unsafe is True else token}
    if unsafe == 'missing':
        c.bq.get_dataset.side_effect = c.NotFound()
    if unsafe is True:
        with pytest.raises(ValueError, match='unlabelled'):
            m.cleanup(path)
        c.bq.delete_dataset.assert_not_called()
    else:
        m.cleanup(path)
        assert m.checked(path)['resources_deleted']
        assert c.bq.delete_dataset.call_count == (0 if unsafe else 3)


def test_rollback_probe_requires_artifact_integrity_and_rejects_stale_candidate(atomic, tmp_path, monkeypatch):
    m, c = atomic
    token, current, seed = '20261209_abcdef12', 'a'*64, 'b'*64
    baseline, published = [{'fingerprint': 'before'}], [{'fingerprint': 'after'}]
    state = {'token': token, 'names': m.names(token), 'phase': 'publication_verified', 'release_id': current,
             'seed_release_id': seed, 'published_fingerprints': published, 'baseline': baseline,
             'fixture_acquired_at': '2026-12-09T10:00:00+00:00', 'business_date': '2026-12-09',
             'code_id': 'c'*64, 'historical_gaps': True, 'revision_cases': True,
             'source_receipts': {feed: {'acquisition_id': feed} for feed in ('cocoa', 'oil', 'weather')}}
    path = tmp_path / 'receipt.json'
    path.write_text(json.dumps(state))
    monkeypatch.setattr(m, 'RECEIPT', path)
    active, corrupt = current, False
    incidents, calls = {}, []

    def cli():
        nonlocal active
        argv = sys.argv
        target = argv[1]
        if '--apply' not in argv:
            print(json.dumps({'applied': False, 'target': {'current_release': active}}))
            return
        expected = argv[argv.index('--expected-current') + 1]
        incident = argv[argv.index('--incident-key') + 1]
        if incident not in incidents:
            if expected != active:
                raise c.BadRequest('Current release changed')
            if corrupt:
                raise c.BadRequest('Retained rollback artifacts are incomplete or altered')
            active = target
            incidents[incident] = {'applied': True, 'job_id': hashlib.sha256(incident.encode()).hexdigest()}
        print(json.dumps(incidents[incident]))

    monkeypatch.setattr(m.runpy, 'run_path', Mock(return_value={'main': cli}))
    monkeypatch.setattr(m, 'fingerprints', lambda *_: published if active == current else baseline)
    c.bq.get_table.return_value.view_query = 'accepted release only'
    c.bq.get_table.return_value.schema = [c.sdk.SchemaField(name, 'STRING') for name in
        ['feed', 'last_ingestion_time', 'minutes_ago', 'hours_ago', 'source_name', 'source_url']]

    def query(client, state, sql, *, name, **kwargs):
        nonlocal corrupt
        calls.append((name, sql, kwargs))
        if name.startswith('imputation_'):
            return [{'release_id': active, 'policy_version': 'bounded_calendar_v1' if active == current else 'legacy_unbounded_or_unknown',
                     'row_count': 200, 'expired_rows': 90, 'inconsistent_rows': 0, 'expired_present': 0}]
        if name == 'missing_revision_report':
            return [{'preserved_prior_value': i < 3, 'latest_revision_missing': True, 'source_missing': True} for i in range(4)]
        if name == 'freshness_published':
            return [{'feed': feed, 'last_ingestion_time': 'known', 'source_name': 'U.S. Energy Information Administration (EIA)'}
                    for feed in ('Oil Price', 'Cocoa Price', 'Weather')]
        if name.startswith('source_manifest_'):
            return [{'date': date(2026, 12, 9), 'observation_id': 'revision', 'cocoa_price_missing': False,
                     'oil_price_missing': False, 'precipitation_missing': False, 'soil_moisture_missing': False}]
        if name == 'stale_after_candidates':
            raise c.BadRequest('Injected failure after isolated candidates')
        if name == 'stale_None':
            raise c.BadRequest('Another release was published')
        if name == 'legacy_timestamps_not_invented':
            return [{'last_ingestion_time': None}]
        if name == 'retained_artifact_backup':
            return [{'forecast_date': '2026-12-09', 'forecast_cocoa_price': 7000.25}]
        if name == 'corrupt_retained_candidate':
            corrupt = True
        if name == 'restore_retained_candidate':
            assert kwargs['params'][-1].args[-1] == 7000.25
            corrupt = False
        return []

    monkeypatch.setattr(m, 'query', query)
    m.rollback(path)
    final = m.checked(path)
    assert final['phase'] == 'recovery_verified'
    assert final['rollback_retry_is_noop'] and final['stale_frozen_candidate_rejected']
    assert final['altered_retained_artifacts_rejected'] and final['accepted_release_freshness_verified']
    assert active == current and len(incidents) == 2
    assert sum(name.startswith('stage_stale_') for name, *_ in calls) == 3
