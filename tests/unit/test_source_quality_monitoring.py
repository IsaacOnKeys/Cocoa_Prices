"""Advisory quality warnings distinguish evidence, source gaps and real changes."""

import copy
import json
import runpy
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

ROOT = Path(__file__).resolve().parents[2]
M = runpy.run_path(str(ROOT / 'functions/monitor/main.py'))


def profiles(**changes):
    rows = []
    for day in range(1, 8):
        rows.append(dict(release_id=f'r{day}', business_date=f'2026-12-{day:02}',
                         status='published', created_at=f'2026-12-{day:02}T18:00:00Z',
                         measurement='cocoa_price', observation_count=40, missing_count=0,
                         recent_nonnull_dates=11, recent_distinct_values=10, median_value=5000.0))
    rows[-1].update(changes)
    return rows


def assess(rows):
    return M['anomaly_report']({'release_id': 'r7', 'source_quality_profiles': rows})[0]


def test_ordinary_overlapping_windows_and_expected_weekend_gaps_are_quiet():
    assert assess(profiles(observation_count=36))['state'] == 'within_advisory_limits'


@pytest.mark.parametrize('changes,warning', [
    ({'observation_count': 19}, 'volume'),
    ({'observation_count': 81}, 'volume'),
    ({'missing_count': 9}, 'missingness'),
    ({'median_value': 6100}, 'distribution_shift'),
    ({'recent_distinct_values': 1}, 'flatline'),
])
def test_material_changes_have_named_warnings(changes, warning):
    assert warning in assess(profiles(**changes))['warnings']


def test_review_boundaries_are_inclusive_without_generic_weather_flatline():
    assert not assess(profiles(observation_count=20, missing_count=4, median_value=6000))['warnings']
    rows = profiles(recent_nonnull_dates=15, recent_distinct_values=1, median_value=0)
    for row in rows:
        row.update(measurement='precipitation', median_value=0)
    result = M['anomaly_report']({'release_id': 'r7', 'source_quality_profiles': rows})[2]
    assert result['state'] == 'within_advisory_limits'


def test_baseline_requires_five_distinct_prior_published_business_dates():
    rows = profiles()[3:]
    rows += [copy.deepcopy(rows[0]) for _ in range(8)]
    assert assess(rows)['state'] == 'insufficient_history'
    rows = profiles()
    rows[0]['status'] = 'failed'
    rows[1]['status'] = 'failed'
    assert assess(rows)['state'] == 'insufficient_history'


def test_failed_candidate_is_profiled_instead_of_healthy_accepted_release():
    rows = profiles()
    rows.append({**rows[-1], 'release_id': 'failed', 'business_date': '2026-12-08',
                 'status': 'failed', 'median_value': 7000})
    result = M['anomaly_report']({'release_id': 'r7', 'latest_candidate_release_id': 'failed',
                                  'source_quality_profiles': rows})[0]
    assert result['release_id'] == 'failed' and result['warnings'] == ['distribution_shift']


def test_missing_or_duplicate_profile_is_unknown():
    assert assess([])['state'] == 'unknown'
    rows = profiles()
    rows.append(rows[-1])
    assert assess(rows)['state'] == 'unknown'


def test_skipped_flatline_check_remains_partial_and_observable():
    result = assess(profiles(recent_nonnull_dates=9))
    assert result['state'] == 'partial'
    assert result['checks']['flatline'] == 'insufficient_samples'
    assert result['checks']['volume'] == 'within_limits'


def test_pre_gate_failure_retains_unknown_quality_instead_of_accepted_pass():
    result = M['quality_warnings']({'quality_results': {'checks': [{'severity': 'error', 'violations': 0}]}})
    assert result[0]['evidence'] == 'recorded' and result[1]['evidence'] == 'unknown'


def test_published_warning_is_routed_through_existing_warning_policy():
    now = datetime(2026, 12, 9, 18, 30, tzinfo=timezone.utc)
    snapshot = {'quality_results': {'checks': [{'check_name': 'forecast_scale', 'severity': 'warning', 'violations': 1}]}}
    result = M['assess'](now, snapshot, 'RUNNING', True)
    assert ('WARNING', 'quality_warning') in {(r[0], r[1]) for r in result}
    tf = (ROOT / 'infra/terraform/operational_alerts.tf').read_text()
    assert 'jsonPayload.event=\\"operational_alert\\" AND severity=WARNING' in tf


def test_profile_bound_is_not_silently_truncated():
    session = Mock()
    session.post.return_value.json.return_value = {
        'jobComplete': True, 'schema': {'fields': [{'name': 'source_quality_profiles', 'type': 'JSON'}]},
        'rows': [{'f': [{'v': json.dumps([{}] * 501)}]}]}
    with pytest.raises(ValueError, match='bounded inventory'):
        M['get_snapshot'](session, 'test-project', datetime.now(timezone.utc))
