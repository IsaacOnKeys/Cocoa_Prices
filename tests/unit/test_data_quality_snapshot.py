"""A healthy accepted release must not hide a later failure or warning."""

import json
import runpy
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
AUDIT = runpy.run_path(str(ROOT / 'scripts/diagnostics/data_quality_snapshot.py'))
NOW = datetime(2026, 12, 9, 20, tzinfo=timezone.utc)


def row(kind, payload):
    return {'kind': kind, 'payload': json.dumps(payload)}


def release(identity, started, status='published', checks=None):
    return {'release_id': identity, 'dag_run_id': identity, 'business_date': started[:10],
            'run_started_at': started, 'status': status,
            'quality_results': {'checks': checks if checks is not None else
                [{'check_name': 'finite_measurements', 'severity': 'error', 'violations': 0}]}}


def test_latest_failed_candidate_is_visible_separately_from_healthy_active_release():
    active = release('accepted', '2026-12-08T18:00:00Z')
    failed = release('candidate', '2026-12-09T18:00:00Z', 'failed',
        [{'check_name': 'source_window_reconciliation', 'severity': 'error', 'violations': 1}])
    result = AUDIT['build_snapshot']([
        row('active_marker', {'singleton': 1}), row('active_release', active),
        row('recent_release', active), row('recent_release', failed)], NOW)
    assert result['active_release']['quality']['failed_checks'] == []
    assert result['latest_attempt']['dag_run_id'] == 'candidate'
    assert result['latest_attempt']['release']['quality']['failed_checks'][0]['violations'] == 1
    assert result['latest_attempt']['evidence_gap'] == 'final_manifest_not_recorded'


def test_failed_feed_gate_without_registry_is_not_reported_as_healthy():
    result = AUDIT['build_snapshot']([row('recent_manifest', {
        'dag_run_id': 'feed_failure', 'recorded_at': '2026-12-09T18:02:00Z', 'outcome': 'failed',
        'manifest': {'run_started_at': '2026-12-09T18:00:00Z',
                     'task_states': {'trigger_oil': 'failed', 'run_bq_pipeline': 'upstream_failed'}}})], NOW)
    latest = result['latest_attempt']
    assert latest['manifest_outcome'] == 'failed' and latest['release'] is None
    assert 'release_quality_not_recorded' in latest['evidence_gap']
    assert 'active_marker_missing_or_not_unique' in result['active_marker_issues']


def test_warning_is_visible_even_when_release_was_published():
    entry = release('published_warning', '2026-12-09T18:00:00Z', checks=[
        {'check_name': 'forecast_scale', 'severity': 'warning', 'violations': 1}])
    result = AUDIT['release_summary'](entry)
    assert result['status'] == 'published'
    assert result['quality']['failed_checks'] == []
    assert result['quality']['warning_checks'][0]['check_name'] == 'forecast_scale'


@pytest.mark.parametrize('bad_count', [None, -1, True, '0', 0.0])
def test_invalid_check_evidence_is_never_treated_as_zero_violations(bad_count):
    result = AUDIT['quality_summary']({'quality_results': {'checks': [
        {'check_name': 'finite_measurements', 'severity': 'error', 'violations': bad_count}]}})
    assert result['evidence'] == 'invalid'
    assert result['invalid_checks'] == ['finite_measurements']


def test_absent_quality_results_are_unknown_not_passed():
    result = AUDIT['quality_summary']({})
    assert result['evidence'] == 'not_recorded'


def test_zero_violations_in_a_subset_do_not_imply_all_gates_ran():
    result = AUDIT['quality_summary'](release('subset', '2026-12-09T18:00:00Z'))
    assert result['evidence'] == 'partial'
    assert result['missing_checks'] and result['expected_checks'] == 39


def test_duplicate_check_does_not_replace_missing_coverage():
    check = {'check_name': 'finite_measurements', 'severity': 'error', 'violations': 0}
    result = AUDIT['quality_summary']({'quality_results': {'checks': [check, check]}})
    assert result['evidence'] == 'invalid'
    assert result['invalid_checks'] == ['duplicate:finite_measurements']


def test_latest_summary_retry_wins_without_changing_run_order_or_engineering_scope():
    def manifest(recorded, outcome):
        return row('recent_manifest', {'dag_run_id': 'manual', 'recorded_at': recorded,
            'outcome': outcome, 'manifest': {'run_started_at': '2026-12-09T18:00:00Z',
                'run_scope': {'engineering_validation': True}}})
    result = AUDIT['build_snapshot']([manifest('2026-12-09T18:02:00Z', 'failed'),
        manifest('2026-12-09T18:03:00Z', 'success')], NOW)
    assert len(result['recent_runs']) == 1
    assert result['latest_attempt']['manifest_outcome'] == 'success'
    assert result['latest_attempt']['engineering_validation'] is True


def test_oversized_audit_window_is_rejected_instead_of_silently_truncated():
    with pytest.raises(ValueError, match='bounded record count'):
        AUDIT['build_snapshot']([{}] * 501, NOW)


def test_active_marker_must_reference_a_published_registry_entry():
    result = AUDIT['build_snapshot']([row('active_marker', {'singleton': 1}),
        row('active_release', release('bad', '2026-12-09T18:00:00Z', 'failed'))], NOW)
    assert result['active_marker_issues'] == ['active_registry_entry_not_published']


def test_missing_weekday_is_unknown_and_engineering_run_does_not_fill_it():
    result = AUDIT['schedule_evidence']({'window_start': '2026-12-07', 'window_end': '2026-12-09',
        'today_deadline_passed': False}, [
        {'business_date': '2026-12-07', 'engineering_validation': False, 'manifest_outcome': 'success'},
        {'business_date': '2026-12-08', 'engineering_validation': True, 'manifest_outcome': 'success'}])
    assert result['dates_without_recorded_run'] == ['2026-12-08']
    assert len(result['days']) == 2  # Today's deadline has not passed.


def test_deadline_day_and_failure_evidence_are_preserved():
    result = AUDIT['schedule_evidence']({'window_start': '2026-12-09', 'window_end': '2026-12-09',
        'today_deadline_passed': True}, [
        {'business_date': '2026-12-09', 'engineering_validation': False, 'manifest_outcome': 'failed'}])
    assert result['days'][0]['outcomes'] == ['failed']
    assert result['dates_without_recorded_run'] == []
