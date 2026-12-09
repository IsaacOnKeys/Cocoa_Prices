"""Read bounded release/manifest evidence; never acquire, publish, or modify data."""

import argparse
import json
import re
import shutil
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PROJECT = 'cocoa-prices-430315'
LOCATION = 'europe-west3'
MAX_RECORDS = 500
ROOT = Path(__file__).resolve().parents[2]


def expected_checks():
    names = set()
    for filename in ('input_checks.sql', 'output_checks.sql'):
        text = (ROOT / 'sql/quality' / filename).read_text(encoding='utf-8')
        names.update(re.findall(r"'(?:input|output)'(?: AS stage)?\s*,\s*'([a-z][a-z0-9_]+)'", text))
    names.discard('source_age_')
    names.update('source_age_' + value for value in (
        'cocoa_cocoa_price', 'oil_oil_price', 'weather_precipitation', 'weather_soil_moisture'))
    return names


EXPECTED_CHECKS = expected_checks()
SQL = '''
SELECT 'audit_window' AS kind, TO_JSON_STRING(STRUCT(
  DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL @days_minus_one DAY) AS window_start,
  CURRENT_DATE('Europe/Berlin') AS window_end,
  CURRENT_TIME('Europe/Berlin') >= TIME '20:00:00' AS today_deadline_passed)) AS payload
UNION ALL
SELECT 'active_marker', TO_JSON_STRING(a)
FROM `cocoa-prices-430315.analytics_delivery.active_release` a
UNION ALL
SELECT 'active_release', TO_JSON_STRING(r)
FROM `cocoa-prices-430315.analytics_delivery.active_release` a
JOIN `cocoa-prices-430315.analytics_delivery.release_runs` r USING(release_id,business_date)
WHERE a.singleton=1
UNION ALL
SELECT 'recent_release', TO_JSON_STRING(r)
FROM `cocoa-prices-430315.analytics_delivery.release_runs` r
WHERE business_date BETWEEN DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL @days_minus_one DAY)
  AND CURRENT_DATE('Europe/Berlin')
UNION ALL
SELECT 'recent_manifest', TO_JSON_STRING(m)
FROM `cocoa-prices-430315.analytics_delivery.run_manifests` m
WHERE business_date BETWEEN DATE_SUB(CURRENT_DATE('Europe/Berlin'), INTERVAL @days_minus_one DAY)
  AND CURRENT_DATE('Europe/Berlin')
LIMIT 501
'''


def quality_summary(release):
    quality = (release or {}).get('quality_results') or {}
    if isinstance(quality, str):
        quality = json.loads(quality)
    checks = quality.get('checks')
    if not isinstance(checks, list) or not checks:
        return {'evidence': 'not_recorded', 'checks_recorded': 0,
                'failed_checks': [], 'warning_checks': [], 'invalid_checks': []}
    failed, warnings, invalid, seen = [], [], [], set()
    for check in checks:
        if (not isinstance(check, dict) or not check.get('check_name')
                or check.get('severity') not in {'error', 'warning'}
                or type(check.get('violations')) is not int or check['violations'] < 0):
            invalid.append(check.get('check_name', 'unnamed') if isinstance(check, dict) else 'unnamed')
            continue
        if check['check_name'] in seen:
            invalid.append('duplicate:' + check['check_name'])
        seen.add(check['check_name'])
        if check['violations']:
            item = {key: check.get(key) for key in ('stage', 'check_name', 'severity', 'violations', 'detail')}
            (failed if check['severity'] == 'error' else warnings).append(item)
    missing, unknown = sorted(EXPECTED_CHECKS - seen), sorted(seen - EXPECTED_CHECKS)
    return {'evidence': 'invalid' if invalid else 'partial' if missing or unknown else 'recorded',
            'checks_recorded': len(checks), 'expected_checks': len(EXPECTED_CHECKS),
            'missing_checks': missing, 'unrecognized_checks': unknown,
            'completed_stage': quality.get('completed_stage'),
            'failed_checks': failed, 'warning_checks': warnings, 'invalid_checks': invalid}


def release_summary(release):
    if not release:
        return None
    result = {key: release.get(key) for key in
              ('release_id', 'business_date', 'dag_run_id', 'status', 'created_at',
               'run_started_at', 'published_at', 'input_cutoff', 'code_id', 'model_id')}
    result['quality'] = quality_summary(release)
    sources = release.get('source_receipts') or {}
    if isinstance(sources, str):
        sources = json.loads(sources)
    result['sources'] = {feed: {key: (sources.get(feed) or {}).get(key) for key in
        ('acquisition_id', 'acquired_at', 'observations', 'source_ages',
         'receipt_object', 'receipt_generation', 'receipt_sha256', 'engineering_validation')}
        for feed in ('cocoa', 'oil', 'weather')}
    return result


def timestamp(value):
    if not value:
        return datetime.min.replace(tzinfo=timezone.utc)
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('Evidence timestamps must include a timezone')
    return parsed


def schedule_evidence(window, runs):
    if not window:
        return {'evidence': 'window_not_recorded'}
    start, end = date.fromisoformat(window['window_start']), date.fromisoformat(window['window_end'])
    if not window['today_deadline_passed']:
        end -= timedelta(days=1)
    days = []
    day = start
    while day <= end:
        if day.weekday() < 5:
            observed = [r for r in runs if r['business_date'] == day.isoformat()
                        and r['engineering_validation'] is False]
            outcomes = sorted({r['manifest_outcome'] or 'not_recorded' for r in observed})
            days.append({'business_date': day.isoformat(), 'runs_recorded': len(observed),
                         'outcomes': outcomes, 'evidence': 'recorded' if observed else 'not_recorded'})
        day += timedelta(days=1)
    return {'scope': 'Weekdays whose 20:00 Berlin deadline has passed; not an on-time SLO calculation.',
            'days': days, 'dates_without_recorded_run': [d['business_date'] for d in days if not d['runs_recorded']]}


def build_snapshot(records, checked_at):
    if len(records) > MAX_RECORDS:
        raise ValueError('Audit window exceeds the bounded record count; use a shorter window')
    groups = {name: [] for name in ('audit_window', 'active_marker', 'active_release', 'recent_release', 'recent_manifest')}
    for row in records:
        groups[row['kind']].append(json.loads(row['payload']))
    issues = []
    markers = groups['active_marker']
    if len(markers) != 1 or markers[0].get('singleton') != 1:
        issues.append('active_marker_missing_or_not_unique')
    active = groups['active_release']
    if len(active) != 1:
        issues.append('active_registry_reference_missing_or_not_unique')
    elif active[0].get('status') != 'published':
        issues.append('active_registry_entry_not_published')
    latest_manifests = {}
    for manifest in groups['recent_manifest']:
        run = manifest['dag_run_id']
        if run not in latest_manifests or timestamp(manifest.get('recorded_at')) > timestamp(latest_manifests[run].get('recorded_at')):
            latest_manifests[run] = manifest
    by_run = {r['dag_run_id']: r for r in groups['recent_release']}
    runs = []
    for run_id in by_run.keys() | latest_manifests.keys():
        manifest = latest_manifests.get(run_id)
        registry = by_run.get(run_id)
        document = (manifest or {}).get('manifest') or {}
        if isinstance(document, str):
            document = json.loads(document)
        # A failed feed gate can produce a manifest without ever creating a release.
        entry = {'dag_run_id': run_id, 'manifest_outcome': (manifest or {}).get('outcome'),
                 'business_date': (manifest or registry or {}).get('business_date'),
                 'manifest_recorded_at': (manifest or {}).get('recorded_at'),
                 'run_started_at': (registry or {}).get('run_started_at') or document.get('run_started_at'),
                 'engineering_validation': (document.get('run_scope') or {}).get('engineering_validation'),
                 'task_states': document.get('task_states'),
                 'release': release_summary(registry)}
        if not manifest:
            entry['evidence_gap'] = 'final_manifest_not_recorded'
        elif not registry:
            entry['evidence_gap'] = 'release_quality_not_recorded; inspect upstream task states'
        runs.append(entry)
    runs.sort(key=lambda r: (timestamp(r.get('run_started_at')), timestamp(r.get('manifest_recorded_at'))), reverse=True)
    window = groups['audit_window'][0] if len(groups['audit_window']) == 1 else None
    return {'checked_at': checked_at.isoformat(), 'project': PROJECT,
            'audit_window': window, 'scheduled_run_evidence': schedule_evidence(window, runs),
            'scope': 'Recorded SQL checks and run evidence; not a certification of all data-quality topics.',
            'active_marker_issues': issues, 'active_release': release_summary(active[0]) if len(active) == 1 else None,
            'latest_attempt': runs[0] if runs else None, 'recent_runs': runs,
            'known_scope_limits': ['Publisher truth is not independently verified for every feed.',
                'Native catalog drift and declared column lineage are checked separately by curate_catalog.py.',
                'Source anomaly profiles and advisory baselines are evaluated separately by the deployed watchdog.',
                'Alert configuration and notification delivery require separate verification.']}


def collect(days):
    from google.cloud import bigquery
    from google.oauth2.credentials import Credentials

    cli = shutil.which('gcloud.cmd') or shutil.which('gcloud')
    token = subprocess.run([cli, 'auth', 'print-access-token', '--quiet', '--verbosity=error'],
                           capture_output=True, text=True, timeout=30)
    if token.returncode or not token.stdout.strip():
        raise RuntimeError('Cloud authentication failed; CLI output suppressed')
    client = bigquery.Client(project=PROJECT, location=LOCATION,
                            credentials=Credentials(token.stdout.strip()))
    config = bigquery.QueryJobConfig(maximum_bytes_billed=67108864,
        query_parameters=[bigquery.ScalarQueryParameter('days_minus_one', 'INT64', days - 1)],
        labels={'app': 'cocoa-prices', 'component': 'quality-audit'})
    job = client.query(SQL, job_config=config, location=LOCATION, retry=None, job_retry=None, timeout=30)
    rows = [dict(row) for row in job.result(timeout=90, job_retry=None)]
    return rows, {'job_id': job.job_id, 'bytes_processed': job.total_bytes_processed,
                  'bytes_billed': job.total_bytes_billed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--days', type=int, default=14)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.days <= 31:
        parser.error('--days must be between 1 and 31')
    if args.output.exists():
        parser.error('Output already exists; preserve the earlier receipt')
    now = datetime.now(timezone.utc)
    try:
        records, job = collect(args.days)
        result = build_snapshot(records, now)
    except Exception:
        raise SystemExit('Quality snapshot failed; no health conclusion or production change was made.') from None
    result.update(query_job=job)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open('x', encoding='utf-8') as output:
        json.dump(result, output, indent=2)
        output.write('\n')
    print(json.dumps({'receipt': str(args.output), 'runs_observed': len(result['recent_runs']),
                      'active_marker_issues': result['active_marker_issues'], 'query_job': job}))


if __name__ == '__main__':
    main()
