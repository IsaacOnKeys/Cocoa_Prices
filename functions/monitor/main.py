"""Read-only watchdog outside the Airflow VM. All emitted alerts are structured logs."""

import hashlib
import json
import math
import os
import re
import statistics
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import functions_framework

BERLIN = ZoneInfo('Europe/Berlin')
MEASUREMENTS = ('cocoa_price', 'oil_price', 'precipitation', 'soil_moisture')


def quality_warnings(snapshot):
    """Keep accepted quality and the latest attempt separate, including pre-gate failure."""
    results = []
    for scope, key in [('accepted', 'quality_results'), ('candidate', 'latest_candidate_quality_results')]:
        value = snapshot.get(key)
        checks = value.get('checks') if isinstance(value, dict) else None
        warnings = [c.get('check_name') for c in checks or [] if isinstance(c, dict)
                    and c.get('severity') == 'warning' and isinstance(c.get('violations'), (int, float))
                    and c['violations'] > 0]
        results.append({'scope': scope, 'evidence': 'recorded' if isinstance(checks, list) and checks else 'unknown',
                        'checks_recorded': len(checks) if isinstance(checks, list) else 0, 'warnings': warnings})
    return results


def anomaly_report(snapshot):
    """Conservative advisory changes in acquired windows; not supplier truth or a statistical SLO."""
    profiles = snapshot.get('source_quality_profiles') or []
    target = snapshot.get('latest_candidate_release_id') or snapshot.get('release_id')
    report = []
    for measurement in MEASUREMENTS:
        minimum_samples = 15 if measurement in ('cocoa_price', 'oil_price') else 20
        current = [p for p in profiles if p['release_id'] == target and p['measurement'] == measurement]
        if len(current) != 1:
            report.append({'measurement': measurement, 'state': 'unknown', 'reason': 'no_unique_target_profile'})
            continue
        current = current[0]
        # One accepted baseline per prior business date; exclude retries and the target date.
        by_day = {}
        for row in sorted(profiles, key=lambda p: p['created_at']):
            if (row['measurement'] == measurement and row['status'] == 'published'
                    and row['business_date'] < current['business_date'] and row['observation_count'] >= minimum_samples):
                by_day[row['business_date']] = row
        history = list(by_day.values())[-10:]
        item = {'measurement': measurement, 'release_id': target, 'baseline_days': len(history),
                'policy': 'acquired_window_advisory_v1', 'warnings': [], 'checks': {}}
        if len(history) < 5:
            item.update(state='insufficient_history')
            report.append(item)
            continue
        count = current['observation_count']
        baseline_count = statistics.median(p['observation_count'] for p in history)
        if count < baseline_count * .5 or count > baseline_count * 2:
            item['warnings'].append('volume')
        item['checks']['volume'] = 'warning' if 'volume' in item['warnings'] else 'within_limits'
        baseline_missing = statistics.median(p['missing_count'] / p['observation_count'] for p in history)
        if count >= minimum_samples and current['missing_count'] / count > baseline_missing + .20:
            item['warnings'].append('missingness')
        item['checks']['missingness'] = ('insufficient_samples' if count < minimum_samples else
                                          'warning' if 'missingness' in item['warnings'] else 'within_limits')
        medians = [p['median_value'] for p in history
                   if p.get('median_value') is not None and math.isfinite(p['median_value'])]
        value = current.get('median_value')
        item['checks']['distribution_shift'] = 'insufficient_samples'
        if (len(medians) >= 5 and value is not None and math.isfinite(value)
                and count-current['missing_count'] >= minimum_samples):
            center = statistics.median(medians)
            mad = statistics.median(abs(v-center) for v in medians)
            floor = {'cocoa_price': 100, 'oil_price': 5, 'precipitation': 5, 'soil_moisture': .15}[measurement]
            threshold = max(6*mad, abs(center)*.20, floor)
            item.update(baseline_median_value=center, median_shift_threshold=threshold)
            if abs(value-center) > threshold:
                item['warnings'].append('distribution_shift')
            item['checks']['distribution_shift'] = 'warning' if 'distribution_shift' in item['warnings'] else 'within_limits'
        # Dry weather can legitimately have zero precipitation for long intervals.
        minimum_dates = 14 if measurement == 'soil_moisture' else 10
        if (measurement != 'precipitation' and current['recent_nonnull_dates'] >= minimum_dates
                and current['recent_distinct_values'] == 1):
            item['warnings'].append('flatline')
        item['checks']['flatline'] = ('not_applicable' if measurement == 'precipitation' else
                                     'insufficient_samples' if current['recent_nonnull_dates'] < minimum_dates else
                                     'warning' if 'flatline' in item['warnings'] else 'within_limits')
        state = ('warning' if item['warnings'] else
                 'partial' if 'insufficient_samples' in item['checks'].values() else 'within_advisory_limits')
        item.update(state=state,
                    observation_count=count, missing_count=current['missing_count'],
                    baseline_observations=baseline_count, baseline_missing_fraction=baseline_missing,
                    median_value=value)
        report.append(item)
    return report


def operating_window(now):
    if now.tzinfo is None:
        raise ValueError('Monitor timestamps must be timezone aware')
    local = now.astimezone(BERLIN)
    return local.weekday() < 5 and (18,45) <= (local.hour,local.minute) < (20,30)


def assess(now, snapshot, vm_status, started, oldest_message_seconds=0):
    local = now.astimezone(BERLIN)
    day = local.date().isoformat()
    alerts = []
    if not operating_window(now):
        return alerts
    if vm_status != 'RUNNING':
        alerts.append(('ERROR','vm_not_running','Airflow VM is not running during its operating window.'))
    run_recorded = snapshot.get('latest_run_business_date') == day and snapshot.get('latest_run_outcome') in {'success','failed'}
    if (local.hour,local.minute) >= (19,15) and not (started or run_recorded):
        alerts.append(('ERROR','run_missing','No source-run start was recorded for this business date.'))
    if snapshot.get('latest_run_business_date') == day and snapshot.get('latest_run_outcome') == 'failed':
        alerts.append(('ERROR','publication_blocked','The latest run failed; inspect its manifest and task states.'))
    deadline = datetime(local.year,local.month,local.day,20,0,tzinfo=BERLIN)
    if local >= deadline:
        if (snapshot.get('accepted_business_date') != day or snapshot.get('delivery_status') != 'current'
                or snapshot.get('original_publication_time') is None):
            alerts.append(('ERROR','release_missing','No complete accepted release by the 20:00 Berlin deadline.'))
        elif snapshot.get('original_publication_time') and snapshot['original_publication_time'] > deadline:
            alerts.append(('ERROR','release_late','A release arrived after its deadline; recovery does not erase the miss.'))
    if oldest_message_seconds > 300:
        alerts.append(('WARNING','backlog_aging','A source/consumer queue has messages older than five minutes.'))
    if snapshot.get('latest_candidate_status') == 'failed' and snapshot.get('latest_run_business_date') == day:
        if not any(a[1] == 'publication_blocked' for a in alerts):
            alerts.append(('ERROR','publication_blocked','The latest candidate failed; the accepted release remains separate.'))
    if any(row['warnings'] for row in quality_warnings(snapshot)):
        alerts.append(('WARNING','quality_warning','Stored SQL quality warnings require review; inspect accepted and candidate checks.'))
    report = anomaly_report(snapshot)
    if any(row['state'] == 'warning' for row in report):
        alerts.append(('WARNING','source_anomaly','An acquired source window changed beyond advisory limits; inspect source_quality_profiles.'))
    if snapshot.get('source_quality_profiles') is not None and any(row['state'] == 'unknown' for row in report):
        alerts.append(('WARNING','source_profile_unknown','Source anomaly evidence is incomplete; inspect the latest candidate and profiles.'))
    return alerts


def emit(project, now, severity, code, message, snapshot=None):
    record = {'severity':severity,'event':'operational_alert','code':code,'message':message,
              'business_date':now.astimezone(BERLIN).date().isoformat(),
              'incident_key':hashlib.sha256((now.astimezone(BERLIN).date().isoformat()+':'+code).encode()).hexdigest(),
              'dashboard_url':'https://console.cloud.google.com/monitoring/dashboards/builder/b5f39305-22ae-44ea-983e-ffb23c40de73?project='+project}
    if snapshot:
        record.update(release_id=snapshot.get('release_id'),manifest_id=snapshot.get('latest_manifest_id'),
                      dag_run_id=snapshot.get('latest_run_id'),task_states=snapshot.get('latest_task_states'),
                      candidate_release_id=snapshot.get('latest_candidate_release_id'),
                      quality_evidence=quality_warnings(snapshot),source_anomalies=anomaly_report(snapshot))
    print(json.dumps(record,default=str))


def get_snapshot(session, project, now):
    sql = f'''SELECT release_id,accepted_business_date,original_publication_time,delivery_status,
      latest_manifest_id,latest_run_id,latest_run_outcome,latest_run_business_date,latest_task_states,
      quality_results,latest_candidate_release_id,latest_candidate_status,latest_candidate_quality_results,
      TO_JSON(ARRAY(SELECT AS STRUCT * FROM `{project}.cocoa_related_studio.source_quality_profiles`
        ORDER BY business_date DESC,created_at DESC,measurement LIMIT 501)) AS source_quality_profiles
      FROM `{project}.cocoa_related_studio.operational_status`'''
    request_id = str(uuid.uuid5(uuid.NAMESPACE_URL,project+':monitor:'+str(int(now.timestamp())//900)))
    response = session.post(f'https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries',json={
        'query':sql,'useLegacySql':False,'location':'europe-west3','maximumBytesBilled':'67108864',
        'timeoutMs':10000,'requestId':request_id,'labels':{'app':'cocoa-prices','component':'watchdog'}},timeout=15)
    response.raise_for_status()
    data = response.json()
    if data.get('errors') or not data.get('jobComplete') or len(data.get('rows',[])) != 1:
        raise ValueError('Operational snapshot did not complete')
    result = {}
    for field, cell in zip(data['schema']['fields'],data['rows'][0]['f']):
        value = cell.get('v')
        if value is not None and field['type'] == 'TIMESTAMP':
            value = datetime.fromtimestamp(float(value),timezone.utc)
        if value is not None and field['type'] == 'JSON':
            value = json.loads(value)
        result[field['name']] = value
    if len(result.get('source_quality_profiles') or []) > 500:
        raise ValueError('Source profile result exceeded the bounded inventory')
    return result


@functions_framework.http
def check_analytics_delivery(request):
    now = datetime.now(timezone.utc)
    probe = (request.get_json(silent=True) or {}).get('probe') is True
    if not operating_window(now) and not probe:
        return {'status':'outside_operating_window'},200
    project = os.environ['GCP_PROJECT']
    if not re.fullmatch(r'[a-z][a-z0-9-]{4,29}',project):
        raise ValueError('Invalid monitor project')
    try:
        import google.auth
        from google.auth.transport.requests import AuthorizedSession

        credentials,_ = google.auth.default(scopes=['https://www.googleapis.com/auth/cloud-platform'])
        session = AuthorizedSession(credentials)
        snapshot = get_snapshot(session,project,now)
        response = session.get(f'https://compute.googleapis.com/compute/v1/projects/{project}/zones/europe-west3-c/instances/airflow-vm',timeout=8)
        response.raise_for_status()
        vm_status = response.json()['status']
        # A missing final manifest is not proof of an absent run; use the independent start log.
        day = now.astimezone(BERLIN).date().isoformat()
        response = session.post('https://logging.googleapis.com/v2/entries:list',json={
            'resourceNames':['projects/'+project],'pageSize':1,'orderBy':'timestamp desc',
            'filter':f'logName="projects/{project}/logs/cocoa-operations" jsonPayload.event="run_started" jsonPayload.business_date="{day}" NOT jsonPayload.engineering_validation=true'},timeout=8)
        response.raise_for_status()
        started = bool(response.json().get('entries'))
        subscriptions = json.loads(os.environ['WATCH_SUBSCRIPTIONS'])
        selector = ' OR '.join('resource.labels.subscription_id="'+name+'"' for name in subscriptions)
        response = session.get(f'https://monitoring.googleapis.com/v3/projects/{project}/timeSeries',params={
            'filter':'resource.type="pubsub_subscription" AND metric.type="pubsub.googleapis.com/subscription/oldest_unacked_message_age_by_region" AND ('+selector+')',
            'interval.startTime':(now-timedelta(minutes=10)).isoformat(),'interval.endTime':now.isoformat(),
            'pageSize':100,'view':'FULL'},timeout=8)
        response.raise_for_status()
        data = response.json()
        if data.get('nextPageToken'):
            raise ValueError('Queue metric result exceeded the bounded page')
        values = [float(s['points'][0]['value'].get('int64Value',0)) for s in data.get('timeSeries',[]) if s.get('points')]
        alerts = [] if probe else assess(now,snapshot,vm_status,started,max(values,default=0))
        for severity,code,message in alerts:
            emit(project,now,severity,code,message,snapshot)
        print(json.dumps({'severity':'INFO','event':'watchdog_complete','business_date':day,'alerts':len(alerts),
                          'delivery_status':snapshot.get('delivery_status'),'vm_status':vm_status,
                          'queue_series_sampled':len(values),'quality_evidence':quality_warnings(snapshot),
                          'source_anomalies':anomaly_report(snapshot)}))
        return {'status':'probe_checked' if probe else 'checked','alerts':len(alerts),
                'quality_evidence':quality_warnings(snapshot),'source_anomalies':anomaly_report(snapshot)},200
    except Exception:
        emit(project,now,'ERROR','monitor_failed','Watchdog could not verify delivery; inspect its logs and permissions.')
        return {'status':'monitor_failed'},503
