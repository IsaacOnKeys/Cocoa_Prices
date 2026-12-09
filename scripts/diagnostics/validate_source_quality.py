"""Validate candidate visibility and profiles using BigQuery session-temporary fixtures only."""

import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from scripts.deploy.render_delivery_sql import render  # noqa: E402


def fixture_sql():
    project = 'cocoa-prices-430315'
    replacements = {'analytics_delivery.release_runs': 'fixture_registry',
                    'analytics_delivery.run_manifests': 'fixture_manifests',
                    'analytics_delivery.frozen_inputs': 'fixture_inputs',
                    'cocoa_related_studio.product_delivery_status': 'fixture_products'}
    def body(kind):
        query = render(kind).split(' AS\n', 1)[1]
        for original, temporary in replacements.items():
            query = query.replace(f'`{project}.{original}`', temporary)
        return query
    setup = '\n'.join(f'CREATE TEMP TABLE {temporary} AS SELECT * FROM `{project}.{original}` WHERE FALSE;'
                      for original, temporary in replacements.items())
    return setup + '''
INSERT fixture_registry(release_id,business_date,dag_run_id,code_id,status,created_at,quality_results,last_error)
VALUES ('accepted',CURRENT_DATE('Europe/Berlin'),'healthy','fixture','published',CURRENT_TIMESTAMP(),
  JSON '{"checks":[{"check_name":"forecast_scale","severity":"warning","violations":1}]}',NULL),
 ('failed',CURRENT_DATE('Europe/Berlin'),'failed_run','fixture','failed',CURRENT_TIMESTAMP(),
  JSON '{"checks":[{"check_name":"source_missingness","severity":"error","violations":1}]}','Fixture failure'),
 ('engineering',CURRENT_DATE('Europe/Berlin'),'engineering','fixture','published',CURRENT_TIMESTAMP(),NULL,NULL);
INSERT fixture_manifests(manifest_id,release_id,business_date,dag_run_id,outcome,recorded_at,manifest)
VALUES ('healthy','accepted',CURRENT_DATE('Europe/Berlin'),'healthy','success',
  TIMESTAMP_SUB(CURRENT_TIMESTAMP(),INTERVAL 1 MINUTE),JSON '{}'),
 ('failed','failed',CURRENT_DATE('Europe/Berlin'),'failed_run','failed',CURRENT_TIMESTAMP(),JSON '{}'),
 ('engineering','engineering',CURRENT_DATE('Europe/Berlin'),'engineering','success',
  TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL 1 MINUTE),JSON '{"run_scope":{"engineering_validation":true}}');
INSERT fixture_products(product,release_id,accepted_business_date,delivery_status)
VALUES ('core_analytics','accepted',CURRENT_DATE('Europe/Berlin'),'current');
INSERT fixture_inputs(release_id,business_date,kind,feed,date,precipitation,soil_moisture)
VALUES ('accepted',CURRENT_DATE('Europe/Berlin'),'stage','weather',CURRENT_DATE('Europe/Berlin'),-999.0,0.5),
 ('accepted',CURRENT_DATE('Europe/Berlin'),'stage','weather',DATE_SUB(CURRENT_DATE('Europe/Berlin'),INTERVAL 1 DAY),2,NULL),
 ('accepted',CURRENT_DATE('Europe/Berlin'),'baseline','weather',CURRENT_DATE('Europe/Berlin'),100,100),
 ('engineering',CURRENT_DATE('Europe/Berlin'),'stage','weather',CURRENT_DATE('Europe/Berlin'),100,100);
CREATE TEMP TABLE profile_result AS
''' + body('source_quality_profiles_view') + '''
ASSERT (SELECT COUNT(*) FROM profile_result)=2 AS 'Only two weather profiles; engineering and baseline excluded';
ASSERT (SELECT observation_count=2 AND missing_count=1 FROM profile_result WHERE measurement='precipitation')
 AS 'Weather sentinel is missing and stage rows alone define volume';
ASSERT (SELECT observation_count=2 AND missing_count=1 FROM profile_result WHERE measurement='soil_moisture')
 AS 'Weather missingness is independent per measurement';
CREATE TEMP TABLE candidate_result AS
''' + body('operational_status_view') + '''
ASSERT (SELECT COUNT(*) FROM candidate_result)=1 AS 'A single operational snapshot';
ASSERT (SELECT release_id='accepted' AND latest_candidate_release_id='failed' AND latest_candidate_status='failed'
 AND JSON_VALUE(quality_results,'$.checks[0].severity')='warning'
 AND JSON_VALUE(latest_candidate_quality_results,'$.checks[0].severity')='error' FROM candidate_result)
 AS 'Accepted warning and failed candidate evidence remain independent';
INSERT fixture_manifests(manifest_id,business_date,dag_run_id,outcome,recorded_at,manifest)
VALUES ('pregate',CURRENT_DATE('Europe/Berlin'),'pregate','failed',
 TIMESTAMP_ADD(CURRENT_TIMESTAMP(),INTERVAL 2 MINUTE),JSON '{}');
CREATE TEMP TABLE pregate_result AS
''' + body('operational_status_view') + '''
ASSERT (SELECT release_id='accepted' AND latest_run_outcome='failed' AND latest_candidate_release_id IS NULL
 AND latest_candidate_quality_results IS NULL FROM pregate_result)
 AS 'Failure before SQL has unknown candidate evidence, not an accepted pass';
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        raise FileExistsError(args.output)
    from google.cloud import bigquery
    from google.oauth2.credentials import Credentials

    token = subprocess.run([shutil.which('gcloud.cmd') or shutil.which('gcloud'), 'auth',
                            'print-access-token', '--quiet'], capture_output=True, text=True, check=True, timeout=30)
    client = bigquery.Client(project='cocoa-prices-430315', location='europe-west3',
                             credentials=Credentials(token.stdout.strip()))
    # Script statements each incur billing minima; production SELECT remains 64 MiB.
    config = bigquery.QueryJobConfig(maximum_bytes_billed=268435456,
                                    labels={'app': 'cocoa-prices', 'component': 'quality-fixtures'})
    job = client.query(fixture_sql(), job_config=config)
    job.result(timeout=90)
    receipt = {'job_id': job.job_id, 'assertions': 6, 'passed': True,
               'bytes_processed': job.total_bytes_processed, 'bytes_billed': job.total_bytes_billed,
               'scope': 'Session-temporary fixtures only; no permanent data writes, suppliers or training.'}
    args.output.write_text(json.dumps(receipt, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(receipt))


if __name__ == '__main__':
    main()
