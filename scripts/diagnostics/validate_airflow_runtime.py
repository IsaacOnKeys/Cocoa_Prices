"""Exercise actual Airflow task failure propagation in an isolated local database."""

import json
import os
import runpy
import subprocess
import sys
from pathlib import Path

PROBE = '''
from airflow.sdk import DAG
from airflow.sdk.exceptions import AirflowException
from airflow.providers.standard.operators.python import PythonOperator
from pathlib import Path
import json
import os
import pendulum

def unavailable():
    raise AirflowException('Intentional isolated source failure')

def must_not_publish():
    raise AssertionError('Downstream publication must never execute')

def observe_failure(ti, dag_run):
    states = ti.get_task_states(dag_id=dag_run.dag_id, run_ids=[dag_run.run_id],
                               task_ids=['source', 'publish'])[dag_run.run_id]
    assert states == {'source': 'failed', 'publish': 'upstream_failed'}, states
    Path(os.environ['AIRFLOW_HOME'], 'observed.json').write_text(json.dumps(states))
    raise AirflowException('Manifest preserves upstream failure after observing task states')

with DAG('isolated_failure_semantics', start_date=pendulum.datetime(2026, 1, 1, tz='UTC'),
         schedule=None, catchup=False) as dag:
    source = PythonOperator(task_id='source', python_callable=unavailable, retries=0)
    publish = PythonOperator(task_id='publish', python_callable=must_not_publish, retries=0)
    summary = PythonOperator(task_id='summary', python_callable=observe_failure,
                             trigger_rule='all_done', retries=0)
    source >> publish
    [source, publish] >> summary
'''


def main():
    if sys.version_info[:2] != (3, 11):
        raise RuntimeError('Python 3.11 required')
    home = Path(os.environ['AIRFLOW_HOME']).resolve()
    database = home / 'airflow.db'
    if (not home.name.startswith('isolated-') or database.exists()
            or os.environ.get('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN') != 'sqlite:///' + str(database)
            or os.environ.get('AIRFLOW__CORE__EXECUTOR') != 'LocalExecutor'):
        raise RuntimeError('A fresh isolated-* Airflow home and matching SQLite database are required')
    folder = home / 'dags'
    folder.mkdir(parents=True)
    os.environ['AIRFLOW__CORE__DAGS_FOLDER'] = str(folder)
    fixture = folder / 'failure_probe.py'
    fixture.write_text(PROBE)
    import pendulum

    # Caller supplies a disposable AIRFLOW_HOME/database, no credentials or network.
    subprocess.run(['airflow', 'db', 'migrate'], check=True, timeout=120)
    root = Path(__file__).resolve().parents[2]
    application = runpy.run_path(str(root / 'airflow/dags/cocoa_daily.py'))['dag']
    expected = {'capture_baseline', 'run_bq_pipeline', 'summary'}
    expected.update('trigger_' + feed for feed in ('cocoa', 'oil', 'weather'))
    expected.update('wait_' + feed + '_rows' for feed in ('cocoa', 'oil', 'weather'))
    assert set(application.task_ids) == expected and application.max_active_runs == 1

    probe = runpy.run_path(str(fixture))['dag']
    run = probe.test(logical_date=pendulum.datetime(2026, 1, 2, tz='UTC'))
    states = {task.task_id: task.state for task in run.get_task_instances()}
    assert run.state == 'failed' and states == {'source': 'failed', 'publish': 'upstream_failed',
                                              'summary': 'failed'}, states
    assert json.loads((home / 'observed.json').read_text()) == {
        'source': 'failed', 'publish': 'upstream_failed'}
    print('RUNTIME_JSON=' + json.dumps({'python': sys.version.split()[0], 'application_tasks': len(application.tasks),
                                      'failure_states': states, 'cloud_io': False}))


if __name__ == '__main__':
    main()
