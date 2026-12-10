"""Import the complete DAG against task API boundary doubles and inspect wiring."""

from datetime import timedelta
import json
from pathlib import Path
import runpy
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def dag_api(monkeypatch):
    modules = {}
    paths = ['airflow', 'airflow.sdk', 'airflow.sdk.exceptions', 'airflow.providers', 'airflow.providers.standard',
             'airflow.providers.standard.operators', 'airflow.providers.standard.operators.python',
             'airflow.providers.standard.sensors', 'airflow.providers.standard.sensors.python',
             'airflow.providers.google', 'airflow.providers.google.cloud', 'airflow.providers.google.cloud.hooks',
             'airflow.providers.google.cloud.hooks.bigquery', 'airflow.providers.google.cloud.hooks.pubsub',
             'airflow.providers.google.cloud.hooks.gcs', 'airflow.utils', 'airflow.utils.trigger_rule']
    for name in paths:
        value = ModuleType(name)
        value.__path__ = []
        modules[name] = value
        monkeypatch.setitem(sys.modules, name, value)
        if '.' in name:
            parent, child = name.rsplit('.', 1)
            setattr(modules[parent], child, value)
    active = []

    class DAG:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
            self.tasks = []

        def __enter__(self):
            active.append(self)
            return self

        def __exit__(self, *_):
            active.pop()

        @property
        def task_ids(self):
            return [task.task_id for task in self.tasks]

    class Operator:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)
            self.downstream_task_ids = set()
            active[-1].tasks.append(self)

        def __rshift__(self, other):
            self.downstream_task_ids.update(task.task_id for task in (other if isinstance(other, list) else [other]))
            return other

        def __rrshift__(self, other):
            for task in other:
                task >> self
            return self

    def chain(*groups):
        for before, after in zip(groups, groups[1:]):
            for task in before if isinstance(before, list) else [before]:
                task >> after

    class AirflowException(Exception):
        pass

    class AirflowFailException(AirflowException):
        pass

    sdk = modules['airflow.sdk']
    sdk.DAG, sdk.chain = DAG, chain
    sdk.Variable = SimpleNamespace(get=lambda name, default=None: default)
    modules['airflow.sdk.exceptions'].AirflowException = AirflowException
    modules['airflow.sdk.exceptions'].AirflowFailException = AirflowFailException
    modules['airflow.providers.standard.operators.python'].PythonOperator = Operator
    modules['airflow.providers.standard.sensors.python'].PythonSensor = Operator
    for name, cls in [('bigquery', 'BigQueryHook'), ('pubsub', 'PubSubHook'), ('gcs', 'GCSHook')]:
        setattr(modules['airflow.providers.google.cloud.hooks.' + name], cls, Mock())
    modules['airflow.utils.trigger_rule'].TriggerRule = SimpleNamespace(ALL_DONE='all_done', ALL_SUCCESS='all_success')
    return SimpleNamespace(modules=modules, sdk=sdk, AirflowException=AirflowException)


def load_dag():
    return runpy.run_path(str(Path(__file__).resolve().parents[2] / 'airflow/dags/cocoa_daily.py'))


def test_full_dag_has_nine_tasks_and_requires_every_feed(dag_api):
    ns = load_dag()
    dag = ns['dag']
    tasks = {task.task_id: task for task in dag.tasks}
    assert len(tasks) == 9 and dag.max_active_runs == 1 and dag.catchup is False
    assert dag.schedule == '0 19 * * 1-5' and dag.dagrun_timeout == timedelta(minutes=60)
    assert tasks['capture_baseline'].downstream_task_ids == {'trigger_cocoa', 'trigger_oil', 'trigger_weather'}
    for feed in ('cocoa', 'oil', 'weather'):
        assert tasks['trigger_' + feed].downstream_task_ids == {'wait_' + feed + '_rows'}
        sensor = tasks['wait_' + feed + '_rows']
        assert sensor.downstream_task_ids == {'run_bq_pipeline', 'summary'}
        assert sensor.mode == 'reschedule' and sensor.soft_fail is False and sensor.retries == 0
    assert tasks['run_bq_pipeline'].trigger_rule == 'all_success'
    assert tasks['run_bq_pipeline'].downstream_task_ids == {'summary'}
    assert tasks['summary'].trigger_rule == 'all_done'


def test_full_dag_rejects_unbounded_sensor_configuration(dag_api):
    dag_api.sdk.Variable.get = lambda name, default=None: '100' if name == 'PROGRESS_TIMEOUT_MIN' else default
    with pytest.raises(ValueError, match='timeout'):
        load_dag()


@pytest.mark.parametrize('missing', [False, True])
def test_release_callable_fetches_verified_routine_and_records_request(dag_api, monkeypatch, missing):
    ns = load_dag()
    fn = ns['run_release_fn']
    scope = fn.__globals__
    client = dag_api.modules['airflow.providers.google.cloud.hooks.bigquery'].BigQueryHook.return_value.get_client.return_value
    client.get_routine.return_value.body = 'verified body'
    if missing:
        client.get_routine.side_effect = RuntimeError('private exception')
    request = {'release_id': 'a'*64, 'code_id': 'b'*64}
    monkeypatch.setitem(scope, '_release_request', Mock(return_value=request))
    run = Mock(return_value={'release_id': 'a'*64, 'model_id': 'model', 'job_id': 'job'})
    monkeypatch.setitem(scope, '_run_release_job', run)
    ti, dag_run, check = Mock(), Mock(), Mock()
    if missing:
        with pytest.raises(dag_api.AirflowException, match='unavailable'):
            fn(ti, dag_run)
        ti.xcom_push.assert_not_called()
    else:
        assert fn(ti, dag_run, before_submit=check)['job_id'] == 'job'
        ti.xcom_push.assert_called_once_with(key='release_request', value=request)
        run.assert_called_once_with(client, request, before_submit=check)


def test_airflow_validator_requires_fresh_matching_isolated_home(diagnostic, tmp_path, monkeypatch, dag_api, capsys):
    m = diagnostic('validate_airflow_runtime')
    home = tmp_path / 'isolated-test'
    monkeypatch.setenv('AIRFLOW_HOME', str(home))
    monkeypatch.setenv('AIRFLOW__DATABASE__SQL_ALCHEMY_CONN', 'sqlite:///' + str(home / 'airflow.db'))
    monkeypatch.setenv('AIRFLOW__CORE__EXECUTOR', 'LocalExecutor')
    real_run_path = m.runpy.run_path
    states = {'source': 'failed', 'publish': 'upstream_failed', 'summary': 'failed'}

    def probe_test(**kwargs):
        (home / 'observed.json').write_text(json.dumps({key: value for key, value in states.items() if key != 'summary'}))
        return SimpleNamespace(state='failed', get_task_instances=lambda: [SimpleNamespace(task_id=key, state=value) for key, value in states.items()])

    def run_path(path, **kwargs):
        if str(path).endswith('failure_probe.py'):
            assert 'must_not_publish' in Path(path).read_text()
            return {'dag': SimpleNamespace(test=probe_test)}
        return real_run_path(path, **kwargs)

    monkeypatch.setattr(m.runpy, 'run_path', run_path)
    process = Mock()
    monkeypatch.setattr(m.subprocess, 'run', process)
    m.main()
    assert 'RUNTIME_JSON=' in capsys.readouterr().out
    process.assert_called_once_with(['airflow', 'db', 'migrate'], check=True, timeout=120)
    (home / 'airflow.db').touch()
    with pytest.raises(RuntimeError, match='fresh isolated'):
        m.main()
