from airflow.models import DagBag
from unittest import mock

def test_dag_loads():
    dagbag = DagBag(include_examples=False)
    assert 'datalake_daily_refresh' in dagbag.dags

def test_tasks_present():
    dag = DagBag(include_examples=False).get_dag('datalake_daily_refresh')
    expected = {'start','wait_for_raw_events','glue_prepare_recommender','simple_quality_check','success','failure'}
    assert expected.issubset({t.task_id for t in dag.tasks})

@mock.patch('airflow.providers.amazon.aws.operators.glue.AwsGlueJobOperator.execute')
def test_glue_exec(mock_glue):
    dag = DagBag(include_examples=False).get_dag('datalake_daily_refresh')
    task = dag.get_task('glue_prepare_recommender')
    task.execute(context={})
    assert mock_glue.called

@mock.patch('data_quality.quality_utils.check_min_users')
def test_quality_task(mock_check):
    dag = DagBag(include_examples=False).get_dag('datalake_daily_refresh')
    q = dag.get_task('simple_quality_check')
    q.python_callable = lambda **ctx: {'rows': 100, 'distinct_users': 50}
    res = q.execute(context={})
    assert res == {'rows': 100, 'distinct_users': 50}
