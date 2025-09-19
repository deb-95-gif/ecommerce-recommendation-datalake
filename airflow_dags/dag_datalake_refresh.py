"""Airflow DAG: E-commerce Data Lake Refresh
- Ingest raw events (assumed to be landed in S3 by upstream process)
- Trigger Glue job to prepare recommendation datasets
- Run small data quality checks
- Publish curated parquet to analytics zone and register Glue catalog tables
"""

from __future__ import annotations
from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3_prefix import S3PrefixSensor
from airflow.providers.amazon.aws.operators.glue import AwsGlueJobOperator
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import os
import logging

# DAG config
DEFAULT_ARGS = {
    'owner': 'data-eng',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

DAG_ID = 'datalake_daily_refresh'
S3_CONN_ID = 'aws_default'
PROJECT_BUCKET = os.getenv('RECO_BUCKET', 'your-datalake-bucket')
RAW_PREFIX = 'raw/events/'
CURATED_PREFIX = 'curated/recommender/'
GLUE_JOB_NAME = os.getenv('GLUE_JOB_NAME', 'reco-prepare-job')

def _simple_quality_check(**context):
    """Download a small sample parquet file from the curated zone and run simple checks using pandas."""
    import boto3, io, pandas as pd
    s3 = boto3.client('s3')
    sample_key = context['templates_dict'].get('sample_key')
    if not sample_key:
        raise ValueError('No sample_key provided')
    logging.info('Fetching sample: s3://%s/%s', PROJECT_BUCKET, sample_key)
    obj = s3.get_object(Bucket=PROJECT_BUCKET, Key=sample_key)
    data = obj['Body'].read()
    df = pd.read_parquet(io.BytesIO(data)) if sample_key.endswith('.parquet') else pd.read_csv(io.BytesIO(data))

    # Basic expectations
    distinct_users = df['user_id'].nunique() if 'user_id' in df.columns else 0
    nrows = len(df)
    logging.info('Sample rows=%s distinct_users=%s', nrows, distinct_users)
    if nrows == 0:
        raise AssertionError('Curated sample has 0 rows')
    if distinct_users < 10:
        raise AssertionError('Too few distinct users in sample')
    return {'rows': nrows, 'distinct_users': int(distinct_users)}

with DAG(
    DAG_ID,
    default_args=DEFAULT_ARGS,
    description='Daily refresh for e-commerce recommendation data lake',
    start_date=datetime(2024, 12, 1),
    schedule_interval='@daily',
    catchup=False,
    max_active_runs=1,
) as dag:

    start = EmptyOperator(task_id='start')

    wait_raw = S3PrefixSensor(
        task_id='wait_for_raw_events',
        bucket_name=PROJECT_BUCKET,
        prefix=RAW_PREFIX,
        aws_conn_id=S3_CONN_ID,
        poke_interval=60,
        timeout=60 * 60,
    )

    glue_prepare = AwsGlueJobOperator(
        task_id='glue_prepare_recommender',
        job_name=GLUE_JOB_NAME,
        script_location=f's3://{PROJECT_BUCKET}/glue-scripts/glue_prepare_recommenders.py',
        iam_role_name='GlueServiceRole',
        aws_conn_id=S3_CONN_ID,
    )

    sample_key = f"{CURATED_PREFIX}sample/recommender_sample.parquet"

    quality = PythonOperator(
        task_id='simple_quality_check',
        python_callable=_simple_quality_check,
        templates_dict={'sample_key': sample_key},
    )

    success = EmptyOperator(task_id='success', trigger_rule=TriggerRule.ALL_SUCCESS)
    failure = EmptyOperator(task_id='failure', trigger_rule=TriggerRule.ONE_FAILED)

    # dependencies
    start >> wait_raw >> glue_prepare >> quality >> success
    glue_prepare >> failure
    quality >> failure
