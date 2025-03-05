from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from base.mongo import MongoConnector
from snapshot.factory import SnapshotFactory
import pandas as pd
import time

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 4),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1)
}


def portfolio_snapshot(**kwargs):
    mongo = MongoConnector("C_DATA").get_conn()
    active_portfolios = mongo["portfolio"].find({"status": "active"})

    for portfolio in active_portfolios:
        snapshot = SnapshotFactory(portfolio).get_handler()
        snapshot.get_account_summary()


with DAG(
    dag_id='DATA_strategy_log',
    default_args=default_args,
    description='Snapshot all active account current using strategy',
    schedule_interval="* * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='account_summary',
        python_callable=portfolio_snapshot,
        provide_context=True
    )

    process_task

