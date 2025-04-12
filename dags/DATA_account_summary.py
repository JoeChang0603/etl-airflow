import sys, os
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.append(ROOT)

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from base.mongo import MongoConnector
from snapshot.factory import SnapshotFactory
from alert.airflow_alert import AirflowAlert
import traceback

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 4),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1),
    'on_failure_callback': AirflowAlert('slack').on_failure_callback
}


def portfolio_snapshot(**kwargs):
    mongo = MongoConnector("C_DATA").get_conn()
    active_portfolios = mongo["portfolio"].find({"status": "active"})

    for portfolio in active_portfolios:
        try:
            snapshot = SnapshotFactory(portfolio).get_handler()
            snapshot.snapshot_account_summary()
        except:
            traceback.print_exc()
            print(f"Error processing portfolio: {portfolio['portfolio']}")
            continue


with DAG(
    dag_id='DATA_account_summary',
    default_args=default_args,
    description='Snapshot all active account summary',
    schedule_interval="*/5 * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='account_summary',
        python_callable=portfolio_snapshot,
        provide_context=True
    )

    process_task

