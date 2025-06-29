from airflow import DAG
from airflow.operators.python import PythonOperator
from krex.okx.client import Client as Okx_Client
from krex.bybit.client import Client as Bybit_Client
from krex.bitmart.client import Client as Bitmart_Client
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert
from datetime import datetime, timedelta
import time

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}

C_DATA = MongoConnector("C_DATA")
symbol_list = [
    "BTC-USDT-SWAP",
    "ETH-USDT-SWAP",
]

def time_interval_calculate(start_time, end_time):
    diff_hours = abs(int(start_time) / 1000 - int(end_time) / 1000) / 3600
    return f"{int(diff_hours)}h"


def okx_snapshot(symbol):
    client = Okx_Client()
    data = client.get_funding_rate_history(product_symbol=symbol, limit="2")['data']
    snapshot_result = {
        "exchange": "okx",
        "symbol": symbol,
        "funding_rate": float(data[0]['fundingRate']),
        "time_interval" : time_interval_calculate(data[0]['fundingTime'], data[1]['fundingTime']),
        "current_time": datetime.utcfromtimestamp(int(data[0]['fundingTime']) / 1000),
        "tw_time": (datetime.utcfromtimestamp(int(data[0]['fundingTime']) / 1000) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S"),
    }
    return snapshot_result

def bybit_snapshot(symbol):
    client = Bybit_Client()
    data = client.get_funding_rate_history(product_symbol=symbol, limit="2")['result']['list']
    snapshot_result = {
        "exchange": "bybit",
        "symbol": symbol,
        "funding_rate": float(data[0]['fundingRate']),
        "time_interval" : time_interval_calculate(data[0]['fundingRateTimestamp'], data[1]['fundingRateTimestamp']),
        "current_time": datetime.utcfromtimestamp(int(data[0]['fundingRateTimestamp']) / 1000),
        "tw_time": (datetime.utcfromtimestamp(int(data[0]['fundingRateTimestamp']) / 1000) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S"),
    }
    return snapshot_result

def bitmart_snapshot(symbol):
    client = Bitmart_Client()
    data = client.get_funding_rate_history(product_symbol=symbol, limit="2")['data']['list']
    snapshot_result = {
        "exchange": "bitmart",
        "symbol": symbol,
        "funding_rate": float(data[0]['funding_rate']),
        "time_interval" : time_interval_calculate(data[0]['funding_time'], data[1]['funding_time']),
        "current_time": datetime.utcfromtimestamp(int(data[0]['funding_time']) / 1000),
        "tw_time": (datetime.utcfromtimestamp(int(data[0]['funding_time']) / 1000) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S"),
    }
    return snapshot_result

def funding_rate_snapshot(**kwargs):
    time.sleep(10)
    result = []
    for symbol in symbol_list:
        result.append(okx_snapshot(symbol))
        result.append(bybit_snapshot(symbol))
        result.append(bitmart_snapshot(symbol))
    C_DATA.merge_data(
        result, "exchange_funding_rate", ["exchange","symbol","current_time"]
    )
    return(result)



with DAG(
    dag_id="DATA_exchange_funding_rate",
    default_args=default_args,
    description="Snapshot funding rates per exchange",
    schedule_interval="0 */2 * * *",
    catchup=False,
) as dag:
    process_task = PythonOperator(
        task_id="exchange_funding_rate",
        python_callable=funding_rate_snapshot,
        provide_context=True,
        tags=["C_DATA", "mongo"],
    )

    process_task
