from datetime import datetime, timedelta
from krex.okx.client import Client as Okx_Client
from krex.bybit.client import Client as Bybit_Client
from krex.bitmart.client import Client as Bitmart_Client
from airflow import DAG
from airflow.operators.python import PythonOperator
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert
import pytz
import time

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 5, 2),
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}

tz = pytz.timezone("Asia/Taipei")

C_DATA = MongoConnector("C_DATA")
currency_list = [
    "USDT",
    "USD",
    "USDC"
]

current_time = datetime.now().replace(minute=0, second=0, microsecond=0)
tw_time = (
    datetime.now(tz).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
)

def okx_snapshot(currency):
    client = Okx_Client(
        api_key="afef1997-a90a-4dd2-bc2e-c74b500bbb03",
        api_secret="186529BB2AAD75A6B88E63A7EC1D3179",
        passphrase="Aras1234@",
    )
    try:
        data = client.get_interest_rate(ccy=currency)['data'][0]
        snapshot_result = {
            "exchange": "okx",
            "currency": currency,
            "interest_rate": float(data['interestRate']),
            'apr': float(data['interestRate']) * 24 * 365,
            "current_time": current_time,
            "tw_time": tw_time,
        }
        return snapshot_result
        
    except Exception as e:
        print(f"Error occurred while fetching data from OKX: {str(e)}")
        pass

def bybit_snapshot(currency):
    BYBIT_API_KEY = "VLOpq0qMKPNWhMbKVH"
    BYBIT_API_SECRET = "Q3OKhzHiVSOYE2tF8ns2My4mQU7B8d5MnbOt"

    client = Bybit_Client(
        api_key=BYBIT_API_KEY
        , api_secret=BYBIT_API_SECRET
    )
    try:
        data = client.get_historical_interest_rate(currency=currency)['result']['list'][0]
        snapshot_result = {
            "exchange": "bybit",
            "currency": currency,
            "interest_rate": float(data['hourlyBorrowRate']),
            'apr': float(data['hourlyBorrowRate']) * 24 * 365,
            "current_time": current_time,
            "tw_time": tw_time,
        }
        return snapshot_result
        
    except Exception as e:
        print(f"Error occurred while fetching data from Bybit: {str(e)}")
        pass

def interest_rate_snapshot(**kwargs):
    time.sleep(10)
    data = []
    for currency in currency_list:
        data.append(okx_snapshot(currency))
        data.append(bybit_snapshot(currency))
    result = [row for row in data if row is not None]
    C_DATA.merge_data(
        result, "exchange_interest_rate", ["exchange","currency","current_time"]
    )
    return(result)


with DAG(
    dag_id="DATA_exchange_interest_rate",
    default_args=default_args,
    description="Snapshot interest rates per exchange",
    schedule_interval="0 * * * *",
    catchup=False,
) as dag:
    process_task = PythonOperator(
        task_id="exchange_interest_rate",
        python_callable=interest_rate_snapshot,
        provide_context=True,
    )

    process_task
