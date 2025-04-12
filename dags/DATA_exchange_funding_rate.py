from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from base.mongo import MongoConnector
from alert.airflow_alert import AirflowAlert
import pytz
import requests

tz = pytz.timezone("Asia/Taipei")

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 12),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1),
    'on_failure_callback': AirflowAlert('slack').on_failure_callback
}

exchange_dic = {
    "bybit":  {
        "url" : "https://api.bybit.com",
        "funding_rate_endpoint": "/v5/market/tickers"
    }
}

def get_funding_rate(exchange,symbol, category):
    base_url = exchange_dic[exchange]["url"]
    endpoint = exchange_dic[exchange]["funding_rate_endpoint"]
    params = {
        "category": category,
        "symbol": symbol
    }
    response = requests.get(base_url + endpoint, params=params)
    data = response.json()
    if data['retCode'] == 0:
        funding_rate = data['result']['list'][0]['fundingRate']
        return funding_rate
    else:
        return None
    
def floor_to_5min(dt):
        if isinstance(dt, str):
            dt = datetime.strptime(dt, "%Y-%m-%d %H:%M:%S")
        floored_minute = (dt.minute // 5) * 5
        return dt.replace(minute=floored_minute, second=0, microsecond=0)

def funding_rate_snapshot(**kwargs):
    mongo = MongoConnector("C_DATA").get_conn()
    result = []
    for exchange in exchange_dic:
        funding_rate_swap = get_funding_rate(exchange,"BTCUSDT", "linear")
        funding_rate_inverse = get_funding_rate(exchange,"BTCUSD", "inverse")
        
        swap_snapshot_data = {
            "exchange": exchange,
            "symbol":"BTC-USDT-SWAP",
            "funding_rate": float(funding_rate_swap),
            "current_time":floor_to_5min(datetime.now()),
            "tw_time":floor_to_5min(datetime.now(tz)).strftime("%Y-%m-%d %H:%M:%S")
        }
        interest_snapshot_data = {
            "exchange": exchange,
            "symbol":"BTC-USD-INVERSE",
            "funding_rate": float(funding_rate_inverse),
            "current_time":floor_to_5min(datetime.now()),
            "tw_time":floor_to_5min(datetime.now(tz)).strftime("%Y-%m-%d %H:%M:%S")
        }
        result.append(swap_snapshot_data)
        result.append(interest_snapshot_data)
    mongo["exchange_funding_rate"].insert_many(result)
    


with DAG(
    dag_id='DATA_exchange_funding_rate',
    default_args=default_args,
    description='Snapshot funding rates per exchange',
    schedule_interval="*/5 * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='exchange_funding_rate',
        python_callable=funding_rate_snapshot,
        provide_context=True
    )

    process_task

