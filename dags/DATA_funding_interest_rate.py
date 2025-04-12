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
    'start_date': datetime(2025, 3, 4),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1),
    'on_failure_callback': AirflowAlert('slack').on_failure_callback
}

def get_funding_rate(symbol, category):
    base_url = "https://api.bybit.com"
    endpoint = "/v5/market/tickers"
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

def get_interest_rate(currency="USDC", vip_level="VIP0"):
    base_url = "https://api.bybit.com"
    endpoint = "/v5/crypto-loan/loanable-data"
    
    params = {
        "currency": currency,
        "vipLevel": vip_level
    }
    
    try:
        response = requests.get(base_url + endpoint, params=params)
        
        if response.status_code == 200:
            data = response.json()
            if data["retCode"] == 0:
                loan_info = data["result"]["vipCoinList"][0]["list"][0]
                return float(loan_info["flexibleHourlyInterestRate"])
            else:
                print(f"Error: {data['retMsg']}")
                return None
        else:
            print(f"Request failed with status code: {response.status_code}")
            return None
            
    except Exception as e:
        print(f"Error occurred: {str(e)}")
        return None
    
def snapshot(**kwargs):
    mongo = MongoConnector("C_DATA").get_conn()

    funding_rate_swap = get_funding_rate("BTCUSDT", "linear")
    funding_rate_inverse = get_funding_rate("BTCUSD", "inverse")
    interest_rate = get_interest_rate("USDC", "VIP0")
    
    snapshot_data = {
        "exchange": "bybit",
        "funding_rate_swap": float(funding_rate_swap),
        "funding_rate_inverse": float(funding_rate_inverse),
        "usdc_interest_rate": interest_rate,
        "usdc_8h_interest_rate": interest_rate * 8,
        "current_time": datetime.now().replace(second=0, microsecond=0),
        "tw_time": datetime.now(tz).replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    }
    mongo["funding_interest_rate"].insert_one(snapshot_data)
    


with DAG(
    dag_id='DATA_funding_interest_rate',
    default_args=default_args,
    description='Snapshot funding and interest rates',
    schedule_interval="5-59/5 * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='funding_interest_rate',
        python_callable=snapshot,
        provide_context=True
    )

    process_task

