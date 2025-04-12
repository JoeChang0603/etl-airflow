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
        "interest_rate_endpoint": "/v5/crypto-loan/loanable-data"
    }
}


def get_interest_rate(exchange,currency="USDC", vip_level="VIP0"):
    base_url = exchange_dic[exchange]["url"]
    endpoint = exchange_dic[exchange]["interest_rate_endpoint"]
    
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
    
def floor_to_5min(dt):
        if isinstance(dt, str):
            dt = datetime.strptime(dt, "%Y-%m-%d %H:%M:%S")
        floored_minute = (dt.minute // 5) * 5
        return dt.replace(minute=floored_minute, second=0, microsecond=0)

def interest_rate_snapshot(**kwargs):
    mongo = MongoConnector("C_DATA").get_conn()
    result = []
    for exchange in exchange_dic:
        usdc_interest_rate = get_interest_rate(exchange,"USDC", "VIP0")
        usdt_interest_rate = get_interest_rate(exchange,"USDT", "VIP0")
        
        interest_snapshot_data = {
            "exchange": "bybit",
            "usdc_interest_rate": usdc_interest_rate,
            "usdc_8h_interest_rate": usdc_interest_rate * 8,
            "usdt_interest_rate": usdt_interest_rate,
            "usdt_8h_interest_rate": usdt_interest_rate * 8,
            "current_time":floor_to_5min(datetime.now()),
            "tw_time":floor_to_5min(datetime.now(tz)).strftime("%Y-%m-%d %H:%M:%S")
        }
        result.append(interest_snapshot_data)
    mongo["exchange_interest_rate"].insert_many(result)

    


with DAG(
    dag_id='DATA_exchange_interest_rate',
    default_args=default_args,
    description='Snapshot interest rates per exchange',
    schedule_interval="*/5 * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='exchange_interest_rate',
        python_callable=interest_rate_snapshot,
        provide_context=True
    )

    process_task

