from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from base.mongo import MongoConnector
import pandas as pd

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 29),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1)
}

db = MongoConnector("C_DATA").get_conn()
account_summary_collection = db["account_summary"]
latest_time = account_summary_collection.find_one(sort=[("current_time", -1)])["current_time"]

def merge_back_mongo(df):
    db = MongoConnector("T_MART").get_conn()
    collection = db["portfolio_performance"]
    # 依據 master_portfolio 和 current_time 做 upsert 操作，將 DataFrame 中每筆資料寫入 MongoDB
    for idx, row in df.iterrows():
        # 建立過濾條件：以 master_portfolio 與 current_time 為匹配鍵
        filter_query = {
            "portfolio": row["portfolio"],
            "current_time": row["current_time"]
        }
        # 更新內容：將整筆資料寫入，使用 $set
        update_data = {"$set": row.to_dict()}
        
        # 使用 upsert=True：如果匹配不到則插入
        result = collection.update_one(filter_query, update_data, upsert=True)
        # 你可以印出結果檢查每次操作是否成功
        print(f"Row {idx}: matched_count={result.matched_count}, modified_count={result.modified_count}")

def get_active_account_summary():

    db = MongoConnector("C_DATA").get_conn()
    account_summary_collection = db["account_summary"]

    qurey = {"current_time" : latest_time}
    account_summary_df = pd.DataFrame(list(account_summary_collection.find(qurey)))

    return account_summary_df

def get_latest_portfolio_performance():
    ddb = MongoConnector("T_MART").get_conn()
    collection = db["portfolio_performance"]
    latest_time = collection.find_one(sort=[("current_time", -1)])["current_time"]
    query = {"current_time": latest_time}

    return pd.DataFrame(list(collection.find(query)))

def process_row(row):
    latest_perfomance = get_latest_portfolio_performance()
    try:
        latest_stats = latest_perfomance[latest_perfomance['portfolio'] == row['portfolio']]
        latest_history_high = latest_stats['history_high'].values[0]
        latest_nav = latest_stats['nav'].values[0]
        latest_total_usd_value = latest_stats['total_usd_value'].values[0]
        latest_crr = latest_stats['crr'].values[0]
        latest_mdd = latest_stats['mdd'].values[0]

    except Exception as e:
        latest_history_high = 0
        latest_nav = row['total_usd_value']
        latest_total_usd_value = row['total_usd_value']
        latest_crr = 0
        latest_mdd = 0
        latest_stats = pd.DataFrame([{
            "portfolio": row['portfolio'],
            "total_usd_value" : row['total_usd_value'],
            "history_high": 0,
            "nav": row['total_usd_value'],
            "current_return" : 0,
            "crr": 0,
            "mdd": 0,
            "cd": 0
        }])
    total_usd_value = row['total_usd_value']
    history_high = max(float(row['total_usd_value']), latest_history_high)
    nav = float(latest_nav)
    current_return = ((float(row['total_usd_value']) - row['transfer_adjustment']) - latest_total_usd_value) / latest_total_usd_value if latest_total_usd_value != 0 else 0
    crr = (1 + latest_crr) * (1 + current_return) - 1
    cd = float(row['total_usd_value']) / latest_history_high - 1 if latest_history_high != 0 else 0
    mdd = min(cd, latest_mdd)
    return {
        "portfolio" : row['portfolio'],
        "total_usd_value" :total_usd_value,
        "history_high": history_high,
        "nav": nav,
        "current_return": current_return,
        "crr": crr,
        "cd": cd,
        "mdd": mdd,
        "current_time": row['current_time'],
        "tw_time": row['tw_time']
    }

def process_mongo_data(**kwargs):
    latest_account_summary = get_active_account_summary()
    processed = latest_account_summary.apply(process_row, axis=1)
    result = pd.DataFrame(processed.tolist())
    merge_back_mongo(result)
    return result


with DAG(
    dag_id='MART_portfolio_performance',
    default_args=default_args,
    description='cauculate the NAV(Net Asset Value),Current Return,CRR(Cumulative Return),CD(Current DrowDown),MDD(Maximum DrowDown)',
    schedule_interval="2,7,12,17,22,27,32,37,42,47,52,57 * * * *",
    catchup=False
) as dag:
    

    process_task = PythonOperator(
        task_id='process_mongo_data',
        python_callable=process_mongo_data,
        provide_context=True
    )

    process_task