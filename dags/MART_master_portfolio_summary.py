from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from plugins.base.mongo import MongoConnector
import pandas as pd

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 6),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1)
}

def floor_to_5min(dt):
    if isinstance(dt, str):
        dt = datetime.strptime(dt, "%Y-%m-%d %H:%M:%S")
    floored_minute = (dt.minute // 5) * 5
    return dt.replace(minute=floored_minute, second=0, microsecond=0)

def merge_back_mongo(df):
    db = MongoConnector("C_MART").get_conn()
    collection = db["master_portfolio_summary"]
    # 依據 master_portfolio 和 current_time 做 upsert 操作，將 DataFrame 中每筆資料寫入 MongoDB
    for idx, row in df.iterrows():
        # 建立過濾條件：以 master_portfolio 與 current_time 為匹配鍵
        filter_query = {
            "master_portfolio": row["master_portfolio"],
            "current_time": row["current_time"]
        }
        # 更新內容：將整筆資料寫入，使用 $set
        update_data = {"$set": row.to_dict()}
        
        # 使用 upsert=True：如果匹配不到則插入
        result = collection.update_one(filter_query, update_data, upsert=True)
        # 你可以印出結果檢查每次操作是否成功
        print(f"Row {idx}: matched_count={result.matched_count}, modified_count={result.modified_count}")

def balances_calculated(df):
    def explode_balances(row):
        # row['balances'] 是一個 dict，key 為幣種，value 為該幣種的數值字典
        records = []
        for currency, bal in row['balances'].items():
            new_row = row.copy()
            new_row['currency'] = currency
            # 將各欄位轉成數值（注意可能為字串，使用 float() 轉換）
            new_row['balance_total'] = float(bal.get('total', 0))
            new_row['balance_available'] = float(bal.get('available', 0))
            new_row['balance_notional'] = float(bal.get('notional', 0))
            new_row['balance_liability'] = float(bal.get('liability', 0))
            new_row['balance_interest'] = float(bal.get('interest', 0))
            records.append(new_row)
        return records

    # 針對每一筆資料拆解 balances
    exploded_rows = []
    for idx, row in df.iterrows():
        exploded_rows.extend(explode_balances(row))
        
    df_exploded = pd.DataFrame(exploded_rows)
    grouped = df_exploded.groupby(['master_portfolio','current_time','tw_time', 'currency']).agg({
        'balance_total': 'sum',
        'balance_available': 'sum',
        'balance_notional': 'sum',
        'balance_liability': 'sum',
        'balance_interest': 'sum'
    }).reset_index()
    # 將同一個 master_portfolio 下的貨幣資料轉換成一個 dictionary
    balances_df = grouped.groupby(['master_portfolio','current_time','tw_time']).apply(
        lambda g: g.set_index('currency')[['balance_total','balance_available','balance_notional','balance_liability','balance_interest']].to_dict(orient='index')
    )
    balances_df.name = 'balances'

    return balances_df


def process_mongo_data(**kwargs):
    
    db = MongoConnector("C_DATA").get_conn()

    # 讀取來源集合的資料
    portfolio_collection = db["portfolio"]
    query ={"status": "active"}
    portfolio = list(portfolio_collection.find(query))
    portfolio_df = pd.DataFrame(portfolio)

    # 讀取來源集合的資料
    account_collection = db["account_summary"]
    query = {
        "current_time": {
            "$gte": datetime.utcnow() - timedelta(minutes=3)
        }
    }
    account_summary = list(account_collection.find(query))
    account_df = pd.DataFrame(account_summary)

    #floor current_time & tw_time to 5 minutes
    account_df['current_time'] = account_df['current_time'].apply(floor_to_5min)
    account_df['tw_time'] = account_df['tw_time'].apply(floor_to_5min)

    df = pd.merge(portfolio_df,account_df, on="portfolio", how="inner").loc[:, ["portfolio","master_portfolio","current_time","tw_time","total_usd_value","transfer_adjustment","balances"]]
    df['total_usd_value'] = pd.to_numeric(df['total_usd_value'], errors='coerce')
    df['transfer_adjustment'] = pd.to_numeric(df['transfer_adjustment'], errors='coerce')

    balances = balances_calculated(df)
    normal_calculated = df.groupby(['current_time','tw_time','master_portfolio']).agg({
    "total_usd_value" : "sum",
    "transfer_adjustment" : "sum",
    })
    result = pd.merge(normal_calculated,pd.DataFrame(balances),on=['master_portfolio','current_time','tw_time'],how='inner')
    result.reset_index(inplace=True)
    print(result)
    merge_back_mongo(result)


with DAG(
    dag_id='MART_master_portfolio_summary',
    default_args=default_args,
    description='Update latest 3 minutes data group sum by master_portfolio',
    schedule_interval="2,7,12,17,22,27,32,37,42,47,52,57 * * * *",
    catchup=False
) as dag:
    
    # wait_parent1 = ExternalTaskSensor(
    #     task_id='wait_parent1_task',
    #     external_dag_id='DATA_account_summary',
    #     external_task_id='account_summary',
    #     timeout=180,
    #     poke_interval=30,
    #     mode='reschedule'
    # )

    process_task = PythonOperator(
        task_id='process_mongo_data',
        python_callable=process_mongo_data,
        provide_context=True
    )

    #wait_parent1 >> process_task
    process_task