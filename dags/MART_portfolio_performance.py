from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from base.mongo import MongoConnector
from alert.airflow_alert import AirflowAlert
import pandas as pd
import time



default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 29),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=1),
    #'on_failure_callback': AirflowAlert('slack').on_failure_callback
}

C_DATA = MongoConnector("C_DATA")
account_summary = C_DATA.get_collection("account_summary_1_minute")
portfolio = C_DATA.get_collection("portfolio")

C_MART = MongoConnector("C_MART")
portfolio_performance = C_MART.get_collection("portfolio_performance")

def get_active_account_summary(target_time=None):

    pipeline = [
        # 先找出目前資料的最大 current_time
        {
            "$group": {
                "_id": None,
                "max_time": { "$max": "$current_time" }
            }
        },
        # 把最大時間存成變數（注意這邊需要用 $lookup 或 $facet 模擬 join，如果你想用純 pipeline，改用 $facet）
        {
            "$project": { "max_time": 1 }
        },
        # 用 $lookup 搭配 $mergeObjects 模擬 join 原 collection（或用 $facet 模式更穩定）
        {
            "$lookup": {
                "from": "account_summary_1_minute",  # 注意：這裡必須改成實際 collection 名
                "pipeline": [
                    {
                        "$match": {
                            "$expr": {
                                "$eq": ["$current_time", "$$max_time"]
                            }
                        }
                    }
                ],
                "let": { "max_time": "$max_time" },
                "as": "latest_docs"
            }
        },
        { "$unwind": "$latest_docs" },
        { "$replaceRoot": { "newRoot": "$latest_docs" } }
    ]
    account_summary_df = pd.DataFrame(list(account_summary.aggregate(pipeline)))
    portfolio_df = pd.DataFrame(list(portfolio.find({})))
    portfolio_df = portfolio_df[['portfolio','strategy']]

    df = pd.merge(portfolio_df, account_summary_df, on='portfolio', how='inner')

    return df

def get_latest_portfolio_performance():
    latest_time = portfolio_performance.find_one(sort=[("current_time", -1)])["current_time"]
    query = {"current_time": latest_time}

    return pd.DataFrame(list(portfolio_performance.find(query)))

def process_row(row):
    latest_perfomance = get_latest_portfolio_performance()
    portfolio = row['portfolio']
    strategy = row['strategy']
    total_usd_value = row['total_usd_value']
    transfer_adjustment = row['transfer_adjustment']
    net_value = total_usd_value + transfer_adjustment
    try:
        latest_stats = latest_perfomance[latest_perfomance['portfolio'] == row['portfolio']]
        latest_history_high = latest_stats['history_high'].values[0]
        latest_nav = latest_stats['nav'].values[0]
        latest_total_usd_value = latest_stats['total_usd_value'].values[0]
        latest_crr = latest_stats['crr'].values[0]
        latest_mdd = latest_stats['mdd'].values[0]
        

    except Exception as e:
        latest_history_high = 0
        latest_nav = 100
        latest_total_usd_value = net_value
        latest_crr = 0
        latest_mdd = 0
    # Current Return
    if latest_total_usd_value != 0:
        current_return = (net_value - latest_total_usd_value) / latest_total_usd_value
    else:
        current_return = 0
    # Cumulative Return(crr)
    crr = (1 + latest_crr) * (1 + current_return) - 1
    # Net Asset Value (NAV)
    nav = latest_nav * (1 + current_return)
    # history high
    history_high = max(nav, latest_history_high)
    # current drawdown (cd)
    if history_high != 0:
        cd = (nav / history_high) - 1
    else:
        cd = 0
    # maximum drawdown (mdd)
    mdd = min(cd, latest_mdd)
    return {
        "portfolio" : portfolio,
        "strategy" : strategy,
        "total_usd_value" : total_usd_value,  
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
    time.sleep(30) # Wait for account_summary_1_minute to be done
    latest_account_summary = get_active_account_summary()
    processed = latest_account_summary.apply(process_row, axis=1)
    result = pd.DataFrame(list(processed))
    C_MART.merge_data(result, "portfolio_performance", ['portfolio', 'current_time'])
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