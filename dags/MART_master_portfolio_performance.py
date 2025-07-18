import time
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}


C_DATA = MongoConnector("C_DATA")
account_summary = C_DATA.get_collection("account_summary_1_minute")
portfolio = C_DATA.get_collection("portfolio")

C_MART = MongoConnector("C_MART")
master_portfolio_performance = C_MART.get_collection("master_portfolio_performance")

current_time = datetime.utcnow().replace(second=0, microsecond=0)

def get_active_account_summary():
    pipeline = [
        # ① 只留下最近 5 分鐘內的資料
        {"$match": {"current_time": {"$gte": current_time- timedelta(minutes=5), "$lte": current_time}}},

        # ② 標示 transfer_adjustment 是否為 0
        {"$addFields": {
            "non_zero": {"$cond": [{"$ne": ["$transfer_adjustment", 0]}, 1, 0]}
        }},

        # ③ 依 portfolio → non_zero(desc) → current_time(desc) 排序
        {"$sort": {"portfolio": 1, "non_zero": -1, "current_time": -1}},

        # ④ 每個 portfolio 取第一筆（最符合條件）
        {"$group": {"_id": "$portfolio", "best": {"$first": "$$ROOT"}}},
        {"$replaceRoot": {"newRoot": "$best"}},

        # ⑤ 不再需要輔助欄位 non_zero
        {"$project": {"non_zero": 0}},
    ]
    portfolio_df = pd.DataFrame(list(portfolio.find({"frequency": {"$ne": "1m"}})))
    account_summary_df = pd.DataFrame(list(account_summary.aggregate(pipeline)))

    df = pd.merge(portfolio_df, account_summary_df, on="portfolio", how="inner").loc[
        :,
        [
            "portfolio",
            "master_portfolio",
            "current_time",
            "tw_time",
            "total_usd_value",
            "transfer_adjustment",
        ],
    ]

    df["total_usd_value"] = df["total_usd_value"].apply(lambda x: round(x, 10))
    df["transfer_adjustment"] = df["transfer_adjustment"].apply(lambda x: round(x, 10))
    df['current_time'] = current_time
    df['tw_time'] = (current_time + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")
    df = (
        df.groupby(["master_portfolio", "current_time", "tw_time"])
        .agg({"total_usd_value": "sum", "transfer_adjustment": "sum"})
        .reset_index()
    )
    return df[~((df["total_usd_value"] == 0) & (df["transfer_adjustment"] == 0))]


def get_latest_portfolio_performance(master_portfolio):
    latest_time = master_portfolio_performance.find_one({"master_portfolio": master_portfolio},sort=[("current_time", -1)])[
        "current_time"
    ]
    query = {"current_time": latest_time}

    return pd.DataFrame(list(master_portfolio_performance.find(query)))


def process_row(row):
    master_portfolio = row["master_portfolio"]

    total_usd_value = row["total_usd_value"]
    transfer_adjustment = row["transfer_adjustment"]
    net_value = total_usd_value + transfer_adjustment
    try:
        latest_perfomance = get_latest_portfolio_performance(master_portfolio)
        latest_stats = latest_perfomance[
            latest_perfomance["master_portfolio"] == row["master_portfolio"]
        ]
        latest_history_high = latest_stats["history_high"].values[0]
        latest_nav = latest_stats["nav"].values[0]
        latest_total_usd_value = latest_stats["total_usd_value"].values[0]
        latest_crr = latest_stats["crr"].values[0]
        latest_mdd = latest_stats["mdd"].values[0]

    except Exception:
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
        "master_portfolio": master_portfolio,
        "total_usd_value": total_usd_value,
        "history_high": history_high,
        "nav": nav,
        "current_return": current_return,
        "crr": crr,
        "cd": cd,
        "mdd": mdd,
        "current_time": row["current_time"],
        "tw_time": row["tw_time"],
    }


def process_mongo_data(**kwargs):
    time.sleep(30)  # Wait for account_summary_1_minute to be done
    latest_account_summary = get_active_account_summary()
    processed = latest_account_summary.apply(process_row, axis=1)
    result = pd.DataFrame(list(processed))
    C_MART.merge_data(
        result, "master_portfolio_performance", ["master_portfolio", "current_time"]
    )
    return result


with DAG(
    dag_id="MART_master_portfolio_performance",
    default_args=default_args,
    description="cauculate the NAV(Net Asset Value),Current Return,CRR(Cumulative Return),CD(Current DrowDown),MDD(Maximum DrowDown)",
    schedule_interval="2,7,12,17,22,27,32,37,42,47,52,57 * * * *",
    catchup=False,
    tags=["C_MART", "mongo"],
) as dag:
    process_task = PythonOperator(
        task_id="process_mongo_data",
        python_callable=process_mongo_data,
        provide_context=True,
    )

    process_task
