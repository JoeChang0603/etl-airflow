import time
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}


C_DATA = MongoConnector("C_DATA")
account_summary = C_DATA.get_collection("account_summary_1_minute")
portfolio = C_DATA.get_collection("portfolio")

C_MART = MongoConnector("C_MART")
master_portfolio_performance = C_MART.get_collection("master_portfolio_performance")

current_time = datetime.utcnow().replace(second=0, microsecond=0)

aggr_list = {
    "pmm" : [
        "pmm-bitmex-chen", "pmm-bybit-chen", "pmm-bybit-chen-2", "pmm-okx-chen", 
        "pmm-bitmex-liao", "pmm-okx-liao", "pmm-okx-liao-2",  "pmm-bybit-liao", 
        "pmm-okx-mi", "pmm-okx-mi-2", "pmm-bitmex-mi", "pmm-bybit-mi"]
}

def get_active_account_summary() -> pd.DataFrame:
    """
    從 portfolio 撈出 frequency="1m" 的組別，並合併 account_summary 中最新一筆資料，
    再針對 master_portfolio 做彙總（求 sum），只回傳非零的組別。

    :return: DataFrame，欄位包含：
        - master_portfolio
        - current_time
        - tw_time
        - total_usd_value
        - transfer_adjustment
    """
    pipeline = [
        {
            "$match": {
                "frequency": "1m",
                "status": "active"
            }
        }
    ]
    latest_doc = list(portfolio.aggregate(pipeline))
    portfolio_df = pd.DataFrame(latest_doc)

    pipeline = [
            {"$sort": {"portfolio": 1, "current_time": -1}},  # 先依 portfolio 排，再按 current_time 降序
            {
                "$group": {
                    "_id": "$portfolio",
                    "doc": {"$first": "$$ROOT"}  # 每組 portfolio 保留 current_time 最大的那筆
                }
            },
            {"$replaceRoot": {"newRoot": "$doc"}}
    ]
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

    pieces = [df]
    for group_name, portfolios in aggr_list.items():
        sub = df[df["portfolio"].isin(portfolios)].copy()
        if sub.empty:
            continue
        sub["master_portfolio"] = group_name
        sub["portfolio"] = group_name
        pieces.append(sub)
    
    df = pd.concat(pieces, ignore_index=True)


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

def get_latest_portfolio_performance() -> dict[str, dict]:
    """
    使用 MongoDB aggregation 取得每個 master_portfolio 最新一筆績效資料。

    :return: dict，key 為 master_portfolio，value 為對應最新的一筆 document。
    """
    return {
        doc["master_portfolio"]: doc
        for doc in master_portfolio_performance.aggregate([
            {"$sort": {"current_time": -1}},
            {"$group": {"_id": "$master_portfolio", "doc": {"$first": "$$ROOT"}}},
            {"$replaceRoot": {"newRoot": "$doc"}}
        ])
    }

def vectorized_process(
    latest_account_summary: pd.DataFrame,
    latest_perf_dict: dict,
    current_time: datetime
) -> pd.DataFrame:
    """
    透過 vectorized 操作，計算各 master_portfolio 的績效指標（NAV、CRR、MDD...）

    :param latest_account_summary: 由 account_summary 聚合出的最新資料（含 total_usd_value、transfer_adjustment 等欄位）
    :param latest_perf_dict:       每個 master_portfolio 對應的最新績效紀錄（由 get_latest_portfolio_performance 回傳）
    :param current_time:           當下統一處理時間戳記（UTC）

    :return: DataFrame，欄位包含：
        - master_portfolio
        - total_usd_value
        - history_high
        - nav
        - current_return
        - crr
        - cd
        - mdd
        - current_time
        - tw_time
    """
    
    # 將 dict 轉成 DataFrame
    latest_perf_df = pd.DataFrame(latest_perf_dict.values())

    if latest_perf_df.empty:
        master_portfolio = latest_account_summary["master_portfolio"].values[0]
        total_usd_value = latest_account_summary["total_usd_value"].values[0]
        transfer_adjustment = latest_account_summary["transfer_adjustment"].values[0]
        net_value = total_usd_value + transfer_adjustment

        # 建立單筆 DataFrame（可與後續邏輯保持一致）
        latest_perf_df = pd.DataFrame([{
            "master_portfolio" : master_portfolio,
            "history_high": 0,
            "nav": 100,
            "total_usd_value": net_value,
            "crr": 0,
            "mdd": 0
        }])

    # 合併資料
    df = pd.merge(latest_account_summary, latest_perf_df, on="master_portfolio", how="left", suffixes=("", "_prev"))

    # 處理 fallback 值（若沒有歷史紀錄）
    df["history_high"].fillna(0, inplace=True)
    df["nav"].fillna(100, inplace=True)
    df["total_usd_value_prev"].fillna(df["total_usd_value"], inplace=True)
    df["crr"].fillna(0, inplace=True)
    df["mdd"].fillna(0, inplace=True)

    # 計算
    df["net_value"] = df["total_usd_value"] + df["transfer_adjustment"]
    df["current_return"] = (df["net_value"] - df["total_usd_value_prev"]) / df["total_usd_value_prev"]
    df["crr_new"] = (1 + df["crr"]) * (1 + df["current_return"]) - 1
    df["nav_new"] = df["nav"] * (1 + df["current_return"])
    df["history_high_new"] = df[["nav_new", "history_high"]].max(axis=1)
    df["cd"] = df["nav_new"] / df["history_high_new"] - 1
    df["mdd_new"] = df[["cd", "mdd"]].min(axis=1)

    # 加入時間欄位
    df["current_time"] = current_time
    df["tw_time"] = (current_time + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S")

    # 選擇要儲存的欄位
    return df[
        [
            "master_portfolio",
            "total_usd_value",
            "history_high_new",
            "nav_new",
            "current_return",
            "crr_new",
            "cd",
            "mdd_new",
            "current_time",
            "tw_time",
        ]
    ].rename(
        columns={
            "history_high_new": "history_high",
            "nav_new": "nav",
            "crr_new": "crr",
            "mdd_new": "mdd",
        }
    )

def process_mongo_data(**kwargs) -> pd.DataFrame:
    """
    執行整體資料流程：
    - 等待 account_summary_1_minute 完成寫入
    - 取得最新的 portfolio summary（active account summary）
    - 取得 master_portfolio 對應的歷史績效資料（僅取最新一筆）
    - 透過 vectorized 計算更新 NAV / CRR / MDD 等指標
    - 將結果寫回 MongoDB 的 master_portfolio_performance collection

    :param kwargs: 預留給 Airflow XCom/context 傳入參數（目前未使用）
    :return: 處理後的 DataFrame（每筆 master_portfolio 的最新績效資料）
    """
    time.sleep(30)  # Wait for account_summary_1_minute to be done
    latest_perf_dict = get_latest_portfolio_performance()  # dict
    latest_account_summary = get_active_account_summary()  # DataFrame

    result_df = vectorized_process(latest_account_summary, latest_perf_dict, current_time)
    C_MART.merge_data(
        result_df, "master_portfolio_performance", ["master_portfolio", "current_time"]
    )

with DAG(
    dag_id="MART_master_portfolio_performance_1_minute",
    default_args=default_args,
    description="cauculate the NAV(Net Asset Value),Current Return,CRR(Cumulative Return),CD(Current DrowDown),MDD(Maximum DrowDown) per minute",
    schedule_interval=None,
    catchup=False,
    tags=["C_MART", "mongo"],
) as dag:
    process_task = PythonOperator(
        task_id="process_mongo_data",
        python_callable=process_mongo_data,
        provide_context=True,
    )

    process_task