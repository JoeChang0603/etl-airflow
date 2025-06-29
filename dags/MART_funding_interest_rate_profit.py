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


def merge_back_mongo(df):
    db = MongoConnector("C_MART").get_conn()
    collection = db["funding_interest_rate_profit"]
    # 依據 master_portfolio 和 current_time 做 upsert 操作，將 DataFrame 中每筆資料寫入 MongoDB
    for idx, row in df.iterrows():
        # 建立過濾條件：以 master_portfolio 與 current_time 為匹配鍵
        filter_query = {
            "exchange": row["exchange"],
            "symbol": row["symbol"],
            "current_time": row["current_time"],
        }
        # 更新內容：將整筆資料寫入，使用 $set
        update_data = {"$set": row.to_dict()}

        # 使用 upsert=True：如果匹配不到則插入
        result = collection.update_one(filter_query, update_data, upsert=True)
        # 你可以印出結果檢查每次操作是否成功
        print(
            f"Row {idx}: matched_count={result.matched_count}, modified_count={result.modified_count}"
        )


def process_mongo_data(**kwargs):
    time.sleep(30)  # Wait for exchange_funding_rate & exchange_interest_rate to be done
    db = MongoConnector("C_DATA").get_conn()

    funding_rate_collection = db["exchange_funding_rate"]
    interest_rate_collection = db["exchange_interest_rate"]

    pipeline = [
        {"$sort": {"current_time": -1}},
        {
            "$group": {
                "_id": {
                    "exchagne": "$exchange",
                    "symbol": "$symbol",
                },  # Grouping by portfolio. Change this field if grouping by another key.
                "latest_doc": {"$first": "$$ROOT"},
            }
        },
        {
            # 將聚合結果的內容還原為文件結構
            "$replaceRoot": {"newRoot": "$latest_doc"}
        },
    ]
    funding_rate_df = pd.DataFrame(list(funding_rate_collection.aggregate(pipeline)))
    interest_rate_df = pd.DataFrame(list(interest_rate_collection.aggregate(pipeline)))

    result = []
    for idx, row in funding_rate_df.iterrows():
        # usdt_8h_interest_rate = interest_rate_df[interest_rate_df["exchange"]==row['exchange']]['usdt_8h_interest_rate'][0]
        usdc_8h_interest_rate = interest_rate_df[
            interest_rate_df["exchange"] == row["exchange"]
        ]["usdc_8h_interest_rate"][0]

        data = {
            "exchange": row["exchange"],
            "symbol": row["symbol"],
            "funding_rate": row["funding_rate"],
            "usdc_interest_rate": float(usdc_8h_interest_rate),
            "expect_profit": float(row["funding_rate"] - usdc_8h_interest_rate),
            "current_time": row["current_time"],
            "tw_time": row["tw_time"],
        }
        result.append(data)
    merge_back_mongo(pd.DataFrame(result))


with DAG(
    dag_id="MART_funding_interest_rate_profit",
    default_args=default_args,
    description="Get the diff of funding rate and interest rate of every trading symbol in different exchange",
    schedule_interval="2,7,12,17,22,27,32,37,42,47,52,57 * * * *",
    catchup=False,
    tags=["C_MART", "mongo"],
) as dag:
    # wait_parent1 = ExternalTaskSensor(
    #     task_id='wait_parent1_task',
    #     external_dag_id='DATA_exchange_funding_rate',
    #     external_task_id='exchange_funding_rate',
    #     timeout=180,
    #     poke_interval=30,
    #     mode='reschedule'
    # )

    # wait_parent2 = ExternalTaskSensor(
    #     task_id='wait_parent2_task',
    #     external_dag_id='DATA_exchange_interest_rate',
    #     external_task_id='funding_interest_rate',
    #     timeout=180,
    #     poke_interval=30,
    #     mode='reschedule'
    # )

    process_task = PythonOperator(
        task_id="process_mongo_data",
        python_callable=process_mongo_data,
        provide_context=True,
    )

    # [wait_parent1,wait_parent2] >> process_task
    process_task
