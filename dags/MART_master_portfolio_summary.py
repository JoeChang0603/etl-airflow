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


def balances_calculated(df):
    def explode_balances(row):
        # row['balances'] 是一個 dict，key 為幣種，value 為該幣種的數值字典
        records = []
        for currency, bal in row["balances"].items():
            new_row = row.copy()
            new_row["currency"] = currency
            # 將各欄位轉成數值（注意可能為字串，使用 float() 轉換）
            new_row["balance_total"] = float(bal.get("total", 0))
            new_row["balance_available"] = float(bal.get("available", 0))
            new_row["balance_notional"] = float(bal.get("notional", 0))
            new_row["balance_liability"] = float(bal.get("liability", 0))
            new_row["balance_interest"] = float(bal.get("interest", 0))
            records.append(new_row)
        return records

    # 針對每一筆資料拆解 balances
    exploded_rows = []
    for idx, row in df.iterrows():
        exploded_rows.extend(explode_balances(row))

    df_exploded = pd.DataFrame(exploded_rows)
    grouped = (
        df_exploded.groupby(["master_portfolio", "current_time", "tw_time", "currency"])
        .agg(
            {
                "balance_total": "sum",
                "balance_available": "sum",
                "balance_notional": "sum",
                "balance_liability": "sum",
                "balance_interest": "sum",
            }
        )
        .reset_index()
    )
    # 將同一個 master_portfolio 下的貨幣資料轉換成一個 dictionary
    balances_df = grouped.groupby(
        ["master_portfolio", "current_time", "tw_time"]
    ).apply(
        lambda g: g.set_index("currency")[
            [
                "balance_total",
                "balance_available",
                "balance_notional",
                "balance_liability",
                "balance_interest",
            ]
        ].to_dict(orient="index")
    )
    balances_df.name = "balances"

    return balances_df


def process_mongo_data(**kwargs):
    time.sleep(30)  # Wait for account_summary_1_minute to be done

    query = {"status": "active"}
    portfolio_df = pd.DataFrame(list(portfolio.find(query)))

    # 讀取來源集合的資料
    pipeline = [
        {"$sort": {"current_time": -1}},
        {
            "$group": {
                "_id": {
                    "portfolio": "$portfolio"
                },  # Grouping by portfolio. Change this field if grouping by another key.
                "latest_doc": {"$first": "$$ROOT"},
            }
        },
        {"$replaceRoot": {"newRoot": "$latest_doc"}},
    ]
    account_df = pd.DataFrame(list(account_summary.aggregate(pipeline)))

    df = pd.merge(portfolio_df, account_df, on="portfolio", how="inner").loc[
        :,
        [
            "portfolio",
            "master_portfolio",
            "current_time",
            "tw_time",
            "total_usd_value",
            "transfer_adjustment",
            "balances",
        ],
    ]
    df["total_usd_value"] = pd.to_numeric(df["total_usd_value"], errors="coerce")
    df["transfer_adjustment"] = pd.to_numeric(
        df["transfer_adjustment"], errors="coerce"
    )

    balances = balances_calculated(df)
    normal_calculated = df.groupby(["current_time", "tw_time", "master_portfolio"]).agg(
        {
            "total_usd_value": "sum",
            "transfer_adjustment": "sum",
        }
    )
    result = pd.merge(
        normal_calculated,
        pd.DataFrame(balances),
        on=["master_portfolio", "current_time", "tw_time"],
        how="inner",
    )
    result.reset_index(inplace=True)
    C_MART.merge_data(
        result, "master_portfolio_summary", ["master_portfolio", "current_time"]
    )


with DAG(
    dag_id="MART_master_portfolio_summary",
    default_args=default_args,
    description="Update latest 3 minutes data group sum by master_portfolio",
    schedule_interval="2,7,12,17,22,27,32,37,42,47,52,57 * * * *",
    catchup=False,
) as dag:
    process_task = PythonOperator(
        task_id="process_mongo_data",
        python_callable=process_mongo_data,
        provide_context=True,
        tags=["C_MART", "mongo"],
    )

    process_task
