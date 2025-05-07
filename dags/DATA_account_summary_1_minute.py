import traceback
import pytz
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from plugins.base.mongo import MongoConnector
from plugins.exchange.bybit import BybitExchange
from plugins.exchange.okx import OkxExchange
from plugins.model.account_summary import AccountSummary, AssetBalance
from plugins.utils.model_parser import model_parser
from plugins.alert.airflow_alert import AirflowAlert

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 3, 4),
    "depends_on_past": False,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}

mongo = MongoConnector("C_DATA")
tz = pytz.timezone("Asia/Taipei")
current_time = datetime.utcnow().replace(second=0, microsecond=0)
tw_time = (
    datetime.now(tz).replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
)
SNAPSHOT_INTERVAL = 1


def set_transfer_adjustment(portfolio, account_summary_collection):
    latest_two_times = [current_time,current_time - timedelta(minutes=1)]
    query = {"portfolio": portfolio, "current_time": {"$in": latest_two_times}}
    docs = pd.DataFrame(list(account_summary_collection.find(query)))

    if len(docs) == 1 and docs["total_usd_value"][0] != 0:
        if docs["current_time"][0] == min(latest_two_times):
            data = {
                "portfolio": docs["portfolio"][0],
                "exchange": docs["exchange"][0],
                "total_usd_value": 0,
                "balances": docs["balances"][0],
                "transfer_adjustment": float(docs["total_usd_value"][0]),
                "current_time": max(latest_two_times),
                "tw_time": (max(latest_two_times) + timedelta(hours=8)).strftime(
                    "%Y-%m-%d %H:%M:%S"
                ),
            }
            account_summary_collection.insert_one(data)
            print("Porfolio active transfer_adjustment has been changed!!!")
            print(data)
        elif docs["current_time"][0] == max(latest_two_times):
            docs["transfer_adjustment"] = -docs["total_usd_value"][0]
            for idx, row in docs.iterrows():
                filter_query = {"_id": row["_id"]}
                update_value = {
                    "$set": {"transfer_adjustment": row["transfer_adjustment"]}
                }
                account_summary_collection.update_one(filter_query, update_value)
            print("Porfolio inactive transfer_adjustment had been changed!!!")
            print(docs)


def bybit_snapshot_account_summary(portfolio):
    exchange = BybitExchange(portfolio)
    account_data = exchange.get_balance()["list"][0]
    balances = {}

    for asset in account_data["coin"]:
        tmp = model_parser(
            AssetBalance(
                total=asset["walletBalance"],
                available=float(asset["equity"]),
                notional=float(asset["usdValue"]),
                liability=float(asset["cumRealisedPnl"]),
                interest=float(asset["accruedInterest"])
                if asset["accruedInterest"] != ""
                else 0.0,
            )
        )
        balances[asset["coin"]] = tmp

    account_summary = AccountSummary(
        portfolio=portfolio["portfolio"],
        exchange=portfolio["exchange"],
        total_usd_value=float(account_data["totalEquity"]),
        balances=balances,
        transfer_adjustment=exchange.get_transfer_adjustment(SNAPSHOT_INTERVAL),
        current_time=current_time,
        tw_time=tw_time,
    )

    mongo.insert_data(
        model_parser(account_summary),
        "account_summary_1_minute",
        [("current_time", 1), ("portfolio", 1)],
    )
    print(account_summary)


def okx_snapshot_account_summary(portfolio):
    exchange = OkxExchange(portfolio)
    balance = exchange.get_balance()

    balances = {}
    for currency in balance["details"]:
        balances[currency["ccy"]] = {
            "total": float(currency["eq"]) if currency["eq"] != "" else 0,
            "available": float(currency["availEq"]) if currency["availEq"] != "" else 0,
            "notional": float(currency["eqUsd"]) if currency["eqUsd"] != "" else 0,
            "liability": float(currency["liab"]) if currency["liab"] != "" else 0,
            "interest": float(currency["interest"])
            if currency["interest"] != ""
            else 0,
        }

    account_summary = AccountSummary(
        portfolio=portfolio["portfolio"],
        exchange=portfolio["exchange"],
        total_usd_value=float(balance["totalEq"]),
        balances=balances,
        transfer_adjustment=float(exchange.get_transfer_adjustment(SNAPSHOT_INTERVAL)),
        current_time=current_time,
        tw_time=tw_time,
    )

    mongo.insert_data(
        model_parser(account_summary),
        "account_summary_1_minute",
        [("current_time", 1), ("portfolio", 1)],
    )


def portfolio_snapshot(**kwargs):
    active_portfolios = mongo.get_collection("portfolio").find({"status": "active"})

    for portfolio in active_portfolios:
        try:
            if portfolio["exchange"] == "okx":
                okx_snapshot_account_summary(portfolio)
            elif portfolio["exchange"] == "bybit":
                bybit_snapshot_account_summary(portfolio)

        except Exception:
            traceback.print_exc()
            print(f"Error processing portfolio: {portfolio['portfolio']}")
            continue
    
    #Update transfer_adjustment
    account_summary_collection = mongo.get_collection("account_summary_1_minute")
    query = {
        "current_time": {
            "$gte": current_time - timedelta(minutes=1),
            "$lte": current_time
        }
    }
    docs = list(account_summary_collection.find(query))
    portfolios = set(doc["portfolio"] for doc in docs if "portfolio" in doc)
    for portfolio in portfolios:
        set_transfer_adjustment(portfolio, account_summary_collection)


with DAG(
    dag_id="DATA_account_summary_1_minute",
    default_args=default_args,
    description="Snapshot all active account summary",
    schedule_interval="* * * * *",
    catchup=False,
) as dag:
    process_task = PythonOperator(
        task_id="account_summary",
        python_callable=portfolio_snapshot,
        execution_timeout=timedelta(minutes=1),
        provide_context=True,
    )

    process_task
