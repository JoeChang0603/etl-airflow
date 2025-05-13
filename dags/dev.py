import traceback
import pytz
import pandas as pd
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from plugins.base.mongo import MongoConnector
from krex.bybit.client import Client as Bybit_Client
from krex.okx.client import Client as Okx_Client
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
    client = Bybit_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"])

    def __get_transfer_adjustment(interval):
        """
        Get the adjustment amount from the transfer history
        If the amount is positive, it means the user has transferred money into the trading account
        If the amount is negative, it means the user has transferred money out of the trading account
        """
        transactions = client.get_internal_transfer_records()['result']['list']
        adjustment = 0
        time_before = int((datetime.now() - timedelta(minutes=interval)).timestamp() * 1000)
        for transaction in transactions:
            if int(transaction["timestamp"]) > time_before:
                if transaction["toAccountType"].lower() == "unified":
                    adjustment -= float(transaction["amount"])
                else:
                    adjustment += float(transaction["amount"])
        return adjustment
    
    account_data = client.get_wallet_balance()["result"]["list"][0]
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
        transfer_adjustment=__get_transfer_adjustment(SNAPSHOT_INTERVAL),
        current_time=current_time,
        tw_time=tw_time,
    )

    # mongo.insert_data(
    #     model_parser(account_summary),
    #     "account_summary_1_minute",
    #     [("current_time", 1), ("portfolio", 1)],
    # )
    
    return account_summary


def okx_snapshot_account_summary(portfolio):
    client = Okx_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], passphrase=portfolio["password"])
    
    def __get_transfer_adjustment(interval):
        """
        Get the adjustment amount from the transfer history
        If the amount is positive, it means the user has transferred money into the trading account
        If the amount is negative, it means the user has transferred money out of the trading account
        """
        params = {
            "type" : "1",          # 1 = Transfer
            "limit": str(100),
        }        
        transactions = client.get_account_bills(**params).get("data", [])
        adjustment = 0
        time_before = int(
            (datetime.now() - timedelta(minutes=interval)).timestamp() * 1000
        )

        for transaction in transactions:
            if int(transaction["ts"]) > time_before:
                # transaction["to"] : {"6": "funding", "18": "trading"} 
                if transaction["to"] == "18":   
                    adjustment -= abs(float(transaction["balChg"]))
                elif transaction["to"] == "6":
                    adjustment += abs(float(transaction["balChg"]))
        return adjustment
    
    
    balance = client.get_account_balance()["data"][0]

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
        transfer_adjustment=float(__get_transfer_adjustment(SNAPSHOT_INTERVAL)),
        current_time=current_time,
        tw_time=tw_time,
    )

    # mongo.insert_data(
    #     model_parser(account_summary),
    #     "account_summary_1_minute",
    #     [("current_time", 1), ("portfolio", 1)],
    # )

    return account_summary


def portfolio_snapshot(**kwargs):
    active_portfolios = mongo.get_collection("portfolio").find({"status": "active"})

    for portfolio in active_portfolios:
        try:
            if portfolio["exchange"] == "okx":
                print(okx_snapshot_account_summary(portfolio))
            elif portfolio["exchange"] == "bybit":
                print(bybit_snapshot_account_summary(portfolio))

        except Exception:
            traceback.print_exc()
            print(f"Error processing portfolio: {portfolio['portfolio']}")
            continue
    
    #Update transfer_adjustment
    # account_summary_collection = mongo.get_collection("account_summary_1_minute")
    # query = {
    #     "current_time": {
    #         "$gte": current_time - timedelta(minutes=1),
    #         "$lte": current_time
    #     }
    # }
    # docs = list(account_summary_collection.find(query))
    # portfolios = set(doc["portfolio"] for doc in docs if "portfolio" in doc)
    # for portfolio in portfolios:
    #     set_transfer_adjustment(portfolio, account_summary_collection)


with DAG(
    dag_id="test",
    default_args=default_args,
    description="Snapshot all active account summary",
    schedule_interval="* * * * *",
    catchup=False,
) as dag:
    process_task = PythonOperator(
        task_id="test",
        python_callable=portfolio_snapshot,
        execution_timeout=timedelta(minutes=1),
        provide_context=True,
    )

    process_task