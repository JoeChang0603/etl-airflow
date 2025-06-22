from airflow.decorators import dag, task
from airflow.exceptions import AirflowTaskTimeout
from datetime import datetime, timedelta
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert
from plugins.model.account_summary import AccountSummary, AssetBalance
from plugins.utils.model_parser import model_parser
from krex.bybit.client import Client as Bybit_Client
from krex.okx.client import Client as Okx_Client

import logging
import pytz

logger = logging.getLogger(__name__)
tz = pytz.timezone("Asia/Taipei")
mongo = MongoConnector("C_DATA")

@task(pool='critical_pool')
def get_current_time():
    now_utc = datetime.utcnow().replace(second=0, microsecond=0)
    now_tw = datetime.now(tz).replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    return {"utc": now_utc.isoformat(), "tw": now_tw}  #Isoformat for XCom Transfer

@task(pool='critical_pool')
def get_active_portfolios() -> list[dict]:
    portfolios = list(mongo.get_collection("portfolio").find({"status": "active"}))
    for p in portfolios:
        p.pop("_id", None)  # Remove ObjectId for XCom Transfer
    return portfolios

@task(
    execution_timeout=timedelta(seconds=30), 
    pool='critical_pool',
    task_concurrency=5 
)
def snapshot_one_sync(portfolio: dict, current_time: dict):

    current_time_obj = datetime.fromisoformat(current_time["utc"])
    tw_time_str = current_time["tw"]
    SNAPSHOT_INTERVAL = 1
    collection = mongo.get_collection("account_summary_1_minute")

    try:
        if portfolio["exchange"] == "bybit":
            client = Bybit_Client(
                api_key=portfolio["api_key"],
                api_secret=portfolio["api_secret"],
                preload_product_table=False,
            )
            wallet_data = client.get_wallet_balance()
            account_data = wallet_data["result"]["list"][0]

            balances = {
                a["coin"]: model_parser(AssetBalance(
                    total=a["walletBalance"],
                    available=float(a["equity"]),
                    notional=float(a["usdValue"]),
                    liability=float(a["cumRealisedPnl"]),
                    interest=float(a["accruedInterest"]) if a["accruedInterest"] != "" else 0,
                )) for a in account_data["coin"]
            }

            adjustment = 0
            try:   # Bybit API need more authentication to get the internal transfer records
                txs = client.get_internal_transfer_records()["result"]["list"]
                ts_threshold = int((datetime.utcnow() - timedelta(minutes=SNAPSHOT_INTERVAL)).timestamp() * 1000)
            
                for tx in txs:
                    if int(tx["timestamp"]) > ts_threshold:
                        if tx["toAccountType"].lower() == "unified":
                            adjustment -= float(tx["amount"])
                        else:
                            adjustment += float(tx["amount"])
            
            except Exception:
                logger.exception("❌ Failed to fetch or parse internal transfer records")
                adjustment = 0  # fallback to 0

            summary = AccountSummary(
                portfolio=portfolio["portfolio"],
                exchange="bybit",
                total_usd_value=float(account_data["totalEquity"]),
                balances=balances,
                transfer_adjustment=adjustment,
                current_time=current_time_obj,
                tw_time=tw_time_str,
            )

        elif portfolio["exchange"] == "okx":
            client = Okx_Client(
                api_key=portfolio["api_key"],
                api_secret=portfolio["api_secret"],
                passphrase=portfolio["password"],
                preload_product_table=False,
            )
            balance = client.get_account_balance()["data"][0]

            balances = {
                i["ccy"]: {
                    "total": float(i["eq"]) if i["eq"] else 0,
                    "available": float(i["availEq"]) if i["availEq"] else 0,
                    "notional": float(i["eqUsd"]) if i["eqUsd"] else 0,
                    "liability": float(i["liab"]) if i["liab"] else 0,
                    "interest": float(i["interest"]) if i["interest"] else 0,
                }
                for i in balance["details"]
            }

            adjustment = 0
            txs = client.get_account_bills(type="1", limit="100").get("data", [])
            ts_threshold = int((datetime.utcnow() - timedelta(minutes=SNAPSHOT_INTERVAL)).timestamp() * 1000)
            for tx in txs:
                if int(tx["ts"]) > ts_threshold:
                    if tx["to"] == "18":
                        adjustment -= abs(float(tx["balChg"]))
                    elif tx["to"] == "6":
                        adjustment += abs(float(tx["balChg"]))

            summary = AccountSummary(
                portfolio=portfolio["portfolio"],
                exchange="okx",
                total_usd_value=float(balance["totalEq"]),
                balances=balances,
                transfer_adjustment=adjustment,
                current_time=current_time_obj,
                tw_time=tw_time_str,
            )

        else:
            logger.warning(f"❌ Unknown exchange: {portfolio['exchange']}")
            return

        mongo.merge_data(
            model_parser(summary),
            "account_summary_1_minute",
            ["current_time", "portfolio"],
        )
        logger.info(f"✅ Snapshot success: {portfolio['portfolio']}")
        return {"data": model_parser(summary), "status": "success"}

    except AirflowTaskTimeout:
        logger.warning(f"⏰ Timeout: snapshot task for portfolio={portfolio['portfolio']}")
        _fallback_insert(collection, portfolio, current_time_obj, tw_time_str)
        return {"portfolio": portfolio["portfolio"], "status": "timeout_fallback"}
    except Exception:
        logger.exception(f"❌ Snapshot failed for {portfolio['portfolio']} – fallback to last-minute")
        _fallback_insert(collection, portfolio, current_time_obj, tw_time_str)
        return {"portfolio": portfolio["portfolio"], "status": "timeout_fallback"}

def _fallback_insert(collection, portfolio, current_time_obj, tw_time_str):
    try:
        fallback_doc = collection.find_one({
            "portfolio": portfolio["portfolio"],
            "current_time": current_time_obj - timedelta(minutes=1)
        })
        if fallback_doc:
            fallback_doc.pop("_id", None)
            fallback_doc["current_time"] = current_time_obj
            fallback_doc["tw_time"] = tw_time_str
            mongo.merge_data(
                fallback_doc,
                "account_summary_1_minute",
                ["current_time", "portfolio"]
            )
            logger.info(f"🔁 Fallback inserted for portfolio={portfolio['portfolio']}")
            return {"data": fallback_doc, "status": "fallback_success"}
        else:
            logger.warning(f"⚠️ No fallback data found for portfolio={portfolio['portfolio']}")
            return {"portfolio": portfolio["portfolio"], "status": "fallback_not_found"}
    except Exception as fe:
        logger.exception(f"❌ Fallback insert failed for portfolio={portfolio['portfolio']}: {fe}")
        return {"portfolio": portfolio["portfolio"], "status": "fallback_failed"}

@task(
    pool='critical_pool',
    task_concurrency=5 
)
def set_transfer_adjustment_task(portfolio: dict, current_time: dict):
    from datetime import datetime

    ct = datetime.fromisoformat(current_time["utc"])
    prev_ct = ct - timedelta(minutes=1)
    latest_two_times = [ct, prev_ct]

    collection = mongo.get_collection("account_summary_1_minute")
    cursor = collection.find({
        "portfolio": portfolio["portfolio"],
        "current_time": {"$in": latest_two_times}
    })
    docs = list(cursor)

    if len(docs) == 1 and docs[0]["total_usd_value"] != 0:
        doc = docs[0]
        if doc["current_time"] == min(latest_two_times):
            data = {
                "portfolio": doc["portfolio"],
                "exchange": doc["exchange"],
                "total_usd_value": 0,
                "balances": doc["balances"],
                "transfer_adjustment": float(doc["total_usd_value"]),
                "current_time": max(latest_two_times),
                "tw_time": (max(latest_two_times) + timedelta(hours=8)).strftime("%Y-%m-%d %H:%M:%S"),
            }
            collection.insert_one(data)
            logger.info(f"✅ Inserted active transfer_adjustment for {data['portfolio']}")
            data.pop("_id", None)
            return {"data": data, "status": "success"}

        elif doc["current_time"] == max(latest_two_times):
            transfer_adjustment = -doc["total_usd_value"]
            collection.update_one(
                {"_id": doc["_id"]},
                {"$set": {"transfer_adjustment": transfer_adjustment}},
            )
            logger.info(f"✅ Updated inactive transfer_adjustment for {doc['portfolio']}")
            data = dict(doc)
            data["transfer_adjustment"] = transfer_adjustment
            data.pop("_id", None)
            return {"data": data, "status": "success"}
@task(pool='critical_pool')
def build_snapshot_params(portfolios, current_time):
    return [
        {
            "portfolio": p,
            "current_time": current_time
        }
        for p in portfolios
    ]

@dag(
    dag_id="DATA_account_summary_1_minute",
    schedule_interval="* * * * *",
    catchup=False,
    is_paused_upon_creation=True,
    start_date=datetime(2025, 1, 1),
    default_args={
        "owner": "airflow",
        "retry_delay": timedelta(seconds=10),
        "on_failure_callback": AirflowAlert("slack").on_failure_callback,
    },
    description="Snapshot account summary from exchanges"
)
def dag_main():
    current_time = get_current_time()
    portfolios = get_active_portfolios()

    # Snapshot current portfolio account summary into Mongo from exchanges
    snapshot_tasks = snapshot_one_sync.expand_kwargs(
        build_snapshot_params(portfolios, current_time)
    )
    
    # Set transfer adjustment task after snapshot
    transfer_tasks = set_transfer_adjustment_task.expand_kwargs(
        build_snapshot_params(portfolios, current_time)
    )

    # Set dependencies
    snapshot_tasks >> transfer_tasks


dag = dag_main()