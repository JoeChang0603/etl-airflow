import traceback
import pytz
import pandas as pd
import asyncio
import logging
import aiohttp
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from plugins.base.mongo import MongoConnector
from krex.async_support.bybit.client import Client as Bybit_Client
from krex.async_support.okx.client import Client as Okx_Client
from krex.async_support.binance.client import Client as Binance_Client
from krex.async_support.bingx.client import Client as Bingx_Client
from krex.async_support.bitmex.client import Client as Bitmex_Client
from krex.async_support.zoomex.client import Client as Zoomex_Client
from plugins.model.account_summary import AccountSummary, AssetBalance
from plugins.utils.model_parser import model_parser
from plugins.alert.airflow_alert import AirflowAlert
from plugins.alert.slack_alert import send_slack_message

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "depends_on_past": False,
    "retry_delay": timedelta(seconds=1),
    "on_failure_callback": AirflowAlert("slack").on_failure_callback,
}

mongo = MongoConnector("C_DATA")
tz = pytz.timezone("Asia/Taipei")
current_time = datetime.utcnow().replace(second=0, microsecond=0)
last_minute = current_time - timedelta(minutes=1)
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
            try:
                account_summary_collection.insert_one(data)
                logger.info(
                        "✅ Active transfer_adjustment applied "
                        "for portfolio=%s: %s",
                        data["portfolio"],
                        data["transfer_adjustment"],
                    )
            except Exception:
                logger.exception(
                    "❌ Failed to insert active transfer_adjustment "
                    "for portfolio=%s",
                    data["portfolio"],
                )
        elif docs["current_time"][0] == max(latest_two_times):
            docs["transfer_adjustment"] = -docs["total_usd_value"][0]
            for idx, row in docs.iterrows():
                filter_query = {"_id": row["_id"]}
                update_value = {
                    "$set": {"transfer_adjustment": row["transfer_adjustment"]}
                }
                try :
                    account_summary_collection.update_one(filter_query, update_value)
                    logger.info(
                                "✅ Inactive transfer_adjustment updated "
                                "for portfolio=%s: %s",
                                row["portfolio"],
                                row["transfer_adjustment"],
                        )
                except Exception:
                        logger.exception(
                            "❌ Failed to update inactive transfer_adjustment "
                            "for portfolio=%s",
                            row["portfolio"],
                        )


async def bybit_snapshot_account_summary(portfolio):
    async with Bybit_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], preload_product_table=False) as client:

        async def __get_transfer_adjustment(interval):
            """
            Get the adjustment amount from the transfer history
            If the amount is positive, it means the user has transferred money into the trading account
            If the amount is negative, it means the user has transferred money out of the trading account
            """
            try:
                transactions = (await client.get_internal_transfer_records())["result"]["list"]
                adjustment = 0
                time_before = int((datetime.now() - timedelta(minutes=interval)).timestamp() * 1000)
                for transaction in transactions:
                    if int(transaction["timestamp"]) > time_before:
                        if transaction["toAccountType"].lower() == "unified":
                            adjustment -= float(transaction["amount"])
                        else:
                            adjustment += float(transaction["amount"])
            except Exception:
                traceback.print_exc()
                return 0
            return adjustment
        
        balance = await client.get_wallet_balance()
        account_data = balance["result"]["list"][0]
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
            transfer_adjustment=await __get_transfer_adjustment(SNAPSHOT_INTERVAL),
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)

        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )

async def binance_snapshot_account_summary(portfolio):
    async with Binance_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], preload_product_table=False) as client:
        async def __get_all_prices():
            url = "https://api.binance.com/api/v3/ticker/price"
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as resp:
                    resp.raise_for_status()
                    data = await resp.json()
                    return {p["symbol"]: float(p["price"]) for p in data}

        async def __calculate_usd_value(balances, price_map):
            total_usd = 0
            results = []

            for b in balances:
                asset = b["asset"]
                amount = float(b["free"]) + float(b["locked"])
                if amount == 0:
                    continue
                if asset in ["USDT", "BUSD", "USDC"]:
                    price = 1.0
                else:
                    # 優先找 USDT 對，找不到就跳過
                    pair = asset + "USDT"
                    price = price_map.get(pair)
                    if price is None:
                        continue
                usd_value = amount * price
                total_usd += usd_value
                results.append({
                    "asset": asset,
                    "amount": round(amount, 6),
                    "price": round(price, 4),
                    "usd_value": round(usd_value, 2)
                })

            return total_usd, results
    
        balance = (await client.get_account_balance(market_type="spot")).get("balances", [])
        price_map = await __get_all_prices()
        total_usd, results = await __calculate_usd_value(balance, price_map)

        balances = {
            item["asset"]: {
                "total": item["amount"],
                "available": item["amount"],  # 沒有額外 info，預設全部可用
                "notional": item["usd_value"],
                "liability": 0.0,
                "interest": 0.0
            }
            for item in results
        }
        
        account_summary = AccountSummary(
            portfolio=portfolio["portfolio"],
            exchange=portfolio["exchange"],
            total_usd_value= total_usd,
            balances=balances,
            transfer_adjustment=0, # 先設為 0 帶krex補上fucction後更新
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)

        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )

async def okx_snapshot_account_summary(portfolio):
    async with Okx_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], passphrase=portfolio["password"], preload_product_table=False) as client:
        
        async def __get_transfer_adjustment(interval):
            """
            Get the adjustment amount from the transfer history
            If the amount is positive, it means the user has transferred money into the trading account
            If the amount is negative, it means the user has transferred money out of the trading account
            """
            params = {
                "type" : "1",          # 1 = Transfer
                "limit": str(100),
            }        
            transactions = (await client.get_account_bills(**params)).get("data", [])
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
        
        
        balance = (await client.get_account_balance())["data"][0]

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
            transfer_adjustment=float(await __get_transfer_adjustment(SNAPSHOT_INTERVAL)),
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)

        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )

async def bingx_snapshot_account_summary(portfolio):
    async with Bingx_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], preload_product_table=False) as client:
             
        balance = (await client.get_account_balance())["data"]
        
        balances = {}
        total_usd = 0.0
        for asset in balance:
            tmp = model_parser(
                AssetBalance(
                    total=float(asset["balance"]),
                    available=float(asset.get("availableMargin", asset.get("equity", 0))),
                    notional=float(asset["equity"]),  
                    liability=float(asset.get("realisedProfit", 0)),
                    interest=0.0,  
                )
            )
            balances[asset["asset"]] = tmp
            total_usd += float(asset.get("equity", 0))

        account_summary = AccountSummary(
            portfolio=portfolio["portfolio"],
            exchange=portfolio["exchange"],
            total_usd_value=total_usd,
            balances=balances,
            transfer_adjustment= 0,  # 先設為 0 帶krex補上fucction後更新
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)

        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )

async def bitmex_snapshot_account_summary(portfolio):
    async with Bitmex_Client(api_key=portfolio["api_key"], api_secret=portfolio["api_secret"], preload_product_table=False) as client:
             
        margins = await client.get_margin()
        balances = {}
        total_usd = 0.0
        
        for asset in margins:
            currency = asset["currency"]
            raw_amount = asset["marginBalance"] if asset["marginBalance"] != 0 else 0

            # 精度處理
            if currency.upper() in ["XBT", "BTC", "WBTC"]:
                amount = raw_amount / 1e8
            else:
                amount = raw_amount / 1e6

            tmp = model_parser(
                AssetBalance(
                    total=amount,
                    available=amount,         # 這裡你也可以改成 availableMargin / 精度
                    notional=amount,          # 暫定等於 USD 價值
                    liability=0.0,            # 無負債資料
                    interest=0.0              # 無利息資料
                )
            )
            balances[currency] = tmp

            # 計算 USD 總值
            if currency.upper() in ["USDT", "USD", "USDC"]:
                total_usd += amount
            else:
                info = await client.get_instrument_info()
                for item in info:
                    if item.get("typ") == "IFXXXP" and item.get("symbol").upper() == f"{currency.upper()}_USDT":
                        total_usd += amount * item.get("lastPrice")
                        break

        account_summary = AccountSummary(
            portfolio=portfolio['portfolio'],
            exchange=portfolio["exchange"],
            total_usd_value=total_usd,
            balances=balances,
            transfer_adjustment=0,      # 先設為 0 帶krex補上fucction後更新
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)

        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )

async def zoomex_snapshot_account_summary(portfolio):
    async with Zoomex_Client(
        api_key=portfolio["api_key"],
        api_secret=portfolio["api_secret"]
    ) as client:

        balance = await client.get_wallet_balance()
        account_data  = balance["result"]["list"][0]

        STABLES = {"USD", "USDT", "USDC", "FDUSD", "BUSD", "TUSD", "DAI", "USDe", "USDD"}

        balances = {}
        total_usd = 0.0
        missing_prices = []  # 若有非穩定幣且沒有 usdValue，可在後面用行情補價

        for asset in account_data.get("coin", []):
            coin = asset.get("coin")

            total = float(asset.get("walletBalance"))
            available = float(asset.get("equity"))
            liability = float(asset.get("cumRealisedPnl"))
            interest = float(asset.get("accruedInterest") or 0)

            if asset.get("usdValue") not in (None, "", "null"):
                usd_notional = float(asset.get("usdValue"))
            elif coin in STABLES:
                usd_notional = available
            else:
                usd_notional = 0.0
                missing_prices.append((coin, available))  # 需要行情時在這裡補

            tmp = model_parser(
                AssetBalance(
                    total=total,
                    available=available,
                    notional=usd_notional,
                    liability=liability,
                    interest=interest,
                )
            )
            balances[coin] = tmp
            total_usd += usd_notional

        account_summary = AccountSummary(
            portfolio=portfolio["portfolio"],
            exchange=portfolio["exchange"],
            total_usd_value=float(total_usd),
            balances=balances,
            transfer_adjustment= 0,     
            current_time=current_time,
            tw_time=tw_time,
        )

        threshold = portfolio.get("position_threshold")
        if threshold and account_summary.total_usd_value<=threshold:
            text = (
                "```" 
                f"⚠️ Total_Usd_Value Under {threshold}\n"
                f"💼 Portfolio     : {portfolio['portfolio']}\n"
                f"💰 Current Value : {account_summary.total_usd_value:,.2f}\n"
                f"🕒 Time(UTC)     : {current_time}"
                "```" 
            )
            send_slack_message(text)
            
        mongo.insert_data(
            model_parser(account_summary),
            "account_summary_1_minute",
            [("current_time", 1), ("portfolio", 1)],
        )


async def async_snapshot_one(portfolio):
    logger.info(f"🟢 Start snapshot for portfolio={portfolio['portfolio']} on exchange={portfolio['exchange']}")
    try:
        if portfolio["exchange"] == "okx":
            await okx_snapshot_account_summary(portfolio)
        elif portfolio["exchange"] == "bybit":
            await bybit_snapshot_account_summary(portfolio)
        elif portfolio["exchange"] == "binance":
            await binance_snapshot_account_summary(portfolio)
        elif portfolio["exchange"] == "bingx":
            await bingx_snapshot_account_summary(portfolio)
        elif portfolio["exchange"] == "bitmex":
            await bitmex_snapshot_account_summary(portfolio)
        elif portfolio["exchange"] == "zoomex":
            await zoomex_snapshot_account_summary(portfolio)
        
        logger.info(f"✅ Finished snapshot for portfolio={portfolio['portfolio']}")

    except Exception:
        traceback.print_exc()
        logger.exception(f"❌ Snapshot failed for portfolio={portfolio['portfolio']}, fallback to last-minute merge")

        account_summary_collection = mongo.get_collection("account_summary_1_minute")
        query = {
                "current_time": current_time - timedelta(minutes=1), 
        }
        doc_map = {doc["portfolio"]: doc for doc in list(account_summary_collection.find(query))}
        doc = doc_map.get(portfolio["portfolio"])

        if doc:
            data = {
                "portfolio": doc["portfolio"],
                "exchange": doc["exchange"],
                "total_usd_value": doc["total_usd_value"],
                "balances": doc["balances"],
                "transfer_adjustment": doc.get("transfer_adjustment", 0),
                "current_time": current_time, 
                "tw_time": tw_time,
            }

            try:
                await asyncio.to_thread(
                    mongo.insert_data, data, "account_summary_1_minute", [("current_time", 1), ("portfolio", 1)]
                )
                logger.info(f"🔄 Merge last-minute data for portfolio={portfolio['portfolio']} succeeded")
            except Exception:
                logger.exception(f"⚠️ Merge last-minute data for portfolio={portfolio['portfolio']} failed")
        else:
            logger.warning(f"⚠️ No previous snapshot found for portfolio={portfolio['portfolio']}")

async def async_portfolio_snapshot(**kwargs):
    # Merge snapshot
    active_portfolios = list(mongo.get_collection("portfolio").find({"status": "active"}))
    tasks = [async_snapshot_one(portfolio) for portfolio in active_portfolios]
    await asyncio.gather(*tasks, return_exceptions=True)
    
    #Update transfer_adjustment
    account_summary_collection = mongo.get_collection("account_summary_1_minute")
    #Check if there are any documents in the last minute
    query = {"current_time": last_minute}
    docs = list(account_summary_collection.find(query))
    if not docs:
        logger.info("⚠️ No account summary documents found for the past minute. Skipping transfer adjustment.")
        return 
    
    query = {
        "current_time": {
            "$gte": last_minute,
            "$lte": current_time
        }
    }
    docs = list(account_summary_collection.find(query))
    portfolios = set(doc["portfolio"] for doc in docs if "portfolio" in doc)
    adjustment_tasks = [
        asyncio.to_thread(set_transfer_adjustment, portfolio, account_summary_collection)
        for portfolio in portfolios
    ]
    await asyncio.gather(*adjustment_tasks, return_exceptions=True)

def portfolio_snapshot():
    asyncio.run(async_portfolio_snapshot())
    
with DAG(
    dag_id="DATA_account_summary_1_minute",
    default_args=default_args,
    description="Snapshot all active account summary",
    schedule_interval="* * * * *",
    catchup=False,
    tags=["C_DATA", "mongo"],
) as dag:
    process_task = PythonOperator(
        task_id="account_summary",
        python_callable=portfolio_snapshot,
        execution_timeout=timedelta(minutes=1),
        provide_context=True,
    )

    mart_1_minute = TriggerDagRunOperator(
        task_id="process_mongo_data",
        trigger_dag_id="MART_master_portfolio_performance_1_minute",
        wait_for_completion=False   # A 不等待 B
    )

    process_task >> mart_1_minute