import ccxt
from decimal import Decimal
from exchange.exchange_base import ExchangeBase
from datetime import datetime, timedelta


class OkxExchange(ExchangeBase):
    def __init__(self, portfolio):
        super().__init__()
        self.exchange = ccxt.okx(
            {
                "apiKey": portfolio["api_key"],
                "secret": portfolio["api_secret"],
                "password": portfolio["password"],
                "options": {
                    "defaultType": "swap",
                },
            }
        )

    def get_balance(self):
        res = self.exchange.fetch_balance()
        return res["info"]["data"][0]

    def get_usd_value_balance(self, balance):
        usd_value = 0
        for currency, value in balance.items():
            if currency == "USDT" or currency == "USDC":
                usd_value += value["total"]
            else:
                ticker = self.exchange.fetch_ticker(f"{currency}/USDT")
                usd_value += value["total"] * Decimal(ticker["last"])
        return usd_value

    def get_positions(self):
        data = self.exchange.fetch_positions()
        return data

    def get_transfer_adjustment(self, interval):
        """
        Get the adjustment amount from the transfer history
        If the amount is positive, it means the user has transferred money into the trading account
        If the amount is negative, it means the user has transferred money out of the trading account
        """
        transactions = self.exchange.fetch_transfers()
        adjustment = 0
        time_before = int(
            (datetime.now() - timedelta(minutes=interval)).timestamp() * 1000
        )
        for transaction in transactions:
            if transaction["timestamp"] > time_before:
                if transaction["toAccount"] == "trading":
                    adjustment -= transaction["amount"]
                else:
                    adjustment += transaction["amount"]
        return adjustment

    def get_current_price(self, spot_symbols=None, swap_symbols=None):
        if spot_symbols:
            tickers = self.exchange.fetch_tickers(spot_symbols)
            spot_tmp = {}
            for k, v in tickers.items():
                spot_tmp[v["info"]["instId"]] = v["last"]

        if swap_symbols:
            tickers = self.exchange.fetch_tickers(swap_symbols)
            swap_tmp = {}
            for k, v in tickers.items():
                swap_tmp[v["info"]["instId"]] = v["last"]
        curr_prices = {**spot_tmp, **swap_tmp}
        return curr_prices
