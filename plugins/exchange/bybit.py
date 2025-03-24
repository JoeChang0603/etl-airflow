import ccxt
from decimal import Decimal
from exchange.exchange_base import ExchangeBase
from datetime import datetime, timedelta


class BybitExchange(ExchangeBase):
    def __init__(self, portfolio):
        super().__init__()
        self.exchange = ccxt.bybit(
            {
                "apiKey": portfolio["api_key"],
                "secret": portfolio["api_secret"],
                'options': {
                    'adjustForTimeDifference': True,
                },
            }
            
        )

    def get_balance(self):
        res = self.exchange.fetch_balance()
        return res['info']['result']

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
        time_before = int((datetime.now() - timedelta(minutes=5)).timestamp() * 1000)
        for transaction in transactions:
            if int(transaction["timestamp"]) > time_before:
                if transaction["toAccount"] == "unified":
                    adjustment -= transaction["amount"]
                else:
                    adjustment += transaction["amount"]
        return adjustment
