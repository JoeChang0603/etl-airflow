from exchange.okx import OkxExchange
from model.position import PositionInfo
from model.account_summary import AccountSummary
from snapshot.snapshot_base import SnapshotBase
from utils.model_parser import model_parser
from datetime import datetime
import pytz

tz = pytz.timezone("Asia/Taipei")


class OkxSnapshot(SnapshotBase):
    def __init__(self, portfolio):
        super().__init__(portfolio)
        self.portfolio = portfolio
        self.exchange = OkxExchange(portfolio)

    def snapshot(self):
        self.snapshot_strategy_log()
        self.snapshot_account_summary()
        self.snapshot_position_info()

    def snapshot_account_summary(self):
        balance = self.exchange.get_balance()

        balances = {}
        for currency in balance["details"]:
            balances[currency["ccy"]] = {
                "total": float(currency["eq"]) if currency["eq"] != "" else 0,
                "available": float(currency["availEq"])
                if currency["availEq"] != ""
                else 0,
                "notional": float(currency["eqUsd"]) if currency["eqUsd"] != "" else 0,
                "liability": float(currency["liab"]) if currency["liab"] != "" else 0,
                "interest": float(currency["interest"])
                if currency["interest"] != ""
                else 0,
            }

        account_summary = AccountSummary(
            portfolio=self.portfolio["portfolio"],
            exchange=self.portfolio["exchange"],
            total_usd_value=float(balance["totalEq"]),
            balances=balances,
            transfer_adjustment=float(self.exchange.get_transfer_adjustment(5)),
            current_time=self.floor_to_5min(datetime.now()),
            tw_time=self.floor_to_5min(datetime.now(tz)).strftime("%Y-%m-%d %H:%M:%S"),
        )

        self.insert_data(
            model_parser(account_summary),
            "account_summary",
            [("current_time", 1), ("portfolio", 1)],
        )

    def snapshot_position_info(self):
        data = self.exchange.get_positions()
        positions = []
        for position in data:
            info = position["info"]
            positions.append(
                PositionInfo(
                    portfolio=self.portfolio["portfolio"],
                    exchange=self.portfolio["exchange"],
                    position_id=info["posId"],
                    product_id=info["instId"],
                    product_type="SWAP" if info["instId"].endswith("SWAP") else "SPOT",
                    side=info["posSide"],
                    size=float(info["pos"]),
                    position_currency=info["posCcy"],
                    quote_currency=info["ccy"],
                    leverage=float(info["lever"]),
                    notional=float(info["notionalUsd"]),
                    unrealized_pnl=float(info["upl"]),
                    unrealized_pnl_ratio=float(info["uplRatio"]),
                    liquidation_price=float(info["liqPx"]),
                    liability=float(info["liab"]) if info["liab"] != "" else 0,
                    liability_currency=info["liabCcy"],
                    interest=float(info["interest"]),
                    funding_fee=float(info["fundingFee"]),
                    current_time=datetime.now().replace(second=0, microsecond=0),
                    tw_time=datetime.now(tz)
                    .replace(second=0, microsecond=0)
                    .strftime("%Y-%m-%d %H:%M:%S"),
                )
            )
        if positions:
            self.insert_data(
                [model_parser(position) for position in positions],
                "position_info",
                [("current_time", 1), ("portfolio", 1)],
            )

    def floor_to_5min(self, dt):
        if isinstance(dt, str):
            dt = datetime.strptime(dt, "%Y-%m-%d %H:%M:%S")
        floored_minute = (dt.minute // 5) * 5
        return dt.replace(minute=floored_minute, second=0, microsecond=0)
