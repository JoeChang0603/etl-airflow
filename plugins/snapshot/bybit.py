from exchange.bybit import BybitExchange
from model.position import PositionInfo
from model.account_summary import AccountSummary, AssetBalance
from snapshot.snapshot_base import SnapshotBase
from utils.model_parser import model_parser
from datetime import datetime
import pytz

tz = pytz.timezone("Asia/Taipei")


class BybitSnapshot(SnapshotBase):
    def __init__(self, portfolio):
        super().__init__(portfolio)
        self.portfolio = portfolio
        self.exchange = BybitExchange(portfolio)

    def snapshot(self):
        self.snapshot_strategy_log()
        self.snapshot_account_summary()
        # self.snapshot_position_info()

    def snapshot_account_summary(self):
        account_data = self.exchange.get_balance()["list"][0]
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
            portfolio=self.portfolio["portfolio"],
            exchange=self.portfolio["exchange"],
            total_usd_value=float(account_data["totalEquity"]),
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

    # not implemented yet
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
                    size=info["pos"],
                    position_currency=info["posCcy"],
                    quote_currency=info["ccy"],
                    leverage=info["lever"],
                    notional=info["notionalUsd"],
                    unrealized_pnl=info["upl"],
                    unrealized_pnl_ratio=info["uplRatio"],
                    liquidation_price=info["liqPx"],
                    liability=info["liab"],
                    liability_currency=info["liabCcy"],
                    interest=info["interest"],
                    funding_fee=info["fundingFee"],
                    current_time=datetime.now().replace(second=0, microsecond=0),
                    tw_time=datetime.now(tz).replace(second=0, microsecond=0),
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
