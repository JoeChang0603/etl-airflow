from typing import Dict, Optional
from base.mongo import MongoConnector


class MetricsCalculator:
    def __init__(self, portfolio: Dict):
        self.portfolio = portfolio
        self.mongo = MongoConnector("C_STAGE").get_conn()

    # Get last record from MongoDB
    def get_last_record(self) -> Optional[Dict]:
        return self.mongo["account_summary"].find_one(
            filter={"portfolio": self.portfolio["portfolio"]}, sort=[("datetime", -1)]
        )

    def calculate_metrics(
        self, current_usd_value: float, adjustment: float, btc_price: float
    ) -> Dict:
        last_record = self.get_last_record()

        if not last_record:
            return {
                "usd_value": current_usd_value,
                "current_return": 0.0,
                "cum_return": 0.0,
                "current_drawdown": 0.0,
                "mdd": 0.0,
                "peak_usd_value": current_usd_value,
                "adjustment": 0.0,
                "btc_price": btc_price,
            }

        # Cumulative return
        last_usd_value = last_record.get("usd_value", 0)
        last_cum_return = last_record.get("cum_return", 0)
        current_return = (
            current_usd_value + adjustment - last_usd_value
        ) / last_usd_value
        cum_return = (1 + last_cum_return) * (1 + current_return) - 1

        # Maximum drawdown
        last_peak = last_record.get("peak_usd_value", 0)
        last_mdd = last_record.get("mdd", 0)
        peak = max(last_peak, current_usd_value)
        current_drawdown = (peak - current_usd_value) / peak if peak > 0 else 0
        mdd = max(last_mdd, current_drawdown)

        return {
            "usd_value": current_usd_value,
            "current_return": current_return,
            "cum_return": cum_return,
            "current_drawdown": current_drawdown,
            "mdd": mdd,
            "peak_usd_value": peak,
            "adjustment": adjustment,
            "btc_price": btc_price,
        }
