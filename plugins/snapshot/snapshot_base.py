from config.env_config import Env
from base.mongo import MongoConnector
from datetime import datetime
import pytz

tz = pytz.timezone("Asia/Taipei")


class SnapshotBase:
    SNAPSHOT_INTERVAL = int(Env.SNAPSHOT_INTERVAL)

    def __init__(self, portfolio):
        self.mongo = MongoConnector("C_DATA").get_conn()

    def snapshot(self):
        raise NotImplementedError

    def snapshot_strategy_log(self):
        data = {
            "portfolio": self.portfolio["portfolio"],
            "exchange": self.portfolio["exchange"],
            "strategy": self.portfolio["strategy"],
            "leverage": self.portfolio["leverage"],
            "master_portfolio": self.portfolio["master_portfolio"],
            "current_time": datetime.now().replace(second=0, microsecond=0),
            "tw_time": datetime.now(tz)
            .replace(second=0, microsecond=0)
            .strftime("%Y-%m-%d %H:%M:%S"),
        }
        self.insert_data(data, "strategy_log", [("current_time", 1), ("portfolio", 1)])
        return data

    def get_account_summary(self):
        raise NotImplementedError

    def get_position_info(self):
        raise NotImplementedError

    def insert_data(self, data, collection, index):
        """
        Insert data to MongoDB
        index: list of tuples, e.g. [('datetime', 1), ('exchange', 1)]
        """
        if isinstance(data, list):
            self.mongo[collection].insert_many(data)
        elif isinstance(data, dict):
            self.mongo[collection].insert_one(data)
        self.mongo[collection].create_index(index)
