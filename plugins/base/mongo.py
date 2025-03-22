from pymongo import MongoClient
from plugins.config.env_config import Env


class MongoConnector:
    def __init__(self, db_name: str):
        self.client = MongoClient(Env.MONGO_URI)
        self.db = self.client[db_name]

    def get_conn(self):
        return self.db
