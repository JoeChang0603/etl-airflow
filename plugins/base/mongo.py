from pymongo import MongoClient
from config.env_config import Env


class MongoConnector(object):
    def __init__(self, db_name: str):
        self.client = MongoClient(Env.MONGO_URI)
        self.db = self.client[db_name]

    def get_conn(self):
        return self.db