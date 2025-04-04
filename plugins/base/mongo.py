from pymongo import MongoClient
from config.env_config import Env


class MongoConnector(object):
    def __init__(self, db_name: str):
        self.client = MongoClient(Env.MONGO_URI)
        self.db = self.client[db_name]

    def get_conn(self):
        return self.db
    
    def get_collection(self, collection):
        return self.db[collection]

    def insert_data(self, data, collection, index):
        """
        Insert data to MongoDB
        index: list of tuples, e.g. [('datetime', 1), ('exchange', 1)]
        """
        if isinstance(data, list):
            self.db[collection].insert_many(data)
        elif isinstance(data, dict):
            self.db[collection].insert_one(data)
        self.db[collection].create_index(index)
        print(data)