from pymongo import MongoClient
from config.env_config import Env
import pandas as pd


class MongoConnector:
    def __init__(
            self, 
            db_name: str= None,
            is_cloud: bool = False
        ):
        MONGO_URI = Env.CLOUD_MONGO_URI if is_cloud else Env.LOCAL_MONGO_URI
        self.client = MongoClient(MONGO_URI)
        if db_name:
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
        print(f"Insert completed !!! \n{data}")

    def merge_data(self, data, collection, index=None):
        """
        Merge data to MongoDB
        data: list、dict、pd.DataFrame
        collection: MongoDB collection
        index: column index for upser
        """

        def build_filter(item):
            if index and isinstance(index, list):
                return {key: item[key] for key in index}
            else:
                return {"_id": item["_id"]}

        if isinstance(data, list):
            for item in data:
                filter_query = build_filter(item)
                self.db[collection].update_one(
                    filter_query, {"$set": item}, upsert=True
                )
        elif isinstance(data, dict):
            filter_query = build_filter(data)
            self.db[collection].update_many(filter_query, {"$set": data}, upsert=True)
        elif isinstance(data, pd.DataFrame):
            for item in data.to_dict("records"):
                filter_query = build_filter(item)
                self.db[collection].update_one(
                    filter_query, {"$set": item}, upsert=True
                )
        print(f"Merge completed !!! \n{data}")
