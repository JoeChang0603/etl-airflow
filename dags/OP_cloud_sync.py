from datetime import datetime as dt
from airflow.decorators import dag, task
from pymongo import ReplaceOne
from plugins.base.mongo import MongoConnector
from plugins.alert.airflow_alert import AirflowAlert

@dag(
    dag_id="OP_cloud_sync",
    start_date=dt(2025, 6, 1),
    schedule_interval="*/5 * * * *",   # 每 5 分钟跑一次
    catchup=False,
    tags=["mongo", "backup"],
    on_failure_callback= AirflowAlert("slack").on_failure_callback,
)

def dynamic_backup():

    @task
    def build_pairs(db_list: list[str]) -> list[dict[str, str]]:
        pairs: list[dict[str, str]] = []
        for db in db_list:
            src = MongoConnector(db_name=db, is_cloud=False)
            for coll in src.get_conn().list_collection_names():
                pairs.append({"db": db, "coll": coll})
        return pairs

    @task
    def backup_one_collection(pair: dict[str, str]) -> str:
        db = pair["db"]
        coll    = pair["coll"]

        src = MongoConnector(db_name=db, is_cloud=False)
        dst = MongoConnector(db_name=db, is_cloud=True)
        src_coll = src.get_conn()[coll]
        dst_coll = dst.get_conn()[coll]

        has_time = src_coll.count_documents({"current_time": {"$exists": True}}) > 0

        if not has_time:

            BATCH_SIZE = 1000
            buffer = []
            total = 0
            for doc in src_coll.find({}).batch_size(BATCH_SIZE):
                buffer.append(doc)
                if len(buffer) >= BATCH_SIZE:
                    dst_coll.insert_many(buffer, ordered=False)
                    total += len(buffer)
                    buffer.clear()
            if buffer:
                dst_coll.insert_many(buffer, ordered=False)
                total += len(buffer)

            return f"{db}.{coll} overwrite complete, {total} docs copied"

        var_key = f"mongo_backup_{db}_{coll}_last_ts"
        from airflow.models import Variable
        last_ts = Variable.get(var_key, default_var="2025-01-01T00:00:00")
        last_dt = dt.fromisoformat(last_ts)

        ops, max_ts = [], last_dt
        cursor = src_coll.find(
            {"current_time": {"$gt": last_dt}},
            batch_size=2000,
        ).sort("current_time", 1)

        for doc in cursor:
            ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
            if doc["current_time"] > max_ts:
                max_ts = doc["current_time"]
            if len(ops) >= 2000:
                dst_coll.bulk_write(ops, ordered=False)
                ops.clear()

        if ops:
            dst_coll.bulk_write(ops, ordered=False)

        Variable.set(var_key, max_ts.isoformat())
        return f"{db}.{coll} synced up to {max_ts.isoformat()}"


    db_list = ["C_DATA", "C_MART", "S_DATA"]
    pairs = build_pairs(db_list)

    _ = backup_one_collection.expand(
        pair=pairs
    )

dag = dynamic_backup()