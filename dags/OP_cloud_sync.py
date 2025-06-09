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
        """
        把 db_list 展平成 [ {"db":"C_DATA","coll":"users"}, ... ] 这样的 pairs
        """
        src = MongoConnector(is_cloud=False)
        pairs: list[dict[str, str]] = []
        for db in db_list:
            for coll in src[db].list_collection_names():
                pairs.append({"db": db, "coll": coll})
        return pairs

    @task
    def backup_one_collection(pair: dict[str, str]) -> str:
        """
        完成单库单集合的增量 upsert 备份。
        """
        src = MongoConnector(is_cloud=False)
        dst = MongoConnector(is_cloud=True)

        db = pair["db"]
        coll    = pair["coll"]
        src_db = src[db]
        dst_db = dst[db]
        src_coll = src_db[coll]
        dst_coll = dst_db[coll]

        var_key = f"mongo_backup_{db}_{coll}_last_ts"
        from airflow.models import Variable
        last_ts = Variable.get(var_key, default_var="1970-01-01T00:00:00")
        last_dt = dt.fromisoformat(last_ts)

        ops, max_ts = [], last_dt
        cursor = src_coll.find(
            {"updated_at": {"$gt": last_dt}},
            batch_size=1000,
        ).sort("updated_at", 1)

        for doc in cursor:
            ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
            if doc["updated_at"] > max_ts:
                max_ts = doc["updated_at"]
            if len(ops) >= 2000:
                dst_coll.bulk_write(ops, ordered=False)
                ops.clear()

        if ops:
            dst_coll.bulk_write(ops, ordered=False)

        Variable.set(var_key, max_ts.isoformat())
        return f"{db}.{coll} synced up to {max_ts.isoformat()}"


    db_list = ["C_DATA", "C_MART"]
    pair = build_pairs(db_list)

    _ = backup_one_collection.expand(
        pair=pair
    )

dag = dynamic_backup()