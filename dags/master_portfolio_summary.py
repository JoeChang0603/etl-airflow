from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from pymongo import MongoClient
import pandas as pd
import time

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 3, 4),
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=10)
}

total_usd_pipeline = [
  # 1. 利用 $lookup 連結 account_summary (根據 portfolio)
  {
    "$lookup": {
      "from": "account_summary",
      "localField": "portfolio",
      "foreignField": "portfolio",
      "as": "joined_portfolio"
    }
  },
  # 2. 展開 joined_portfolio 陣列
  { "$unwind": "$joined_portfolio" },
  # 3. 使用 $setWindowFields 計算最新的 joined_portfolio.current_time
  {
    "$setWindowFields": {
        "partitionBy": "$portfolio", 
        "sortBy": { "joined_portfolio.current_time": -1 },
        "output": {
        "max_current_time": {
            "$max": "$joined_portfolio.current_time",
            "window": { "documents": [ "unbounded", "unbounded" ] }
        }
        }
    }
    },
  # 4. 過濾狀態以及抓取最新一筆 current_time 前 3 分鐘內的資料
  {
    "$match": {
      "status": "active",
      "$expr": {
        "$gte": [
          "$joined_portfolio.current_time",
          {
            "$dateSubtract": {
              "startDate": "$max_current_time",
              "unit": "minute",
              "amount": 2
            }
          }
        ]
      }
    }
  },
  # 5. 將 joined_portfolio.balances 轉成陣列，並同時轉換其他欄位型別，同時新增一個 current_minute 欄位（格式化到分鐘）
  {
    "$project": {
      "master_portfolio": 1,
      "total_usd_value": {
        "$convert": {
          "input": "$joined_portfolio.total_usd_value",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      },
      "transfer_adjustment": "$joined_portfolio.transfer_adjustment",
      "current_time": "$joined_portfolio.current_time"
    }
  },
  {
    "$group": {
        "_id": {"account_id": "$joined_portfolio._id",
                "master_portfolio" :"$master_portfolio",
                "current_time": "$current_time"},
        "total_usd_value": { "$sum": "$total_usd_value" },
        "transfer_adjustment": { "$sum": "$transfer_adjustment" }
    }
  },
  # 10. 將 balanceArray 轉換回物件，並輸出結果，同時用 $dateToString 格式化 current_time 與 taiwan_timestamp
  {
    "$project": {
      "_id": 0,
      "master_portfolio": "$_id.master_portfolio",
      "total_usd_value": { "$round": [ "$total_usd_value", 2 ] },
      "transfer_adjustment": "$transfer_adjustment",
      "current_time": {
        "$dateToString": {
          "format": "%Y-%m-%d %H:%M:%S",
          "date": "$_id.current_time"
        }
      },
      "taiwan_timestamp": {
        "$dateToString": {
          "format": "%Y-%m-%d %H:%M:%S",
          "date": "$_id.current_time",
          "timezone": "Asia/Taipei"
        }
      }
    }
  }
]

balance_pipeline = [
  # 1. 利用 $lookup 連結 account_summary (根據 portfolio)
  {
    "$lookup": {
      "from": "account_summary",
      "localField": "portfolio",
      "foreignField": "portfolio",
      "as": "joined_portfolio"
    }
  },
  # 2. 展開 joined_portfolio 陣列
  { "$unwind": "$joined_portfolio" },
  # 3. 使用 $setWindowFields 計算最新的 joined_portfolio.current_time
  {
    "$setWindowFields": {
        "partitionBy": "$portfolio", 
        "sortBy": { "joined_portfolio.current_time": -1 },
        "output": {
        "max_current_time": {
            "$max": "$joined_portfolio.current_time",
            "window": { "documents": [ "unbounded", "unbounded" ] }
        }
        }
    }
    },
  # 4. 過濾狀態以及抓取最新一筆 current_time 前 3 分鐘內的資料
  {
    "$match": {
      "status": "active",
      "$expr": {
        "$gte": [
          "$joined_portfolio.current_time",
          {
            "$dateSubtract": {
              "startDate": "$max_current_time",
              "unit": "minute",
              "amount": 2
            }
          }
        ]
      }
    }
  },
  # 5. 將 joined_portfolio.balances 轉成陣列，並同時轉換其他欄位型別，同時新增一個 current_minute 欄位（格式化到分鐘）
  {
    "$project": {
      "master_portfolio": 1,
      "balances_array": { "$objectToArray": "$joined_portfolio.balances" },
      "current_time": "$joined_portfolio.current_time"
    }
  },
  # 6. 展開 balances_array，取得每一筆幣種資料
  { "$unwind": "$balances_array" },
  # 7. 轉換 balances_array 裡各子欄位為數字
  {
    "$project": {
      "master_portfolio": 1,
      "current_time": 1,
      "currency": "$balances_array.k",
      "balance_total": {
        "$convert": {
          "input": "$balances_array.v.total",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      },
      "balance_available": {
        "$convert": {
          "input": "$balances_array.v.available",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      },
      "balance_notional": {
        "$convert": {
          "input": "$balances_array.v.notional",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      },
      "balance_liability": {
        "$convert": {
          "input": "$balances_array.v.liability",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      },
      "balance_interest": {
        "$convert": {
          "input": "$balances_array.v.interest",
          "to": "double",
          "onError": 0,
          "onNull": 0
        }
      }
    }
  },
  # 8. 第一階段分組：依據 master_portfolio、currency 與 current_minute 分組，累加每個幣種的數值
  {
    "$group": {
      "_id": {
        "master_portfolio": "$master_portfolio",
        "current_time": "$current_time",
        "currency": "$currency"
      },
      "sum_balance_total": { "$sum": "$balance_total" },
      "sum_balance_available": { "$sum": "$balance_available" },
      "sum_balance_notional": { "$sum": "$balance_notional" },
      "sum_balance_liability": { "$sum": "$balance_liability" },
      "sum_balance_interest": { "$sum": "$balance_interest" }
    }
  },
  # 9. 第二階段分組：依據 master_portfolio 與 minute 分組，把同一分鐘內各幣種的結果合併
  {
    "$group": {
      "_id": {
        "master_portfolio": "$_id.master_portfolio",
        "current_time": "$_id.current_time"
      },
      "balanceArray": {
        "$push": {
          "k": "$_id.currency",
          "v": {
            "total": { "$round": [ "$sum_balance_total", 2 ] },
            "available": { "$round": [ "$sum_balance_available", 2 ] },
            "notional": { "$round": [ "$sum_balance_notional", 2 ] },
            "liability": { "$round": [ "$sum_balance_liability", 2 ] },
            "interest": { "$round": [ "$sum_balance_interest", 2 ] }
          }
        }
      }
    }
  },
  # 10. 將 balanceArray 轉換回物件，並輸出結果，同時用 $dateToString 格式化 current_time 與 taiwan_timestamp
  {
    "$project": {
      "_id": 0,
      "master_portfolio": "$_id.master_portfolio",
      "balance": { "$arrayToObject": "$balanceArray" },
      "current_time": {
        "$dateToString": {
          "format": "%Y-%m-%d %H:%M:%S",
          "date": "$_id.current_time"
        }
      },
      "taiwan_timestamp": {
        "$dateToString": {
          "format": "%Y-%m-%d %H:%M:%S",
          "date": "$_id.current_time",
          "timezone": "Asia/Taipei"
        }
      }
    }
  }
]

pipeline = total_usd_pipeline + [
    { "$unionWith": {
        "coll": "portfolio",  # 假設 balance_pipeline 的來源集合也為 portfolio；若不同請調整
        "pipeline": balance_pipeline
      }
    },
    { "$group": {
         "_id": {
             "master_portfolio": "$master_portfolio",
             "current_time": "$current_time"
         },
         "merged": { "$mergeObjects": "$$ROOT" }
      }
    },
    { "$replaceRoot": { "newRoot": "$merged" } },
    { "$merge": {
        "into": { "db": "C_MART", "coll": "master_portfolio_summary" },
        "on": [ "master_portfolio", "current_time" ],
        "whenMatched": "replace",
        "whenNotMatched": "insert"
      }
    }
]


def process_mongo_data(**kwargs):
    time.sleep(3)
    # 連線到 MongoDB
    client = MongoClient("mongodb+srv://doadmin:S8972YNs513mrb6G@db-mongodb-sgp1-37992-f545262d.mongo.ondigitalocean.com/admin?authSource=admin&replicaSet=db-mongodb-sgp1-37992&tls=true")
    db = client["C_STAGE"]

    # 讀取來源集合的資料
    portfolio_collection = db["portfolio"]
    account_collection = db["account_summary"]
    account_summary = list(account_collection.find({}))
    return list(portfolio_collection.aggregate(pipeline))


with DAG(
    dag_id='master_portfolio_summary',
    default_args=default_args,
    description='從 MongoDB Stage讀取資料、整合各master_portfolio狀態後寫入C_MART，循還更新最近3分鐘資料',
    schedule_interval="* * * * *",
    catchup=False
) as dag:
    
    process_task = PythonOperator(
        task_id='process_mongo_data',
        python_callable=process_mongo_data,
        provide_context=True
    )

    process_task

