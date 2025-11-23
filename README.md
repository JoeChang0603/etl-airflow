# 🗄️ Data Warehouse

Airflow-powered pipelines that snapshot exchange data (balances, funding, interest) and aggregate portfolio performance into MongoDB for monitoring, alerting, and downstream analytics.

## 🧭 Architecture
```mermaid
flowchart LR
    Exchanges((Exchanges\nBybit/OKX/Binance/Bitmex/BingX/Zoomex)) -->|REST/WebSocket| Snapshots[DATA_* DAGs\nAccount/position/rate snapshots]
    Snapshots --> C_DATA[(Mongo C_DATA\nraw snapshots)]
    C_DATA --> MART[MART_* DAGs\nportfolio + master KPIs]
    MART --> C_MART[(Mongo C_MART\naggregated facts)]
    C_MART --> Dashboards[BI tools\nalerts & viz]
    C_DATA --> CloudSync[OP_cloud_sync\nlocal → cloud backup]
```

## 📅 DAG catalog (what runs where)
- `DATA_account_summary_1_minute`: Per-portfolio account snapshot (balances, transfer adjustments, Slack low-balance alert) every minute into `C_DATA.account_summary_1_minute`.
- `DATA_exchange_funding_rate`: BTC/ETH funding-rate history every 2h into `C_DATA.exchange_funding_rate`.
- `DATA_exchange_interest_rate`: Hourly borrow/interest rates (USDT/USD/USDC) into `C_DATA.exchange_interest_rate`.
- `MART_master_portfolio_performance` & `_1_minute`: Aggregate portfolio snapshots into master-level NAV/CRR/MDD metrics in `C_MART.master_portfolio_performance`.
- `MART_master_portfolio_summary` / `_performance` / `_portfolio_performance`: Aggregations and rollups that prep data for reporting.
- `OP_cloud_sync`: Copies every Mongo collection from local to cloud (time-aware incremental if `current_time` exists).
- `OP_clear_stuck_tasks`: Utility DAG for Airflow housekeeping.

## 🧰 Prerequisites
- Docker + Docker Compose v2
- Python 3.11+ if running tools locally
- MongoDB (URIs for both local and cloud targets)
- Exchange API credentials and Slack webhook tokens/IDs for alerts

## ⚙️ Configuration
Create a `.env` in the repo root (used by Airflow and Docker Compose):
```bash
# Mongo
LOCAL_MONGO_URI=mongodb://localhost:27017
CLOUD_MONGO_URI=mongodb://user:pass@cloud-mongo:27017

# Slack / alerts
SLACK_POSITION_ALERT_CHANNEL=...
SLACK_BOT_GHOST=...
SLACK_CHANNEL_ALL_KAIROS=...
SLACK_CHANNEL_CRITICAL=...
SLACK_CHANNEL_CTA_SIGNAL=...

# Snapshot cadence
SNAPSHOT_INTERVAL=1

# Airflow bootstrap
AIRFLOW_USER=admin
AIRFLOW_PASSWORD=admin
AIRFLOW_UID=50000
AIRFLOW_GID=0
```

## 🚀 Run locally
```bash
# 1) Bootstrap DB, pools, and user
docker compose up airflow-init

# 2) Start the full stack
docker compose up -d

# (optional) one-liner helper
./deploy.sh
```
- Airflow UI: http://localhost:8080 (credentials from `.env`)
- Logs are written to `./logs`; `deploy.sh` pre-creates and chmods with the Airflow user.

## 📊 Exploring data (quick plot)
```bash
pip install pandas matplotlib pymongo
python - <<'PY'
from pymongo import MongoClient
import pandas as pd, matplotlib.pyplot as plt

client = MongoClient("mongodb://localhost:27017")
coll = client.C_MART.master_portfolio_performance
df = pd.DataFrame(
    list(
        coll.find({"master_portfolio": "pmm"}, {"_id": 0, "current_time": 1, "nav": 1})
            .sort("current_time", 1)
    )
)
ax = df.plot(x="current_time", y="nav", title="Master portfolio NAV", legend=False)
ax.set_ylabel("NAV")
plt.tight_layout()
plt.show()
PY
```
Use `C_DATA.account_summary_1_minute` for per-portfolio balances or `C_DATA.exchange_funding_rate` / `exchange_interest_rate` for market rates.

## 🛠️ Development & ops notes
- Code lives in `dags/` (tasks) and `plugins/` (connectors, alerts, models); Mongo helper in `plugins/base/mongo.py`.
- Cloud replication cadence/collections are controlled inside `OP_cloud_sync`.
- For Airflow hygiene, `op/airflow_cleanup.sh` prunes old logs and DB metadata; adjust paths before running in prod.
- Keep sensitive keys in environment variables or your secret store; avoid hardcoding API tokens in DAGs.

## 🤝 Contributing
See `.github/CONTRIBUTING.md` for workflow and linting expectations.
