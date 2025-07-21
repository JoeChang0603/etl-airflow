from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.state import State
from airflow.models import TaskInstance, DagRun
from airflow.utils.session import provide_session
from datetime import datetime, timezone

# 設定參數
DAG_IDS_TO_CLEAN = ["DATA_account_summary_1_minute", "MART_master_portfolio_performance_1_minute"]
THRESHOLD_MINUTES = 5  # 超過幾分鐘視為卡住
DEFAULT_ARGS = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 0,
}

dag = DAG(
    dag_id="OP_system_clear_stuck_tasks",
    schedule_interval="0 */8 * * *",  # 每 8 小時執行
    default_args=DEFAULT_ARGS,
    catchup=False,
    max_active_runs=1,
    description="Auto-clear stuck running tasks (non-kill)",
    tags=["OP", "mongo"],
)

@provide_session
def clear_stuck_tasks(session=None):
    now = datetime.now(timezone.utc)
    stuck_tasks = []

    for dag_id in DAG_IDS_TO_CLEAN:
        dag_runs = (
            session.query(DagRun)
            .filter(
                DagRun.dag_id == dag_id,
                DagRun.state == State.RUNNING,
            )
            .all()
        )

        for dr in dag_runs:
            tis = (
                session.query(TaskInstance)
                .filter(
                    TaskInstance.dag_id == dag_id,
                    TaskInstance.run_id == dr.run_id,
                    TaskInstance.state == State.RUNNING,
                    TaskInstance.start_date != None,
                )
                .all()
            )

            for ti in tis:
                elapsed = (now - ti.start_date).total_seconds() / 60
                if elapsed >= THRESHOLD_MINUTES:
                    print(f"Clearing {dag_id}.{ti.task_id} from {ti.start_date}, ran {elapsed:.1f} min")
                    ti.set_state(None, session)
                    stuck_tasks.append(ti)

    session.commit()
    print(f"✅ Cleared {len(stuck_tasks)} stuck tasks")

PythonOperator(
    task_id="OP_clear_stuck_tasks",
    python_callable=clear_stuck_tasks,
    dag=dag,
)