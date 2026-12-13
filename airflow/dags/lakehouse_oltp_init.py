"""Load the whole OLTP source: create the tables, then staging, reconcile, Bronze, Silver and Gold.

Trigger it by hand to set the lakehouse up, after a source column is added, or to reload everything, past data
included. Keep lakehouse_oltp_incremental_daily and lakehouse_oltp_full_daily paused while it runs; they write the same
tables.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, TaskGroup

from lakehouse.oltp.sources import SOURCE_TABLES
from tasks import oltp
from tasks.coordination import PipelineBashOperator, PipelinePythonOperator, reserve_pipeline
from tasks.dbt import DBT_POOL, dbt_command, dbt_env, gold_task_group

# Each task holds a table's batches in memory, so the pool (4 slots) bounds memory use.
POOL = "lakehouse_oltp"

with DAG(
    dag_id="lakehouse_oltp_init",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 21, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "lakehouse", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "oltp", "full"],
) as dag:
    create_schema = PipelinePythonOperator(task_id="create_schema", python_callable=oltp.create_schema)

    with TaskGroup("staging") as staging:
        for table in SOURCE_TABLES:
            PipelinePythonOperator(
                task_id=table.name, python_callable=oltp.staging_full, op_kwargs={"table": table.name}, pool=POOL
            )

    # Runs before Bronze so that an incomplete extract never replaces Bronze, Silver or Gold.
    with TaskGroup("reconcile") as reconcile:
        for table in SOURCE_TABLES:
            PipelinePythonOperator(
                task_id=table.name, python_callable=oltp.reconcile, op_kwargs={"table": table.name}, pool=POOL
            )

    with TaskGroup("bronze") as bronze:
        for table in SOURCE_TABLES:
            PipelinePythonOperator(
                task_id=table.name, python_callable=oltp.bronze_full, op_kwargs={"table": table.name}, pool=POOL
            )

    with TaskGroup("silver") as silver:
        for table in SOURCE_TABLES:
            PipelineBashOperator(
                task_id=table.name,
                bash_command=dbt_command("build", table.name) + " --full-refresh",
                env=dbt_env(table.name),
                append_env=True,
                pool=DBT_POOL,
            )

    gold = gold_task_group(full_refresh=True)

    with TaskGroup("maintenance") as maintenance:
        optimize = PipelinePythonOperator(
            task_id="optimize", python_callable=oltp.maintain, op_kwargs={"action": "optimize"}
        )
        expire = PipelinePythonOperator(task_id="expire", python_callable=oltp.maintain, op_kwargs={"action": "expire"})
        orphan = PipelinePythonOperator(task_id="orphan", python_callable=oltp.maintain, op_kwargs={"action": "orphan"})
        optimize >> expire >> orphan

    reserve_pipeline() >> create_schema >> staging >> reconcile >> bronze >> silver >> gold >> maintenance
