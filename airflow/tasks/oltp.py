"""Callables of the OLTP DAGs.

Airflow fills the parameters named after its context keys: dag_run, data_interval_start and data_interval_end.
A full load cuts off at `dag_run.run_after`, which stays the same when a task is cleared and retried.
"""

import json
from contextlib import closing
from datetime import UTC, datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset

from lakehouse.oltp.bronze import merge_bronze, overwrite_bronze, purge_bronze
from lakehouse.oltp.reconcile import reconcile_table, source_reconciliation
from lakehouse.oltp.schema import create_oltp_schema
from lakehouse.oltp.sources import SOURCE_TABLES, TABLES_BY_NAME
from lakehouse.oltp.staging import extract_table
from lakehouse.oltp.sync import detect_deletes, load_bronze, sync_schema
from lakehouse.utils.iceberg import iceberg_catalog
from lakehouse.utils.maintenance import maintain_tables
from lakehouse.utils.postgres import source_read_transaction
from tasks.dbt import REFERENCE_GOLD, gold_dependencies

SOURCE_CONN_ID = "oltp_postgres"
# Emitted at the end of each incremental run to trigger sync.
OLTP_LOADED = Asset("lakehouse_oltp_loaded")


def source_connection():
    return closing(PostgresHook(postgres_conn_id=SOURCE_CONN_ID).get_conn())


def create_schema():
    with source_connection() as connection:
        create_oltp_schema(iceberg_catalog(), connection)


def staging_run(ti):
    return f"{ti.dag_id}/{ti.run_id}" if ti is not None else None


def staging_full(table, dag_run, ti=None):
    with source_connection() as connection:
        extract_table(
            iceberg_catalog(),
            connection,
            TABLES_BY_NAME[table],
            datetime.now(UTC),
            created_before=dag_run.run_after.isoformat(),
            run=staging_run(ti),
        )


def staging_incremental(table, data_interval_start=None, data_interval_end=None, dag_run=None, ti=None):
    if data_interval_start is None or data_interval_end is None:
        raise ValueError("An incremental run needs a data interval: let the schedule run it, or use `airflow backfill create`")
    if data_interval_start >= data_interval_end:
        raise ValueError("The incremental interval start must precede its end")

    start = data_interval_start - (data_interval_end - data_interval_start)
    replay = (dag_run.conf or {}).get("replay") if dag_run else None
    if replay is not None:
        if not isinstance(replay, list) or len(replay) != 2 or not all(isinstance(value, str) for value in replay):
            raise ValueError("replay must be [start, end] as ISO-8601 timestamps with timezones")
        replay_start, replay_end = map(datetime.fromisoformat, replay)
        if any(bound.utcoffset() is None for bound in (replay_start, replay_end)) or not (
            replay_start < replay_end <= data_interval_end
        ):
            raise ValueError("replay needs timezone-aware bounds with start < end <= data interval end")
        # Only read the part outside the daily window, so a key is staged once per source snapshot.
        replay = (replay_start.isoformat(), min(replay_end, start).isoformat()) if replay_start < start else None

    print(
        f"STAGING_WINDOW table={table} start={start.isoformat()} end={data_interval_end.isoformat()} replay={replay}",
        flush=True,
    )
    with source_connection() as connection:
        extract_table(
            iceberg_catalog(),
            connection,
            TABLES_BY_NAME[table],
            datetime.now(UTC),
            start=start.isoformat(),
            end=data_interval_end.isoformat(),
            replay=replay,
            run=staging_run(ti),
        )


def schema(table):
    with source_connection() as connection:
        sync_schema(iceberg_catalog(), connection, TABLES_BY_NAME[table])


def detect(table, dag_run, ti=None):
    with source_connection() as connection:
        detect_deletes(iceberg_catalog(), connection, TABLES_BY_NAME[table], dag_run.run_after, run=staging_run(ti))


def bronze_sync(table, ti=None):
    load_bronze(iceberg_catalog(), TABLES_BY_NAME[table], run=staging_run(ti))


def bronze_full(table, ti=None):
    table = TABLES_BY_NAME[table]
    merge_bronze(iceberg_catalog(), table, full=True, run=staging_run(ti))


def bronze_incremental(table, ti=None):
    merge_bronze(iceberg_catalog(), TABLES_BY_NAME[table], full=False, run=staging_run(ti))


def bronze_overwrite(table, ti=None):
    overwrite_bronze(iceberg_catalog(), TABLES_BY_NAME[table], run=staging_run(ti))


def purge(table):
    purge_bronze(iceberg_catalog(), TABLES_BY_NAME[table])


def reconcile(table, dag_run, ti=None):
    table = TABLES_BY_NAME[table]
    with source_connection() as connection, source_read_transaction(connection):
        source = source_reconciliation(connection, table, dag_run.run_after.isoformat())
    reconcile_table(iceberg_catalog(), table, source, run=staging_run(ti))


def maintain(action, full_load=None):
    """Run a Trino maintenance action on the reference tables, the transactional ones, or all when None."""
    sources = [table.name for table in SOURCE_TABLES if full_load is None or table.full_load == full_load]
    reference_gold = REFERENCE_GOLD
    if action == "expire":
        # BI can still point to these dimensions until a transactional Gold run validates and republishes them.
        reference_gold = reference_gold - {"dim_product", "dim_store", "dim_variant"}
    gold = [node for node in gold_dependencies() if full_load is None or (node in reference_gold) == full_load]
    # Every load replaces staging whole, so it never needs its small files rewritten.
    layers = ("bronze", "silver") if action == "optimize" else ("staging", "bronze", "silver")
    tables = [*((layer, name) for layer in layers for name in sources), *(("gold", node) for node in gold)]
    result = maintain_tables(tables, action)
    print(json.dumps(result), flush=True)
