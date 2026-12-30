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
from lakehouse.utils.postgres import ExtractWindow, source_read_transaction
from tasks.dbt import REFERENCE_GOLD, gold_dependencies

SOURCE_CONN_ID = "oltp_postgres"
OLTP_LOADED = Asset("lakehouse_oltp_loaded")


def source_connection():
    """Open the configured read connection and close it on exit."""
    return closing(PostgresHook(postgres_conn_id=SOURCE_CONN_ID).get_conn())


def create_schema():
    """Prepare the source tables in Iceberg before the full extract."""
    with source_connection() as connection:
        create_oltp_schema(iceberg_catalog(), connection)


def staging_full(table, dag_run):
    """Stage rows created before the fixed cutoff for this DAG run."""
    with source_connection() as connection:
        extract_table(
            iceberg_catalog(),
            connection,
            TABLES_BY_NAME[table],
            datetime.now(UTC),
            window=ExtractWindow(created_before=dag_run.run_after.isoformat()),
        )


def _replay_window(replay, window_start, window_end):
    """Validate replay bounds and keep only the part before the regular extract."""
    if replay is None:
        return None
    if not isinstance(replay, list) or len(replay) != 2 or not all(isinstance(value, str) for value in replay):
        raise ValueError("replay must be [start, end] as ISO-8601 timestamps with timezones")

    replay_start = datetime.fromisoformat(replay[0])
    replay_end = datetime.fromisoformat(replay[1])
    missing_timezone = replay_start.utcoffset() is None or replay_end.utcoffset() is None
    if missing_timezone or not replay_start < replay_end <= window_end:
        raise ValueError("replay needs timezone-aware bounds with start < end <= data interval end")

    if replay_start >= window_start:
        return None
    earlier_end = min(replay_end, window_start)
    return replay_start.isoformat(), earlier_end.isoformat()


def staging_incremental(table, data_interval_start=None, data_interval_end=None, dag_run=None):
    """Read the current and previous intervals plus any earlier replay window."""
    if data_interval_start is None or data_interval_end is None:
        raise ValueError("An incremental run needs a data interval: let the schedule run it, or use `airflow backfill create`")
    if data_interval_start >= data_interval_end:
        raise ValueError("The incremental interval start must precede its end")

    start = data_interval_start - (data_interval_end - data_interval_start)
    requested_replay = (dag_run.conf or {}).get("replay") if dag_run else None
    replay = _replay_window(requested_replay, start, data_interval_end)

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
            window=ExtractWindow(start=start.isoformat(), end=data_interval_end.isoformat()),
            replay=replay,
        )


def schema(table):
    """Apply approved schema changes for one source table."""
    with source_connection() as connection:
        sync_schema(iceberg_catalog(), connection, TABLES_BY_NAME[table])


def detect(table, dag_run):
    """Mark deleted Bronze keys and stage restored or reloaded rows."""
    with source_connection() as connection:
        detect_deletes(iceberg_catalog(), connection, TABLES_BY_NAME[table], dag_run.run_after)


def bronze_sync(table):
    """Apply staged changes using the pending reload flag."""
    load_bronze(iceberg_catalog(), TABLES_BY_NAME[table])


def bronze_full(table):
    """Reload all rows while retaining soft-deleted keys."""
    table = TABLES_BY_NAME[table]
    merge_bronze(iceberg_catalog(), table, full=True)


def bronze_incremental(table):
    """Merge changed rows into Bronze by primary key."""
    merge_bronze(iceberg_catalog(), TABLES_BY_NAME[table], full=False)


def bronze_overwrite(table):
    """Replace a reference table with the current source snapshot."""
    overwrite_bronze(iceberg_catalog(), TABLES_BY_NAME[table])


def purge(table):
    """Remove soft-deleted rows from the selected Bronze table."""
    purge_bronze(iceberg_catalog(), TABLES_BY_NAME[table])


def reconcile(table, dag_run):
    """Compare staging with source totals at the full-load cutoff."""
    table = TABLES_BY_NAME[table]
    with source_connection() as connection, source_read_transaction(connection):
        source = source_reconciliation(connection, table, dag_run.run_after.isoformat())
    reconcile_table(iceberg_catalog(), table, source)


def maintain(action, full_load=None):
    """Run a Trino maintenance action on the reference tables, the transactional ones, or all when None."""
    sources = []
    for table in SOURCE_TABLES:
        if full_load is None or table.full_load == full_load:
            sources.append(table.name)

    reference_gold = REFERENCE_GOLD
    if action == "expire":
        # BI can still point to these dimensions until a transactional Gold run validates and republishes them.
        reference_gold = reference_gold - {"dim_product", "dim_store", "dim_variant"}

    # Every load replaces staging whole, so it never needs its small files rewritten.
    layers = ("bronze", "silver") if action == "optimize" else ("staging", "bronze", "silver")
    tables = []
    for layer in layers:
        for name in sources:
            tables.append((layer, name))

    for node in gold_dependencies():
        is_reference = node in reference_gold
        if full_load is None or is_reference == full_load:
            tables.append(("gold", node))

    result = maintain_tables(tables, action)
    print(json.dumps(result), flush=True)
