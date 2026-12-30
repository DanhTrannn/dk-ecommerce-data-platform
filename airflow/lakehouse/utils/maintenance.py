import os

import trino

CATALOG = "lakehouse_etl"
MAINTAINER = "lakehouse_maintainer"
# Trino's default minimum retention; younger snapshots and files stay, since a reader or a write may still use them.
RETENTION = "7d"
STATEMENTS = {
    "optimize": "ALTER TABLE {table} EXECUTE optimize",
    "expire": f"ALTER TABLE {{table}} EXECUTE expire_snapshots(retention_threshold => '{RETENTION}')",
    "orphan": f"ALTER TABLE {{table}} EXECUTE remove_orphan_files(retention_threshold => '{RETENTION}')",
}


def statement(action, table):
    """Build the Trino maintenance command for one Iceberg table."""
    schema, name = table
    return STATEMENTS[action].format(table=f"{CATALOG}.{schema}.{name}")


def current_snapshot(cursor, table):
    """Read the main snapshot ID for diagnostics before compaction."""
    schema, name = table
    cursor.execute(f'SELECT snapshot_id FROM {CATALOG}.{schema}."{name}$refs" WHERE name = \'main\'')
    row = cursor.fetchone()
    return row[0] if row else None


def maintain_tables(tables, action):
    """Run one Trino maintenance statement per (schema, table), as the account allowed only table procedures."""
    connection = trino.dbapi.connect(
        host=os.environ["DBT_TRINO_HOST"],
        port=int(os.environ.get("DBT_TRINO_PORT", "8443")),
        user=MAINTAINER,
        auth=trino.auth.BasicAuthentication(MAINTAINER, os.environ["TRINO_MAINTAINER_PASSWORD"]),
        http_scheme="https",
        verify=os.environ["TRINO_CA_FILE"],
        catalog=CATALOG,
    )
    result = {}
    try:
        cursor = connection.cursor()
        for table in tables:
            name = ".".join(table)
            print(f"ICEBERG_MAINTENANCE action={action} table={name}", flush=True)
            snapshot = None
            try:
                if action == "optimize":
                    snapshot = current_snapshot(cursor, table)
                cursor.execute(statement(action, table))
                cursor.fetchall()
            except trino.exceptions.TrinoQueryError as error:
                print(
                    f"ICEBERG_MAINTENANCE_FAILED action={action} table={name} "
                    f"snapshot_id={snapshot} query_id={error.query_id}",
                    flush=True,
                )
                raise
            result[name] = "done"
    finally:
        connection.close()
    return result
