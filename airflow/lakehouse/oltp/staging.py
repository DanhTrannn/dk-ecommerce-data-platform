from itertools import chain

import pyarrow as pa
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import schema_to_pyarrow

from lakehouse.oltp.drift import SchemaChanged, classify, refuse, source_columns
from lakehouse.oltp.source import source_chunks
from lakehouse.utils.iceberg import load_table
from lakehouse.utils.postgres import ExtractWindow, source_read_transaction

# Rows buffered before an Iceberg write.
BATCH_ROWS = 200_000
INGESTED_AT = pa.field("_ingested_at", pa.timestamp("us", tz="UTC"))


def align_arrow(data, schema):
    """Match target order and types, using typed nulls for absent or empty columns."""
    if not isinstance(schema, pa.Schema):
        schema = schema_to_pyarrow(schema)
    arrays = []
    for field in schema:
        if field.name not in data.column_names or data[field.name].null_count == len(data):
            column = pa.nulls(len(data), type=field.type)
        else:
            column = data[field.name].cast(field.type)
        arrays.append(column)
    return pa.Table.from_arrays(arrays, schema=schema)


def write_staging(catalog, table, chunks, ingested_at):
    """Replace staging in one transaction and return the number of source rows written."""
    target = load_table(catalog, ("staging", table.name))
    columns = set(target.schema().column_names)
    buffer = []
    buffered = 0
    written = 0
    with target.transaction() as transaction:
        transaction.delete(AlwaysTrue())
        for chunk in chunks:
            timestamps = pa.array([ingested_at] * chunk.num_rows, type=INGESTED_AT.type)
            chunk = chunk.append_column(INGESTED_AT, timestamps)
            unknown = sorted(set(chunk.column_names) - columns)
            if unknown:
                raise ValueError(f"staging.{table.name} lacks source columns {unknown}; run the lakehouse_oltp_init DAG")
            buffer.append(chunk)
            buffered += chunk.num_rows
            if buffered >= BATCH_ROWS:
                transaction.append(align_arrow(pa.concat_tables(buffer), target.schema()))
                written += buffered
                buffer.clear()
                buffered = 0
        if buffered:
            transaction.append(align_arrow(pa.concat_tables(buffer), target.schema()))
            written += buffered
    return written


def staging_rows(catalog, table, columns=("*",)):
    """Stream the requested staging columns as Arrow batches."""
    target = load_table(catalog, ("staging", table.name))
    return target.scan(selected_fields=tuple(columns)).to_arrow_batch_reader()


def extract_table(catalog, connection, table, ingested_at, *, window: ExtractWindow, replay=None):
    """Extract into staging. An incremental extract reads only the configured columns Bronze already has, since
    the sync DAG adds new ones, and refuses a breaking change before touching staging."""
    with source_read_transaction(connection):
        columns, widened = None, ()
        if window.start is not None:
            bronze = load_table(catalog, ("bronze", table.name)).schema().as_arrow()
            drift = classify(table, source_columns(connection, table), bronze)
            refuse(table, drift, ("dropped", "incompatible"))
            columns = []
            for name in table.columns:
                if name in bronze.names:
                    columns.append(name)
            widened = drift.widened
        chunks = source_chunks(connection, table, window, columns=columns)
        if replay is not None:
            earlier_window = ExtractWindow(start=replay[0], end=replay[1])
            earlier_chunks = source_chunks(connection, table, earlier_window, columns=columns)
            chunks = chain(earlier_chunks, chunks)
        try:
            written = write_staging(catalog, table, chunks, ingested_at)
        except pa.ArrowInvalid as error:
            if not widened:
                raise
            raise SchemaChanged(
                f"Source table {table.name} widened {list(widened)} and a value does not fit Bronze yet: "
                "trigger lakehouse_oltp_sync, then clear this task"
            ) from error
    print(f"STAGING table={table.name} rows={written}", flush=True)
    return written
