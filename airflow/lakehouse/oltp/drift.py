from dataclasses import dataclass, fields

import pyarrow as pa

from lakehouse.oltp.source import arrow_source_schema
from lakehouse.utils.postgres import identifier

# The type changes Iceberg can apply in place: int to long, float to double, and a wider decimal of the same scale.
PROMOTIONS = {(pa.int32(), pa.int64()), (pa.float32(), pa.float64())}
ACTIONS = {
    "dropped": "remove it from sources.py and the Silver model, then clear the task",
    "incompatible": "update the Silver model, drop the Bronze table and run lakehouse_oltp_init",
    "unlisted": "add it to `columns` (and the Silver model) or `excluded` in sources.py, then clear the task",
}


@dataclass(frozen=True)
class Drift:
    """How the source's columns differ from sources.py and Bronze, by kind of change."""

    unlisted: tuple[str, ...] = ()
    approved: tuple[str, ...] = ()
    widened: tuple[str, ...] = ()
    narrowed: tuple[str, ...] = ()
    dropped: tuple[str, ...] = ()
    incompatible: tuple[str, ...] = ()

    @property
    def breaking(self):
        """List columns that cannot be migrated automatically."""
        return self.dropped + self.incompatible

    @property
    def evolve(self):
        """List columns that require a schema update."""
        return self.approved + self.widened


class SchemaChanged(RuntimeError):
    """The source's columns changed in a way the pipeline must not apply on its own."""


def refuse(table, drift, kinds):
    """Raise SchemaChanged naming each column of the given kinds and what to do about it."""
    problems = []
    for kind in kinds:
        columns = getattr(drift, kind)
        if columns:
            problems.append(f"{kind} {list(columns)}: {ACTIONS[kind]}")
    if problems:
        raise SchemaChanged(f"Source table {table.name} changed: " + "; ".join(problems))


def source_columns(connection, table):
    """Return every source column with its Arrow type, or None for columns sources.py does not load."""
    with connection.cursor() as cursor:
        cursor.execute(f'SELECT * FROM "public".{identifier(table.name)} LIMIT 0')
        description = cursor.description
    columns = {}
    for column in description:
        column_type = None
        if column.name in table.columns:
            column_type = arrow_source_schema([column])[0].type
        columns[column.name] = column_type
    return columns


def normalized(kind):
    """Use comparable Arrow types for equivalent string, binary and timestamp fields."""
    if pa.types.is_large_string(kind):
        return pa.string()
    if pa.types.is_large_binary(kind):
        return pa.binary()
    if pa.types.is_timestamp(kind) and kind.tz is not None:
        return pa.timestamp(kind.unit, tz="UTC")
    return kind


def promotes(old, new):
    """Return whether Iceberg can widen the existing type in place."""
    if pa.types.is_decimal(old) and pa.types.is_decimal(new):
        return new.scale == old.scale and new.precision > old.precision
    return (old, new) in PROMOTIONS


def classify(table, source, bronze):
    """Compare the source columns with sources.py and the Bronze schema; lineage columns are ignored."""
    current = {}
    for field in bronze:
        if not field.name.startswith("_"):
            current[field.name] = normalized(field.type)

    found = {field.name: [] for field in fields(Drift)}
    for name in source:
        if name not in table.columns and name not in table.excluded:
            found["unlisted"].append(name)
    for name in table.columns:
        if name not in source:
            found["dropped"].append(name)
            continue
        if name not in current:
            found["approved"].append(name)
            continue

        old_type = current[name]
        new_type = normalized(source[name])
        if new_type == old_type:
            continue
        if promotes(old_type, new_type):
            found["widened"].append(name)
        elif promotes(new_type, old_type):
            found["narrowed"].append(name)
        else:
            found["incompatible"].append(name)
    return Drift(**{kind: tuple(sorted(names)) for kind, names in found.items()})
