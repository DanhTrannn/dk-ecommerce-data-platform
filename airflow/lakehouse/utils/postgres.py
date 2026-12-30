import re
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone

from psycopg import IsolationLevel


@dataclass(frozen=True, kw_only=True)
class ExtractWindow:
    """A creation cutoff for full loads or a half-open cursor interval for incremental loads."""

    start: str | None = None
    end: str | None = None
    created_before: str | None = None

    def __post_init__(self):
        """Require exactly one complete time filter."""
        if (self.start is None) != (self.end is None):
            raise ValueError("Both interval bounds are required")
        if self.start is None and self.created_before is None:
            raise ValueError("An extract window needs a cursor interval or a creation cutoff")
        if self.start is not None and self.created_before is not None:
            raise ValueError("Use either a cursor interval or a created_before cutoff")


def identifier(value: str) -> str:
    """Validate a source identifier before quoting it in generated SQL."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError("Invalid PostgreSQL source identifier")
    return f'"{value}"'


def _utc(value, label):
    """Require an explicit time zone and convert the source boundary to UTC."""
    moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if moment.tzinfo is None:
        raise ValueError(f"{label} must include a timezone")
    return moment.astimezone(timezone.utc)


def source_keys_query(table):
    """Select primary keys for delete and restore detection."""
    return f'SELECT {identifier(table.pk)} FROM "public".{identifier(table.name)}'


def source_query(table, window: ExtractWindow | None = None, *, keys=False, columns=None):
    """Select configured columns, optionally filtered by a time window or a set of primary keys."""
    selected = ", ".join(identifier(column) for column in (columns or table.columns))
    query = f'SELECT {selected} FROM "public".{identifier(table.name)}'
    if keys:
        if window is not None:
            raise ValueError("Use keys alone, without a cursor interval or a cutoff")
        return f"{query} WHERE {identifier(table.pk)} = ANY(%(keys)s)"
    if window is None:
        return query
    if window.created_before is not None:
        cutoff = _utc(window.created_before, "created_before")
        return f"{query} WHERE \"created_at\" < TIMESTAMPTZ '{cutoff.isoformat()}'"

    lower = _utc(window.start, "Batch interval")
    upper = _utc(window.end, "Batch interval")
    if lower >= upper:
        raise ValueError("interval_start must precede interval_end")
    column = identifier(table.cursor_field)
    return (
        f"{query} WHERE {column} >= TIMESTAMPTZ '{lower.isoformat()}' AND {column} < TIMESTAMPTZ '{upper.isoformat()}'"
    )


@contextmanager
def source_read_transaction(connection):
    """Read from one repeatable snapshot and roll back on exit."""
    connection.isolation_level = IsolationLevel.REPEATABLE_READ
    try:
        yield
    finally:
        connection.rollback()
