"""Load layer: idempotent upsert into ``BANXICO_VALUES``.

Idempotency strategy — ``INSERT … ON CONFLICT DO UPDATE``:

    The curated table has PK ``(SECURITY_NAME, VALUE_DATE)``. We use
    DuckDB's ON CONFLICT clause so:

        + Re-running with a *subset* of dates does not delete other
          dates that happen to live in the window — important when
          today's incremental run should not wipe yesterday's data.
        + ``INGESTED_AT`` is *preserved* on conflict (first-seen
          timestamp), while ``UPDATED_AT``, ``RUN_ID``,
          ``PIPELINE_NAME``, ``VALUE``, ``SOURCE_ENDPOINT`` and
          ``SOURCE_FILE`` are refreshed — that's the audit trail of
          who-touched-this-row-last.

    DuckDB does the heavy lifting; Python only ships the DataFrame.
"""

from __future__ import annotations

import logging

import pandas as pd

from vmetrix.database import LocalDb, get_database

from .columns import VALUES_COLUMNS, VALUES_PK, select_clause, update_set_clause

logger = logging.getLogger(__name__)

_TABLE = "BANXICO_VALUES"

# SQL is composed from :mod:`columns` so that adding a column there
# automatically updates the INSERT, the SELECT (with casts) and the
# DO UPDATE SET clause. INGESTED_AT is intentionally absent from the
# SET clause — first-seen semantics.
_INSERT_SQL = f"""
INSERT INTO {_TABLE} ({", ".join(VALUES_COLUMNS)})
SELECT {select_clause()}
FROM _df
ON CONFLICT ({", ".join(VALUES_PK)}) DO UPDATE SET
    {update_set_clause()}
"""


def upsert(df: pd.DataFrame, db: LocalDb | None = None) -> int:
    """Upsert *df* into ``BANXICO_VALUES``. Returns rows affected."""
    if df.empty:
        logger.info("load: empty DataFrame, nothing to upsert")
        return 0

    db = db or get_database()
    # We bypass LocalDb.write_df because we want INSERT … ON CONFLICT,
    # not a plain INSERT. We still go through a single connection to
    # keep the close-on-exit guarantee from the wrapper class.
    import duckdb

    with duckdb.connect(db._path) as conn:  # noqa: SLF001 — intentional
        conn.register("_df", df)
        try:
            conn.execute(_INSERT_SQL)
        finally:
            conn.unregister("_df")

    logger.info(
        "load: upserted %d rows into %s (securities=%s)",
        len(df), _TABLE, sorted(df["SECURITY_NAME"].unique().tolist()),
    )
    return len(df)
