"""Apply ``vmetrix/database.sql`` to the LocalDb.

Idempotent on a fresh DB. If a *legacy* ``BANXICO_SERIES`` exists
(without the new ``PRIMARY KEY``), :func:`apply_schema` migrates it
preserving data — needed because DuckDB's ``CREATE TABLE IF NOT EXISTS``
won't add a missing PK on an existing table, and the new
``BANXICO_VALUES`` FK requires that PK to exist on the parent table.
"""

from __future__ import annotations

import logging
from pathlib import Path

from vmetrix.database import LocalDb, get_database

from .columns import VALUES_AUDIT_COLUMNS

logger = logging.getLogger(__name__)

_DDL_PATH = Path(__file__).resolve().parents[1] / "database.sql"


def _table_names(db: LocalDb) -> set[str]:
    df = db.query("SELECT table_name FROM duckdb_tables()")
    return set(df["table_name"].tolist())


def _series_has_pk(db: LocalDb) -> bool:
    """True iff BANXICO_SERIES has a PRIMARY KEY constraint."""
    df = db.query(
        """
        SELECT 1
        FROM duckdb_constraints()
        WHERE table_name = 'BANXICO_SERIES'
          AND constraint_type = 'PRIMARY KEY'
        LIMIT 1
        """
    )
    return len(df) > 0


def _values_columns(db: LocalDb) -> set[str]:
    df = db.query(
        "SELECT column_name FROM duckdb_columns() WHERE table_name = 'BANXICO_VALUES'"
    )
    return set(df["column_name"].tolist())


def _values_missing_columns(db: LocalDb) -> set[str]:
    """Return the set of audit columns missing from a (legacy) BANXICO_VALUES."""
    return set(VALUES_AUDIT_COLUMNS) - _values_columns(db)


def _migrate_legacy(db: LocalDb) -> None:
    """Drop everything that depends on BANXICO_SERIES, recreate, restore data."""
    tables = _table_names(db)
    logger.info("schema: migrating legacy BANXICO_SERIES (no PK) → adding constraints")

    series_df = db.query("SELECT * FROM BANXICO_SERIES")
    values_df = (
        db.query("SELECT * FROM BANXICO_VALUES") if "BANXICO_VALUES" in tables else None
    )

    # Drop in dependency order. Views first (they reference the tables),
    # then BANXICO_VALUES (FK depends on BANXICO_SERIES), then the parent.
    db.command("DROP VIEW  IF EXISTS BANXICO_VALUES_DQ")
    db.command("DROP VIEW  IF EXISTS BANXICO_VALUES_ROLLING_7D")
    db.command("DROP TABLE IF EXISTS BANXICO_VALUES")
    db.command("DROP TABLE IF EXISTS BANXICO_SERIES")

    # Schema gets recreated by the DDL apply below.
    # Restore data after the DDL runs.
    db._migration_payload = {  # type: ignore[attr-defined]
        "BANXICO_SERIES": series_df,
        "BANXICO_VALUES": values_df,
    }


def _restore_after_migration(db: LocalDb) -> None:
    import duckdb

    payload = getattr(db, "_migration_payload", None)
    if payload is None:
        return
    series_df = payload["BANXICO_SERIES"]
    values_df = payload["BANXICO_VALUES"]
    if not series_df.empty:
        db.write_df("BANXICO_SERIES", series_df, mode="append")
        logger.info("schema: restored %d rows in BANXICO_SERIES", len(series_df))
    if values_df is not None and not values_df.empty:
        # Legacy data may be missing audit columns added in later
        # migrations. Backfill so the post-migration INSERT lines up:
        #   - RUN_ID / PIPELINE_NAME → NULL (we don't know which run
        #     produced the row; CHECK constraints allow NULL).
        #   - UPDATED_AT → INGESTED_AT (best proxy: "last touched"
        #     equals "first touched" for unmigrated rows).
        if "RUN_ID" not in values_df.columns:
            values_df = values_df.assign(RUN_ID=None)
        if "PIPELINE_NAME" not in values_df.columns:
            values_df = values_df.assign(PIPELINE_NAME=None)
        if "UPDATED_AT" not in values_df.columns:
            values_df = values_df.assign(UPDATED_AT=values_df["INGESTED_AT"])
        col_list = ", ".join(values_df.columns)
        with duckdb.connect(db._path) as conn:  # noqa: SLF001
            conn.register("_legacy", values_df)
            try:
                conn.execute(
                    f"INSERT INTO BANXICO_VALUES ({col_list}) SELECT {col_list} FROM _legacy"
                )
            finally:
                conn.unregister("_legacy")
        logger.info("schema: restored %d rows in BANXICO_VALUES", len(values_df))
    delattr(db, "_migration_payload")


def apply_schema(db: LocalDb | None = None, ddl_path: Path | None = None) -> None:
    """Run the project DDL. Safe to call repeatedly.

    On a legacy DB (``BANXICO_SERIES`` without PK) this performs a
    one-shot migration: snapshots the catalog and any existing curated
    data, drops the affected objects, applies the new DDL and restores
    the data into the new schema.
    """
    db = db or get_database()
    ddl_path = ddl_path or _DDL_PATH

    tables = _table_names(db)
    needs_migration = (
        ("BANXICO_SERIES" in tables and not _series_has_pk(db))
        or ("BANXICO_VALUES" in tables and bool(_values_missing_columns(db)))
    )

    if needs_migration:
        _migrate_legacy(db)

    sql = ddl_path.read_text(encoding="utf-8")
    logger.info("schema: applying DDL from %s", ddl_path)
    db.command(sql)

    if needs_migration:
        _restore_after_migration(db)
