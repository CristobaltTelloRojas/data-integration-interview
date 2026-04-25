"""Test the legacy → constrained-schema migration in apply_schema()."""

from pathlib import Path

import pandas as pd

from vmetrix.database import LocalDb
from vmetrix.pipeline.schema import apply_schema, _series_has_pk


_LEGACY_DDL = """
CREATE TABLE BANXICO_SERIES (
  SECURITY_NAME VARCHAR,
  IDSERIE       VARCHAR,
  TITULO        VARCHAR,
  PERIODICIDAD  VARCHAR,
  CIFRA         VARCHAR,
  UNIDAD        VARCHAR
);
"""


def _legacy_db(tmp_path: Path) -> LocalDb:
    """Create a DB shaped like the original (no PK on BANXICO_SERIES)."""
    db = LocalDb(tmp_path / "legacy.duckdb")
    db.command(_LEGACY_DDL)
    seed = pd.DataFrame([
        ("USDMXN.FIX",  "SF43718",  "FIX",  "Diaria", "TC", "MXN/USD"),
        ("UDIMXN.SPOT", "SP68257",  "UDIS", "Diaria", "TC", "UDI"),
    ], columns=["SECURITY_NAME", "IDSERIE", "TITULO", "PERIODICIDAD", "CIFRA", "UNIDAD"])
    db.write_df("BANXICO_SERIES", seed, mode="append")
    return db


def test_legacy_db_has_no_pk_initially(tmp_path):
    db = _legacy_db(tmp_path)
    assert _series_has_pk(db) is False


def test_apply_schema_migrates_legacy_db(tmp_path):
    db = _legacy_db(tmp_path)
    apply_schema(db)

    # Migration applied: PK now exists.
    assert _series_has_pk(db) is True

    # Data preserved.
    rows = db.query("SELECT SECURITY_NAME FROM BANXICO_SERIES ORDER BY SECURITY_NAME")
    assert rows.SECURITY_NAME.tolist() == ["UDIMXN.SPOT", "USDMXN.FIX"]


def test_apply_schema_idempotent_on_already_migrated(tmp_path):
    db = _legacy_db(tmp_path)
    apply_schema(db)  # migrates
    apply_schema(db)  # no-op (PK already there)
    assert _series_has_pk(db) is True


def test_apply_schema_creates_dq_view(tmp_path):
    db = _legacy_db(tmp_path)
    apply_schema(db)
    views = db.query("SELECT view_name FROM duckdb_views() WHERE view_name LIKE 'BANXICO%'")
    assert "BANXICO_VALUES_DQ" in views.view_name.tolist()
    assert "BANXICO_VALUES_ROLLING_7D" in views.view_name.tolist()


def test_apply_schema_migrates_legacy_values_rows(tmp_path):
    """Legacy BANXICO_VALUES (no PIPELINE_NAME / UPDATED_AT) must be
    rebuilt with the new audit columns: UPDATED_AT backfilled to
    INGESTED_AT, PIPELINE_NAME left NULL."""
    from datetime import date, datetime

    db = _legacy_db(tmp_path)
    # Build a *legacy* BANXICO_VALUES (only the original audit columns).
    db.command(
        """
        CREATE TABLE BANXICO_VALUES (
          SECURITY_NAME    VARCHAR,
          IDSERIE          VARCHAR,
          VALUE_DATE       DATE,
          VALUE            DOUBLE,
          SOURCE_ENDPOINT  VARCHAR,
          SOURCE_FILE      VARCHAR,
          INGESTED_AT      TIMESTAMP
        )
        """
    )
    legacy = pd.DataFrame([{
        "SECURITY_NAME": "USDMXN.FIX", "IDSERIE": "SF43718",
        "VALUE_DATE": date(2026, 4, 1), "VALUE": 17.3,
        "SOURCE_ENDPOINT": "values_between", "SOURCE_FILE": "f",
        "INGESTED_AT": datetime(2026, 4, 25, 10, 0, 0),
    }])
    db.write_df("BANXICO_VALUES", legacy, mode="append")

    apply_schema(db)

    out = db.query(
        "SELECT INGESTED_AT, UPDATED_AT, PIPELINE_NAME, RUN_ID "
        "FROM BANXICO_VALUES"
    )
    assert len(out) == 1
    assert pd.Timestamp(out.iloc[0].INGESTED_AT) == pd.Timestamp(datetime(2026, 4, 25, 10, 0, 0))
    # UPDATED_AT backfilled to INGESTED_AT for legacy rows.
    assert pd.Timestamp(out.iloc[0].UPDATED_AT)  == pd.Timestamp(datetime(2026, 4, 25, 10, 0, 0))
    # PIPELINE_NAME and RUN_ID not known for legacy rows.
    assert pd.isna(out.iloc[0].PIPELINE_NAME)
    assert pd.isna(out.iloc[0].RUN_ID)
