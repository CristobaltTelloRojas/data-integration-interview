"""Tests for the data-quality constraints declared in database.sql.

These verify that the curated table rejects bad data at the storage
layer — the last line of defense, independent of any Python validation.
"""

from datetime import date, datetime

import duckdb
import pandas as pd
import pytest

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.load import upsert


def _row(security="USDMXN.FIX", idserie="SF43718",
         vdate=date(2026, 4, 1), value=17.3,
         endpoint="values_between"):
    return pd.DataFrame([{
        "SECURITY_NAME": security,
        "IDSERIE": idserie,
        "VALUE_DATE": vdate,
        "VALUE": value,
        "SOURCE_ENDPOINT": endpoint,
        "SOURCE_FILE": "f",
        "RUN_ID": str(TEST_RUN_ID),
        "PIPELINE_NAME": "historical_load",
        "INGESTED_AT": datetime(2026, 4, 25),
        "UPDATED_AT": datetime(2026, 4, 25),
    }])


class TestCheckValuePositive:
    def test_zero_value_rejected(self, tmp_db):
        with pytest.raises(duckdb.ConstraintException, match="VALUE"):
            upsert(_row(value=0.0), db=tmp_db)

    def test_negative_value_rejected(self, tmp_db):
        with pytest.raises(duckdb.ConstraintException, match="VALUE"):
            upsert(_row(value=-1.0), db=tmp_db)

    def test_positive_value_accepted(self, tmp_db):
        upsert(_row(value=17.3), db=tmp_db)
        n = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
        assert n == 1


class TestCheckSourceEndpoint:
    def test_unknown_endpoint_rejected(self, tmp_db):
        with pytest.raises(duckdb.ConstraintException):
            upsert(_row(endpoint="some_random_endpoint"), db=tmp_db)

    def test_known_endpoints_accepted(self, tmp_db):
        upsert(_row(vdate=date(2026, 4, 1), endpoint="values_between"), db=tmp_db)
        upsert(_row(vdate=date(2026, 4, 2), endpoint="last_value"), db=tmp_db)
        n = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
        assert n == 2


class TestForeignKey:
    def test_unknown_security_rejected(self, tmp_db):
        # 'DOES.NOT.EXIST' is not in BANXICO_SERIES
        with pytest.raises(duckdb.ConstraintException):
            upsert(_row(security="DOES.NOT.EXIST"), db=tmp_db)

    def test_cannot_delete_series_with_dependent_values(self, tmp_db):
        upsert(_row(), db=tmp_db)
        with pytest.raises(duckdb.ConstraintException):
            tmp_db.command("DELETE FROM BANXICO_SERIES WHERE SECURITY_NAME='USDMXN.FIX'")


class TestNotNull:
    def test_null_value_rejected(self, tmp_db):
        df = _row()
        df.loc[0, "VALUE"] = None
        with pytest.raises((duckdb.ConstraintException, duckdb.InvalidInputException)):
            upsert(df, db=tmp_db)


class TestSeriesPrimaryKey:
    def test_duplicate_series_rejected(self, tmp_db):
        df = pd.DataFrame([{
            "SECURITY_NAME": "USDMXN.FIX",  # already in catalog from fixture
            "IDSERIE": "DUP",
            "TITULO": None, "PERIODICIDAD": None, "CIFRA": None, "UNIDAD": None,
        }])
        with pytest.raises(duckdb.ConstraintException):
            tmp_db.write_df("BANXICO_SERIES", df, mode="append")
