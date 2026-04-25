"""Tests for the BANXICO_VALUES_DQ observability view."""

from datetime import date, datetime, timedelta

import pandas as pd

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.load import upsert


def _seed(db, security, points):
    rows = [{
        "SECURITY_NAME": security,
        "IDSERIE": "ID",
        "VALUE_DATE": d,
        "VALUE": v,
        "SOURCE_ENDPOINT": "values_between",
        "SOURCE_FILE": "f",
        "RUN_ID": str(TEST_RUN_ID),
        "PIPELINE_NAME": "historical_load",
        "INGESTED_AT": datetime(2026, 4, 25),
        "UPDATED_AT": datetime(2026, 4, 25),
    } for d, v in points]
    upsert(pd.DataFrame(rows), db=db)


def _today(db):
    return db.query("SELECT CURRENT_DATE AS d").iloc[0].d


def test_dq_reports_basic_counts(tmp_db):
    _seed(tmp_db, "USDMXN.FIX", [
        (date(2026, 4, 1), 1.0),
        (date(2026, 4, 2), 2.0),
        (date(2026, 4, 3), 3.0),
    ])
    df = tmp_db.query(
        "SELECT * FROM BANXICO_VALUES_DQ WHERE SECURITY_NAME='USDMXN.FIX'"
    )
    row = df.iloc[0]
    assert row.N_OBS == 3
    assert pd.to_datetime(row.MIN_DATE).date() == date(2026, 4, 1)
    assert pd.to_datetime(row.MAX_DATE).date() == date(2026, 4, 3)


def test_dq_flags_stale_non_udis(tmp_db):
    """USDMXN.FIX with last obs >7d ago must be flagged stale."""
    today = _today(tmp_db)
    old = today - timedelta(days=20)
    _seed(tmp_db, "USDMXN.FIX", [(old, 17.3)])

    df = tmp_db.query(
        "SELECT IS_STALE, DAYS_SINCE_LAST_OBS FROM BANXICO_VALUES_DQ "
        "WHERE SECURITY_NAME='USDMXN.FIX'"
    )
    assert bool(df.iloc[0].IS_STALE) is True
    assert df.iloc[0].DAYS_SINCE_LAST_OBS == 20


def test_dq_does_not_flag_udis_as_stale(tmp_db):
    """UDIS publishes ahead — IS_STALE must always be False even if MAX_DATE > today."""
    today = _today(tmp_db)
    future = today + timedelta(days=15)
    _seed(tmp_db, "UDIMXN.SPOT", [(future, 8.83)])

    df = tmp_db.query(
        "SELECT IS_STALE, HAS_UNEXPECTED_FUTURE_DATES FROM BANXICO_VALUES_DQ "
        "WHERE SECURITY_NAME='UDIMXN.SPOT'"
    )
    assert bool(df.iloc[0].IS_STALE) is False
    assert bool(df.iloc[0].HAS_UNEXPECTED_FUTURE_DATES) is False


def test_dq_flags_unexpected_future_dates_for_non_udis(tmp_db):
    today = _today(tmp_db)
    _seed(tmp_db, "USDMXN.FIX", [(today + timedelta(days=3), 17.3)])

    df = tmp_db.query(
        "SELECT HAS_UNEXPECTED_FUTURE_DATES FROM BANXICO_VALUES_DQ "
        "WHERE SECURITY_NAME='USDMXN.FIX'"
    )
    assert bool(df.iloc[0].HAS_UNEXPECTED_FUTURE_DATES) is True


def test_dq_counts_large_gaps(tmp_db):
    # Two gaps: Apr 1 → Apr 10 (9 days, > 5) and Apr 10 → Apr 20 (10 days, > 5)
    _seed(tmp_db, "USDMXN.FIX", [
        (date(2026, 4, 1), 1.0),
        (date(2026, 4, 10), 2.0),
        (date(2026, 4, 20), 3.0),
    ])
    df = tmp_db.query(
        "SELECT LARGE_GAPS_5D FROM BANXICO_VALUES_DQ WHERE SECURITY_NAME='USDMXN.FIX'"
    )
    assert int(df.iloc[0].LARGE_GAPS_5D) == 2


def test_dq_no_gaps_for_consecutive_dates(tmp_db):
    _seed(tmp_db, "USDMXN.FIX", [
        (date(2026, 4, 1), 1.0),
        (date(2026, 4, 2), 2.0),
        (date(2026, 4, 3), 3.0),
        (date(2026, 4, 4), 4.0),
    ])
    df = tmp_db.query(
        "SELECT LARGE_GAPS_5D FROM BANXICO_VALUES_DQ WHERE SECURITY_NAME='USDMXN.FIX'"
    )
    assert int(df.iloc[0].LARGE_GAPS_5D) == 0
