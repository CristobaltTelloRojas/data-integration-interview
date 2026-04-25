"""Tests for the BANXICO_VALUES_ROLLING_7D view (calendar-day window)."""

from datetime import date, datetime

import pandas as pd

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.load import upsert


def _seed(db, security, points):
    rows = [{
        "SECURITY_NAME": security, "IDSERIE": "ID",
        "VALUE_DATE": d, "VALUE": v,
        "SOURCE_ENDPOINT": "values_between", "SOURCE_FILE": "f",
        "RUN_ID": str(TEST_RUN_ID), "PIPELINE_NAME": "historical_load",
        "INGESTED_AT": datetime(2026, 4, 25),
        "UPDATED_AT": datetime(2026, 4, 25),
    } for d, v in points]
    upsert(pd.DataFrame(rows), db=db)


def test_rolling_min_max_avg_within_7_calendar_days(tmp_db):
    _seed(tmp_db, "USDMXN.FIX", [
        (date(2026, 4, 1), 1.0),
        (date(2026, 4, 2), 2.0),
        (date(2026, 4, 3), 3.0),
        (date(2026, 4, 7), 4.0),  # within 7-day window of Apr 7 → includes Apr 1
        (date(2026, 4, 10), 5.0),  # Apr 4-10 → includes Apr 7 only
    ])

    df = tmp_db.query(
        "SELECT VALUE_DATE, MIN_7D, MAX_7D, AVG_7D, N_OBS_7D "
        "FROM BANXICO_VALUES_ROLLING_7D "
        "WHERE SECURITY_NAME='USDMXN.FIX' ORDER BY VALUE_DATE"
    )
    df["VALUE_DATE"] = pd.to_datetime(df["VALUE_DATE"]).dt.date
    rows = {r.VALUE_DATE: r for r in df.itertuples()}

    # Apr 1: only itself
    assert rows[date(2026, 4, 1)].MIN_7D == 1.0
    assert rows[date(2026, 4, 1)].MAX_7D == 1.0
    assert rows[date(2026, 4, 1)].N_OBS_7D == 1

    # Apr 3: window [Mar 28, Apr 3] → includes Apr 1, 2, 3
    assert rows[date(2026, 4, 3)].MIN_7D == 1.0
    assert rows[date(2026, 4, 3)].MAX_7D == 3.0
    assert rows[date(2026, 4, 3)].AVG_7D == 2.0
    assert rows[date(2026, 4, 3)].N_OBS_7D == 3

    # Apr 7: window [Apr 1, Apr 7] → includes Apr 1, 2, 3, 7  (Apr 4-6 missing)
    assert rows[date(2026, 4, 7)].MIN_7D == 1.0
    assert rows[date(2026, 4, 7)].MAX_7D == 4.0
    assert rows[date(2026, 4, 7)].N_OBS_7D == 4

    # Apr 10: window [Apr 4, Apr 10] → only Apr 7, 10
    assert rows[date(2026, 4, 10)].MIN_7D == 4.0
    assert rows[date(2026, 4, 10)].MAX_7D == 5.0
    assert rows[date(2026, 4, 10)].N_OBS_7D == 2


def test_rolling_does_not_mix_securities(tmp_db):
    _seed(tmp_db, "USDMXN.FIX",  [(date(2026, 4, 1), 1.0),   (date(2026, 4, 2), 2.0)])
    _seed(tmp_db, "UDIMXN.SPOT", [(date(2026, 4, 1), 100.0), (date(2026, 4, 2), 200.0)])

    df = tmp_db.query(
        "SELECT SECURITY_NAME, VALUE_DATE, MIN_7D, MAX_7D "
        "FROM BANXICO_VALUES_ROLLING_7D "
        "ORDER BY SECURITY_NAME, VALUE_DATE"
    )
    fix_max = df[df.SECURITY_NAME == "USDMXN.FIX"]["MAX_7D"].max()
    udi_min = df[df.SECURITY_NAME == "UDIMXN.SPOT"]["MIN_7D"].min()
    assert fix_max == 2.0
    assert udi_min == 100.0
