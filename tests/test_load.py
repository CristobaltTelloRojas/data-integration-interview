from datetime import date, datetime

import pandas as pd

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.columns import VALUES_COLUMNS
from vmetrix.pipeline.load import upsert


_RUN = str(TEST_RUN_ID)


def _df(rows, *, pipeline="historical_load"):
    """rows tuples follow the canonical column order from VALUES_COLUMNS;
    audit columns (RUN_ID, PIPELINE_NAME, UPDATED_AT) are filled here so
    the test bodies stay focused on the user-visible fields."""
    # rows shape: (SECURITY_NAME, IDSERIE, VALUE_DATE, VALUE,
    #              SOURCE_ENDPOINT, SOURCE_FILE, INGESTED_AT)
    expanded = [
        # Re-order to match VALUES_COLUMNS exactly:
        # SECURITY_NAME, IDSERIE, VALUE_DATE, VALUE, SOURCE_ENDPOINT,
        # SOURCE_FILE, RUN_ID, PIPELINE_NAME, INGESTED_AT, UPDATED_AT
        r[:6] + (_RUN, pipeline, r[6], r[6])
        for r in rows
    ]
    return pd.DataFrame(expanded, columns=list(VALUES_COLUMNS))


def test_upsert_empty_is_noop(tmp_db):
    assert upsert(pd.DataFrame(), db=tmp_db) == 0
    assert tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n == 0


def test_upsert_inserts_new_rows(tmp_db):
    df = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 17.3, "values_between", "f", datetime(2026, 4, 25)),
        ("USDMXN.FIX", "SF43718", date(2026, 4, 2), 17.4, "values_between", "f", datetime(2026, 4, 25)),
    ])
    n = upsert(df, db=tmp_db)
    assert n == 2
    out = tmp_db.query("SELECT VALUE_DATE, VALUE FROM BANXICO_VALUES ORDER BY VALUE_DATE")
    assert [d.date() for d in pd.to_datetime(out["VALUE_DATE"])] == [
        date(2026, 4, 1), date(2026, 4, 2)
    ]


def test_upsert_replaces_on_pk_collision(tmp_db):
    df_v1 = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 17.3, "values_between", "f1", datetime(2026, 4, 25)),
    ])
    df_v2 = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 99.9, "last_value", "f2", datetime(2026, 4, 26)),
    ])
    upsert(df_v1, db=tmp_db)
    upsert(df_v2, db=tmp_db)

    out = tmp_db.query("SELECT VALUE, SOURCE_ENDPOINT FROM BANXICO_VALUES")
    assert len(out) == 1
    assert out.iloc[0].VALUE == 99.9
    assert out.iloc[0].SOURCE_ENDPOINT == "last_value"


def test_upsert_preserves_ingested_at_on_conflict(tmp_db):
    """ON CONFLICT must preserve INGESTED_AT (first-seen) and refresh
    UPDATED_AT and PIPELINE_NAME (last-touched audit trail)."""
    first  = datetime(2026, 4, 25, 10, 0, 0)
    second = datetime(2026, 4, 26, 10, 0, 0)
    df_v1 = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 17.3, "values_between", "f1", first),
    ], pipeline="historical_load")
    df_v2 = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 99.9, "last_value", "f2", second),
    ], pipeline="daily_incremental")

    upsert(df_v1, db=tmp_db)
    upsert(df_v2, db=tmp_db)

    out = tmp_db.query(
        "SELECT INGESTED_AT, UPDATED_AT, PIPELINE_NAME FROM BANXICO_VALUES"
    )
    assert len(out) == 1
    assert pd.Timestamp(out.iloc[0].INGESTED_AT) == pd.Timestamp(first)
    assert pd.Timestamp(out.iloc[0].UPDATED_AT)  == pd.Timestamp(second)
    assert out.iloc[0].PIPELINE_NAME == "daily_incremental"


def test_upsert_idempotent_running_twice(tmp_db):
    """Idempotency contract: running the same upsert twice yields the same state."""
    df = _df([
        ("USDMXN.FIX", "SF43718", date(2026, 4, 1), 17.3, "values_between", "f", datetime(2026, 4, 25)),
        ("UDIMXN.SPOT", "SP68257", date(2026, 4, 1), 8.81, "values_between", "f", datetime(2026, 4, 25)),
    ])
    upsert(df, db=tmp_db)
    upsert(df, db=tmp_db)

    out = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES")
    assert out.iloc[0].n == 2
