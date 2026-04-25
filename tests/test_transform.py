from datetime import date, datetime

import pandas as pd

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.columns import VALUES_COLUMNS
from vmetrix.pipeline.transform import normalize


def _records(*pts):
    return [{"IDSERIE": "X", "VALUE_DATE": d, "VALUE": v} for d, v in pts]


def test_normalize_empty_input():
    df = normalize([], security_name="X", idserie="X",
                   source_endpoint="last_value", source_file="f",
                   run_id=TEST_RUN_ID, pipeline_name="historical_load")
    assert df.empty
    assert list(df.columns) == list(VALUES_COLUMNS)


def test_normalize_attaches_audit_columns():
    fixed = datetime(2026, 4, 25, 12, 0, 0)
    df = normalize(
        _records((date(2026, 4, 1), 1.0)),
        security_name="USDMXN.FIX",
        idserie="SF43718",
        source_endpoint="values_between",
        source_file="/lake/x.parquet",
        run_id=TEST_RUN_ID,
        pipeline_name="historical_load",
        ingested_at=fixed,
    )
    assert len(df) == 1
    row = df.iloc[0]
    assert row["SECURITY_NAME"] == "USDMXN.FIX"
    assert row["IDSERIE"] == "SF43718"
    assert pd.to_datetime(row["VALUE_DATE"]).date() == date(2026, 4, 1)
    assert row["VALUE"] == 1.0
    assert row["SOURCE_ENDPOINT"] == "values_between"
    assert row["SOURCE_FILE"] == "/lake/x.parquet"
    assert str(row["RUN_ID"]) == str(TEST_RUN_ID)
    assert row["PIPELINE_NAME"] == "historical_load"
    assert pd.Timestamp(row["INGESTED_AT"]) == pd.Timestamp(fixed)
    # On a fresh normalize, UPDATED_AT mirrors INGESTED_AT.
    assert pd.Timestamp(row["UPDATED_AT"])  == pd.Timestamp(fixed)


def test_normalize_dedupes_same_date():
    df = normalize(
        _records(
            (date(2026, 4, 1), 1.0),
            (date(2026, 4, 1), 1.5),  # duplicate date — should be folded
            (date(2026, 4, 2), 2.0),
        ),
        security_name="X", idserie="X",
        source_endpoint="values_between", source_file="f",
        run_id=TEST_RUN_ID, pipeline_name="historical_load",
    )
    assert len(df) == 2
    assert sorted(d.date() for d in pd.to_datetime(df["VALUE_DATE"])) == [
        date(2026, 4, 1), date(2026, 4, 2)
    ]


def test_normalize_sorts_by_date():
    df = normalize(
        _records(
            (date(2026, 4, 3), 3.0),
            (date(2026, 4, 1), 1.0),
            (date(2026, 4, 2), 2.0),
        ),
        security_name="X", idserie="X",
        source_endpoint="values_between", source_file="f",
        run_id=TEST_RUN_ID, pipeline_name="historical_load",
    )
    assert [d.date() for d in pd.to_datetime(df["VALUE_DATE"])] == [
        date(2026, 4, 1), date(2026, 4, 2), date(2026, 4, 3),
    ]
