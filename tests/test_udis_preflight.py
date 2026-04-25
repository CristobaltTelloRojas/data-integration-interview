"""Tests for the UDIS metadata pre-flight strategy (Option A).

Four scenarios:
    1. Cold start (DB empty)            → wide window  [today-60, today+45]
    2. Horizon advanced (new block)     → delta pull   [latest-5, horizon]
    3. Horizon unchanged                → SKIP (no values_between call)
    4. Metadata unparseable             → fallback wide window
"""

from datetime import date, datetime, timedelta
from unittest.mock import MagicMock
from uuid import uuid4

import pandas as pd
import pytest

from tests.conftest import banxico_payload
from vmetrix.pipeline.bronze_storage import BronzeStorage
from vmetrix.pipeline.orchestrator import daily_incremental
from vmetrix.pipeline.silver_storage import SilverStorage


def _meta(idserie: str, fecha_fin: str) -> dict:
    return {"bmx": {"series": [{
        "idSerie": idserie, "titulo": "test",
        "fechaInicio": "01/01/2025", "fechaFin": fecha_fin,
    }]}}


def _seed_udis_at(db, latest: date):
    """Seed BANXICO_VALUES with one UDIS row at *latest*."""
    df = pd.DataFrame([{
        "SECURITY_NAME": "UDIMXN.SPOT", "IDSERIE": "SP68257",
        "VALUE_DATE": latest, "VALUE": 8.0,
        "SOURCE_ENDPOINT": "values_between", "SOURCE_FILE": "f",
        "RUN_ID": str(uuid4()), "PIPELINE_NAME": "historical_load",
        "INGESTED_AT": datetime(2026, 4, 25),
        "UPDATED_AT": datetime(2026, 4, 25),
    }])
    from vmetrix.pipeline.load import upsert
    upsert(df, db=db)


@pytest.fixture
def lake(tmp_path):
    return {
        "bronze": BronzeStorage(root=tmp_path / "bronze"),
        "silver": SilverStorage(root=tmp_path / "silver"),
        "root": tmp_path,
    }


@pytest.fixture
def base_api():
    """API stub for the 3 non-UDIS securities (so daily_incremental completes)."""
    api = MagicMock()
    api.get_last_value.side_effect = lambda series: banxico_payload(
        series, [("25/04/2026", "1.0")]
    )
    return api


def test_cold_start_falls_back_to_wide_window(tmp_db, lake, base_api):
    """No UDIS rows in DB → wide window get_values_between is called."""
    base_api.get_metadata.side_effect = lambda series: _meta(series, "10/05/2026")
    base_api.get_values_between.side_effect = lambda series, start_date, end_date: \
        banxico_payload(series, [("10/04/2026", "8.80"), ("11/04/2026", "8.81")])

    daily_incremental(
        value_date=date(2026, 4, 25),
        api=base_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    udis_calls = [c for c in base_api.get_values_between.call_args_list
                  if c.kwargs.get("series") == "SP68257"]
    assert len(udis_calls) == 1
    # Cold-start window has 60d lookback / 45d lookahead.
    call = udis_calls[0]
    assert call.kwargs["start_date"] == "2026-02-24"
    assert call.kwargs["end_date"] == "2026-06-09"


def test_horizon_unchanged_skips_values_between(tmp_db, lake, base_api):
    """Horizon == latest in DB → NO call to get_values_between for UDIS."""
    _seed_udis_at(tmp_db, date(2026, 5, 10))
    base_api.get_metadata.side_effect = lambda series: _meta(series, "10/05/2026")

    base_api.get_values_between.side_effect = AssertionError(
        "get_values_between must NOT be called for UDIS when horizon is unchanged"
    )

    summary = daily_incremental(
        value_date=date(2026, 4, 25),
        api=base_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )
    base_api.get_metadata.assert_any_call("SP68257")
    # No SP68257 calls to values_between (the side_effect would have fired).
    udis_range = [c for c in base_api.get_values_between.call_args_list
                  if c.kwargs.get("series") == "SP68257"]
    assert udis_range == []
    # And UDIS is NOT in failed_securities — skip is a healthy outcome.
    assert "UDIMXN.SPOT" not in summary.failed_securities


def test_horizon_advanced_triggers_delta_pull(tmp_db, lake, base_api):
    """Horizon > latest in DB → delta pull from [latest - 5d, horizon]."""
    _seed_udis_at(tmp_db, date(2026, 4, 25))   # what we have
    base_api.get_metadata.side_effect = lambda series: _meta(series, "10/05/2026")
    # Just enough data so the delta upsert lands something.
    base_api.get_values_between.side_effect = lambda series, start_date, end_date: \
        banxico_payload(series, [("10/05/2026", "8.84")])

    daily_incremental(
        value_date=date(2026, 4, 25),
        api=base_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    udis_calls = [c for c in base_api.get_values_between.call_args_list
                  if c.kwargs.get("series") == "SP68257"]
    assert len(udis_calls) == 1
    call = udis_calls[0]
    # Window is [latest - 5, horizon] = [2026-04-20, 2026-05-10]
    assert call.kwargs["start_date"] == "2026-04-20"
    assert call.kwargs["end_date"] == "2026-05-10"


def test_metadata_lands_in_bronze_with_endpoint_metadata(tmp_db, lake, base_api):
    """Every metadata call lands in bronze under endpoint=metadata for traceability."""
    _seed_udis_at(tmp_db, date(2026, 5, 10))
    base_api.get_metadata.side_effect = lambda series: _meta(series, "10/05/2026")

    daily_incremental(
        value_date=date(2026, 4, 25),
        api=base_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    metadata_files = list(
        (lake["root"] / "bronze" / "endpoint=metadata").rglob("*.parquet")
    )
    assert len(metadata_files) == 1
    assert "idserie=SP68257" in str(metadata_files[0])


def test_unparseable_metadata_falls_back_to_wide_window(tmp_db, lake, base_api):
    """If fechaFin can't be parsed, we fall back to the safe wide window."""
    _seed_udis_at(tmp_db, date(2026, 4, 25))
    # Garbage metadata payload.
    base_api.get_metadata.side_effect = lambda series: {"unexpected": "shape"}
    base_api.get_values_between.side_effect = lambda series, start_date, end_date: \
        banxico_payload(series, [("10/04/2026", "8.80")])

    daily_incremental(
        value_date=date(2026, 4, 25),
        api=base_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    udis_calls = [c for c in base_api.get_values_between.call_args_list
                  if c.kwargs.get("series") == "SP68257"]
    assert len(udis_calls) == 1
    # Fallback uses the wide cold-start window even though there's data in the DB.
    call = udis_calls[0]
    assert call.kwargs["start_date"] == "2026-02-24"
    assert call.kwargs["end_date"] == "2026-06-09"
