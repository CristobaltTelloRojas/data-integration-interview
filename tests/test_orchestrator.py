"""Integration tests with a fake API — no network calls."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest

from tests.conftest import banxico_payload
from vmetrix.pipeline.bronze_storage import BronzeStorage
from vmetrix.pipeline.orchestrator import (
    DEFAULT_SECURITIES,
    UDIS_NAME,
    daily_incremental,
    historical_load,
)
from vmetrix.pipeline.silver_storage import SilverStorage


_RANGE_DATA = {
    "SF43718":  [("01/04/2026", "17.3"), ("02/04/2026", "17.4")],
    "SF43773":  [("01/04/2026", "10.5")],
    "SF331451": [("01/04/2026", "10.7")],
    "SP68257":  [("10/04/2026", "8.80"), ("11/04/2026", "8.81"),
                 ("12/04/2026", "8.82")],
}

_LAST_DATA = {
    "SF43718":  [("25/04/2026", "17.5")],
    "SF43773":  [("25/04/2026", "10.6")],
    "SF331451": [("25/04/2026", "10.8")],
}


def _meta_payload(idserie: str, fecha_fin: str) -> dict:
    return {"bmx": {"series": [{
        "idSerie": idserie, "titulo": "test",
        "fechaInicio": "01/01/2025", "fechaFin": fecha_fin,
    }]}}


def _multi_series_payload(series: str, table: dict) -> dict:
    """Build a multi-series Banxico payload from a comma-joined ``series`` string.

    Mirrors the real API: comma-separated IDs return one ``bmx.series[]``
    entry per ID. Single-ID requests degrade to a one-element list.
    """
    ids = series.split(",")
    return {"bmx": {"series": [
        {"idSerie": sid, "titulo": "test",
         "datos": [{"fecha": f, "dato": d} for f, d in table[sid]]}
        for sid in ids
    ]}}


@pytest.fixture
def fake_api():
    api = MagicMock()
    api.get_values_between.side_effect = lambda series, start_date, end_date: \
        _multi_series_payload(series, _RANGE_DATA)
    api.get_last_value.side_effect = lambda series: \
        _multi_series_payload(series, _LAST_DATA)
    # UDIS metadata default: horizon = latest UDIS data point in _RANGE_DATA
    api.get_metadata.side_effect = lambda series: _meta_payload(series, "12/04/2026")
    return api


@pytest.fixture
def lake(tmp_path):
    return {
        "bronze": BronzeStorage(root=tmp_path / "bronze"),
        "silver": SilverStorage(root=tmp_path / "silver"),
        "root": tmp_path,
    }


def test_historical_load_inserts_all_securities(tmp_db, lake, fake_api):
    summary = historical_load(
        start_date=date(2025, 1, 1), end_date=date(2026, 4, 25),
        api=fake_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    assert sorted(summary.securities) == sorted(DEFAULT_SECURITIES)
    df = tmp_db.query("SELECT SECURITY_NAME, COUNT(*) AS n FROM BANXICO_VALUES "
                      "GROUP BY SECURITY_NAME ORDER BY SECURITY_NAME")
    counts = dict(zip(df.SECURITY_NAME, df.n))
    assert counts == {
        "USDMXN.FIX": 2,
        "MXN.TPFB": 1,
        "MXN.TIIE-1D": 1,
        "UDIMXN.SPOT": 3,
    }


def test_historical_load_is_idempotent(tmp_db, lake, fake_api):
    historical_load(date(2025, 1, 1), date(2026, 4, 25),
                    api=fake_api, db=tmp_db,
                    bronze=lake["bronze"], silver=lake["silver"])
    n1 = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
    historical_load(date(2025, 1, 1), date(2026, 4, 25),
                    api=fake_api, db=tmp_db,
                    bronze=lake["bronze"], silver=lake["silver"])
    n2 = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
    assert n1 == n2


def test_historical_load_writes_bronze_and_silver_passed(tmp_db, lake, fake_api):
    historical_load(date(2025, 1, 1), date(2026, 4, 25),
                    api=fake_api, db=tmp_db,
                    bronze=lake["bronze"], silver=lake["silver"])

    bronze_files = list((lake["root"] / "bronze").rglob("*.parquet"))
    silver_passed = list((lake["root"] / "silver").rglob("passed/*.parquet"))
    silver_failed = list((lake["root"] / "silver").rglob("failed/*.parquet"))

    assert len(bronze_files) == len(DEFAULT_SECURITIES)
    assert len(silver_passed) == len(DEFAULT_SECURITIES)
    # Clean payloads → no failed files.
    assert silver_failed == []


def test_historical_load_rejects_inverted_range(tmp_db, lake, fake_api):
    with pytest.raises(ValueError, match="end_date.*<.*start_date"):
        historical_load(
            start_date=date(2026, 4, 25), end_date=date(2025, 1, 1),
            api=fake_api, db=tmp_db,
            bronze=lake["bronze"], silver=lake["silver"],
        )


def test_daily_incremental_uses_range_for_udis(tmp_db, lake, fake_api):
    daily_incremental(
        value_date=date(2026, 4, 25),
        api=fake_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    range_calls = fake_api.get_values_between.call_args_list
    udis_calls = [c for c in range_calls if c.kwargs.get("series") == "SP68257"]
    assert len(udis_calls) == 1

    import pandas as pd
    udis = tmp_db.query(
        "SELECT VALUE_DATE FROM BANXICO_VALUES "
        "WHERE SECURITY_NAME = ? ORDER BY VALUE_DATE",
        params=[UDIS_NAME],
    )
    assert [d.date() for d in pd.to_datetime(udis["VALUE_DATE"])] == [
        date(2026, 4, 10), date(2026, 4, 11), date(2026, 4, 12),
    ]


def test_daily_incremental_idempotent(tmp_db, lake, fake_api):
    daily_incremental(value_date=date(2026, 4, 25),
                      api=fake_api, db=tmp_db,
                      bronze=lake["bronze"], silver=lake["silver"])
    n1 = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
    daily_incremental(value_date=date(2026, 4, 25),
                      api=fake_api, db=tmp_db,
                      bronze=lake["bronze"], silver=lake["silver"])
    n2 = tmp_db.query("SELECT COUNT(*) AS n FROM BANXICO_VALUES").iloc[0].n
    assert n1 == n2


def test_run_id_propagates_to_curated_and_lake(tmp_db, lake, fake_api):
    """One pipeline run → same run_id in BANXICO_VALUES and in lake paths."""
    summary = historical_load(
        date(2026, 4, 1), date(2026, 4, 25),
        api=fake_api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )
    df = tmp_db.query("SELECT DISTINCT RUN_ID::VARCHAR AS RUN_ID FROM BANXICO_VALUES")
    assert df["RUN_ID"].tolist() == [str(summary.run_id)]

    bronze_runs = {p.parent.name for p in (lake["root"] / "bronze").rglob("*.parquet")}
    silver_runs = {
        p.parent.parent.name
        for p in (lake["root"] / "silver").rglob("passed/*.parquet")
    }
    assert bronze_runs == silver_runs == {f"run={summary.run_id}"}


def test_two_runs_same_day_produce_two_run_dirs(tmp_db, lake, fake_api):
    s1 = historical_load(date(2026, 4, 1), date(2026, 4, 2),
                         api=fake_api, db=tmp_db,
                         bronze=lake["bronze"], silver=lake["silver"])
    s2 = historical_load(date(2026, 4, 1), date(2026, 4, 2),
                         api=fake_api, db=tmp_db,
                         bronze=lake["bronze"], silver=lake["silver"])

    assert s1.run_id != s2.run_id
    bronze_run_dirs = {p.name for p in (lake["root"] / "bronze").rglob("run=*") if p.is_dir()}
    assert f"run={s1.run_id}" in bronze_run_dirs
    assert f"run={s2.run_id}" in bronze_run_dirs


def test_failed_security_lands_failed_in_silver_only_bronze_immutable(tmp_db, lake):
    """Bad payload for one security → silver/failed; bronze stays untouched."""
    api = MagicMock()
    def get_values_between(series, start_date, end_date):
        # Batched call: respond per-id with the right payload, swapping in
        # the bad ISO format only for SF43773 (MXN.TPFB) to trigger Pydantic
        # rejection on that single series.
        ids = series.split(",")
        bad = {"SF43773": [("2026-04-01", "10.5")]}
        table = {sid: bad.get(sid, _RANGE_DATA[sid]) for sid in ids}
        return _multi_series_payload(series, table)
    api.get_values_between.side_effect = get_values_between

    summary = historical_load(
        date(2026, 4, 1), date(2026, 4, 25),
        api=api, db=tmp_db, bronze=lake["bronze"], silver=lake["silver"],
    )

    # MXN.TPFB has every row failed → reported as failed_security.
    assert "MXN.TPFB" in summary.failed_securities

    # Silver/failed has at least one parquet; bronze still has all 4.
    silver_failed = list((lake["root"] / "silver").rglob("failed/*.parquet"))
    assert len(silver_failed) >= 1

    bronze_files = list((lake["root"] / "bronze").rglob("*.parquet"))
    assert len(bronze_files) == len(DEFAULT_SECURITIES)
    # Bronze for MXN.TPFB exists and has not been moved/deleted.
    tpfb_bronze = list((lake["root"] / "bronze" / "endpoint=values_between" /
                        "idserie=SF43773").rglob("*.parquet"))
    assert len(tpfb_bronze) == 1

    # Other securities still made it to the curated table.
    counts = tmp_db.query(
        "SELECT SECURITY_NAME FROM BANXICO_VALUES "
        "GROUP BY SECURITY_NAME"
    ).SECURITY_NAME.tolist()
    assert "MXN.TPFB" not in counts
    assert {"USDMXN.FIX", "UDIMXN.SPOT", "MXN.TIIE-1D"} <= set(counts)
