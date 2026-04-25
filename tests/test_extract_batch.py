"""Tests for extract_batch_last / extract_batch_range:

    * One API call for N securities (vs N calls one-per-security).
    * Per-idSerie split happens *before* bronze, so each security still
      owns its own bronze parquet (the partition contract is preserved).
    * Order of returned ExtractResults matches the requested order so
      the orchestrator can ``zip(secs, results)`` safely.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

from tests.conftest import TEST_RUN_ID
from vmetrix.pipeline.bronze_storage import BronzeStorage
from vmetrix.pipeline.extract import extract_batch_last, extract_batch_range
from vmetrix.pipeline.silver_storage import SilverStorage


def _multi(table: dict[str, list[tuple[str, str]]]) -> dict:
    return {"bmx": {"series": [
        {"idSerie": sid, "titulo": "test",
         "datos": [{"fecha": f, "dato": d} for f, d in points]}
        for sid, points in table.items()
    ]}}


def _lake(tmp_path):
    return BronzeStorage(root=tmp_path / "bronze"), SilverStorage(root=tmp_path / "silver")


def test_batch_range_makes_one_api_call(tmp_path):
    api = MagicMock()
    api.get_values_between.return_value = _multi({
        "SF43718": [("01/04/2026", "17.3")],
        "SF43773": [("01/04/2026", "10.5")],
    })
    bronze, silver = _lake(tmp_path)

    results = extract_batch_range(
        api, bronze, silver,
        ["SF43718", "SF43773"],
        date(2026, 4, 1), date(2026, 4, 1),
        run_id=TEST_RUN_ID,
    )

    api.get_values_between.assert_called_once()
    call = api.get_values_between.call_args
    assert call.kwargs["series"] == "SF43718,SF43773"
    assert len(results) == 2


def test_batch_writes_one_bronze_per_idserie(tmp_path):
    api = MagicMock()
    api.get_last_value.return_value = _multi({
        "SF43718": [("25/04/2026", "17.5")],
        "SF43773": [("25/04/2026", "10.6")],
        "SF331451": [("25/04/2026", "10.8")],
    })
    bronze, silver = _lake(tmp_path)

    results = extract_batch_last(
        api, bronze, silver, ["SF43718", "SF43773", "SF331451"],
        run_id=TEST_RUN_ID,
    )

    assert len(results) == 3
    bronze_files = list((tmp_path / "bronze").rglob("*.parquet"))
    # 3 series → 3 bronze parquets, each under its own idserie partition.
    assert len(bronze_files) == 3
    partition_dirs = {p.parent.parent.parent.name for p in bronze_files}
    assert partition_dirs == {"idserie=SF43718", "idserie=SF43773", "idserie=SF331451"}


def test_batch_preserves_request_order(tmp_path):
    api = MagicMock()
    # Intentionally return series in a *different* order than requested.
    api.get_last_value.return_value = _multi({
        "SF331451": [("25/04/2026", "10.8")],
        "SF43718":  [("25/04/2026", "17.5")],
        "SF43773":  [("25/04/2026", "10.6")],
    })
    bronze, silver = _lake(tmp_path)

    requested = ["SF43718", "SF43773", "SF331451"]
    results = extract_batch_last(
        api, bronze, silver, requested, run_id=TEST_RUN_ID,
    )
    assert [r.idserie for r in results] == requested


def test_batch_handles_missing_series_gracefully(tmp_path):
    """If the API returns nothing for a requested ID, we still emit a
    per-series ExtractResult with zero records — the orchestrator can
    then mark it appropriately without crashing the whole batch."""
    api = MagicMock()
    api.get_last_value.return_value = _multi({
        "SF43718": [("25/04/2026", "17.5")],
        # SF43773 missing on purpose.
    })
    bronze, silver = _lake(tmp_path)

    results = extract_batch_last(
        api, bronze, silver, ["SF43718", "SF43773"], run_id=TEST_RUN_ID,
    )
    assert len(results) == 2
    by_id = {r.idserie: r for r in results}
    assert len(by_id["SF43718"].records) == 1
    assert by_id["SF43773"].records == []
    # Bronze still landed for both — auditable record of "we asked".
    bronze_files = list((tmp_path / "bronze").rglob("*.parquet"))
    assert len(bronze_files) == 2
