"""Tests for the extract layer: bronze always lands; silver splits passed/failed."""

from datetime import date
from unittest.mock import MagicMock

from tests.conftest import banxico_payload, TEST_RUN_ID
from vmetrix.pipeline.bronze_storage import BronzeStorage
from vmetrix.pipeline.extract import extract_last, extract_range
from vmetrix.pipeline.silver_storage import SilverStorage


def test_extract_range_lands_bronze_and_silver_passed(tmp_path):
    api = MagicMock()
    api.get_values_between.return_value = banxico_payload(
        "SF43718", [("01/04/2026", "17.3"), ("02/04/2026", "17.4")]
    )
    bronze = BronzeStorage(root=tmp_path / "bronze")
    silver = SilverStorage(root=tmp_path / "silver")

    result = extract_range(api, bronze, silver, "SF43718",
                           date(2026, 4, 1), date(2026, 4, 2),
                           run_id=TEST_RUN_ID)

    assert result.endpoint == "values_between"
    assert result.bronze_path.exists()
    assert "bronze" in str(result.bronze_path)
    assert "status=" not in str(result.bronze_path)

    # Silver passed exists; failed does not.
    assert result.silver_passed_path is not None and result.silver_passed_path.exists()
    assert "silver" in str(result.silver_passed_path)
    assert "passed" in result.silver_passed_path.parts
    assert result.silver_failed_path is None
    assert result.n_failed == 0
    assert len(result.records) == 2


def test_extract_last_uses_last_value_endpoint(tmp_path):
    api = MagicMock()
    api.get_last_value.return_value = banxico_payload(
        "SF43718", [("25/04/2026", "17.5")]
    )
    bronze = BronzeStorage(root=tmp_path / "bronze")
    silver = SilverStorage(root=tmp_path / "silver")

    result = extract_last(api, bronze, silver, "SF43718", run_id=TEST_RUN_ID)

    api.get_last_value.assert_called_once_with(series="SF43718")
    assert result.endpoint == "last_value"
    assert "endpoint=last_value" in str(result.bronze_path)
    assert result.records[0]["VALUE"] == 17.5


def test_bronze_and_silver_share_same_run_id(tmp_path):
    api = MagicMock()
    api.get_last_value.return_value = banxico_payload("X", [("01/04/2026", "1.0")])
    bronze = BronzeStorage(root=tmp_path / "bronze")
    silver = SilverStorage(root=tmp_path / "silver")

    r = extract_last(api, bronze, silver, "X", run_id=TEST_RUN_ID)

    bronze_run_seg = next(p for p in r.bronze_path.parts if p.startswith("run="))
    silver_run_seg = next(p for p in r.silver_passed_path.parts if p.startswith("run="))
    assert bronze_run_seg == silver_run_seg == f"run={TEST_RUN_ID}"


def test_per_row_failure_lands_in_silver_failed_not_bronze(tmp_path):
    """A bad date format on one row → silver/failed has 1 row; bronze keeps full payload."""
    api = MagicMock()
    api.get_values_between.return_value = {
        "bmx": {"series": [{"idSerie": "SF43718", "datos": [
            {"fecha": "01/04/2026", "dato": "17.3"},  # ok
            {"fecha": "2026-04-02", "dato": "17.4"},  # ISO format → reject
            {"fecha": "03/04/2026", "dato": "17.5"},  # ok
        ]}]}
    }
    bronze = BronzeStorage(root=tmp_path / "bronze")
    silver = SilverStorage(root=tmp_path / "silver")

    r = extract_range(api, bronze, silver, "SF43718",
                      date(2026, 4, 1), date(2026, 4, 3),
                      run_id=TEST_RUN_ID)

    # Bronze: untouched, has the full original payload (3 datos).
    assert r.bronze_path.exists()
    payload = bronze.read(r.bronze_path)
    assert len(payload["bmx"]["series"][0]["datos"]) == 3

    # Silver passed: 2 rows.
    assert r.silver_passed_path is not None
    assert len(r.records) == 2

    # Silver failed: 1 row, with the offending raw date.
    assert r.silver_failed_path is not None
    import duckdb
    with duckdb.connect(":memory:") as conn:
        df = conn.execute(f"SELECT * FROM read_parquet('{r.silver_failed_path}')").df()
    assert len(df) == 1
    assert df.iloc[0]["fecha_raw"] == "2026-04-02"
    assert df.iloc[0]["error_type"] == "ValidationError"


def test_top_level_shape_error_writes_silver_failed(tmp_path):
    """Whole payload bad → no passed; one synthetic row in silver/failed."""
    api = MagicMock()
    api.get_last_value.return_value = {"not": "the right shape"}
    bronze = BronzeStorage(root=tmp_path / "bronze")
    silver = SilverStorage(root=tmp_path / "silver")

    r = extract_last(api, bronze, silver, "X", run_id=TEST_RUN_ID)

    assert r.bronze_path.exists()  # bronze always lands
    assert r.silver_passed_path is None
    assert r.silver_failed_path is not None
    assert r.n_failed == 1
