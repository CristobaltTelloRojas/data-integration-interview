"""Tests for SilverStorage — passed.parquet + failed.parquet, same run_id as bronze."""

from datetime import datetime, timezone
from uuid import UUID

import duckdb
import pandas as pd

from vmetrix.pipeline.silver_storage import (
    PASSED_SUBDIR,
    FAILED_SUBDIR,
    SilverStorage,
)


_RUN = UUID("22222222-2222-2222-2222-222222222222")


def test_write_passed_creates_passed_parquet(tmp_path):
    silver = SilverStorage(root=tmp_path / "silver")
    df = pd.DataFrame([
        {"IDSERIE": "SF43718", "VALUE_DATE": "2026-04-01", "VALUE": 17.3},
    ])

    out = silver.write_passed(
        df, endpoint="values_between", idserie="SF43718", run_id=_RUN,
        now=datetime(2026, 4, 25, tzinfo=timezone.utc),
    )

    assert out.exists()
    assert PASSED_SUBDIR in out.parts
    assert f"run={_RUN}" in out.parts


def test_write_failed_returns_none_when_empty(tmp_path):
    silver = SilverStorage(root=tmp_path / "silver")
    out = silver.write_failed(
        [], endpoint="values_between", idserie="SF43718", run_id=_RUN,
    )
    assert out is None
    # And no empty file should have been created in failed/.
    assert not list((tmp_path / "silver").rglob(f"{FAILED_SUBDIR}/*"))


def test_write_failed_persists_one_row_per_reject(tmp_path):
    silver = SilverStorage(root=tmp_path / "silver")
    failed = [
        {"idserie": "SF43718", "fecha_raw": "2026-04-01", "dato_raw": "abc",
         "error_type": "ValidationError", "error_message": "bad dato"},
        {"idserie": "SF43718", "fecha_raw": "bad-date", "dato_raw": "1.0",
         "error_type": "ValidationError", "error_message": "bad fecha"},
    ]

    out = silver.write_failed(
        failed, endpoint="values_between", idserie="SF43718", run_id=_RUN,
        now=datetime(2026, 4, 25, tzinfo=timezone.utc),
    )

    assert out is not None and out.exists()
    assert FAILED_SUBDIR in out.parts

    with duckdb.connect(":memory:") as conn:
        df = conn.execute(f"SELECT * FROM read_parquet('{out}')").df()
    assert len(df) == 2
    assert set(df.columns) >= {
        "idserie", "fecha_raw", "dato_raw",
        "error_type", "error_message", "run_id", "captured_at",
    }
    assert df["run_id"].unique().tolist() == [str(_RUN)]


def test_passed_and_failed_share_same_run_dir(tmp_path):
    silver = SilverStorage(root=tmp_path / "silver")
    p = silver.write_passed(
        pd.DataFrame([{"IDSERIE": "X", "VALUE_DATE": "2026-04-01", "VALUE": 1.0}]),
        endpoint="last_value", idserie="X", run_id=_RUN,
    )
    f = silver.write_failed(
        [{"idserie": "X", "fecha_raw": "x", "dato_raw": "x",
          "error_type": "E", "error_message": "m"}],
        endpoint="last_value", idserie="X", run_id=_RUN,
    )
    # passed and failed live as siblings under the SAME run= folder.
    assert p.parent.parent == f.parent.parent
    assert p.parent.name == PASSED_SUBDIR
    assert f.parent.name == FAILED_SUBDIR
