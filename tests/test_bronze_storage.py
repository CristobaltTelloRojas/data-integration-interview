"""Tests for BronzeStorage — immutable raw landing.

Bronze invariants:
    * Every write creates a new file. Never overwrites.
    * No status=ok / status=rejected — bronze does not carry validation outcome.
    * Files are addressable by run_id and partition keys.
"""

from datetime import datetime, timezone
from uuid import UUID, uuid4

from vmetrix.pipeline.bronze_storage import BronzeStorage


_RUN = UUID("11111111-1111-1111-1111-111111111111")


def test_write_creates_partitioned_path_without_status(tmp_path):
    bronze = BronzeStorage(root=tmp_path / "bronze")
    payload = {"bmx": {"series": [{"idSerie": "SF43718", "datos": []}]}}
    fixed_now = datetime(2026, 4, 25, 12, 30, 0, tzinfo=timezone.utc)

    out = bronze.write("values_between", "SF43718", payload, run_id=_RUN, now=fixed_now)

    parts = out.relative_to(tmp_path / "bronze").parts
    assert parts[0] == "endpoint=values_between"
    assert parts[1] == "idserie=SF43718"
    assert parts[2] == "ingest_date=2026-04-25"
    assert parts[3] == f"run={_RUN}"
    # Crucially: no status=ok|rejected segment in the path.
    assert all("status=" not in p for p in parts)


def test_write_then_read_round_trips(tmp_path):
    bronze = BronzeStorage(root=tmp_path / "bronze")
    payload = {"bmx": {"series": [{"idSerie": "X", "datos": [
        {"fecha": "01/04/2026", "dato": "1.0"}
    ]}]}}
    path = bronze.write("last_value", "X", payload, run_id=_RUN)
    assert bronze.read(path) == payload


def test_five_runs_same_day_produce_five_run_dirs(tmp_path):
    bronze = BronzeStorage(root=tmp_path / "bronze")
    runs = [uuid4() for _ in range(5)]
    paths = [
        bronze.write("last_value", "SF43718", {"i": i}, run_id=r,
                     now=datetime(2026, 4, 25, 10, 0, 0, tzinfo=timezone.utc))
        for i, r in enumerate(runs)
    ]
    run_dirs = {p.parent for p in paths}
    assert len(run_dirs) == 5


def test_bronze_has_no_reject_method(tmp_path):
    """Bronze MUST not expose any move/reject API — that belongs in silver."""
    bronze = BronzeStorage(root=tmp_path / "bronze")
    assert not hasattr(bronze, "reject")
