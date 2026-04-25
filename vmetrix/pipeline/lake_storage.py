"""Shared layout + parquet I/O for the bronze/silver lake layers.

Both ``BronzeStorage`` and ``SilverStorage`` partition by the same
keys (``endpoint``, ``idserie``, ``ingest_date``, ``run_id``) and
write parquet files with the same naming pattern
(``YYYYmmddTHHMMSSffZ[__suffix].parquet``, ZSTD-compressed).

Centralising that here:

    * One source of truth for the lake layout — moving a partition
      key (e.g. adding ``year=YYYY``) becomes a single edit.
    * One place where the parquet write is configured — compression,
      timestamp format, suffix convention.

Subclasses only declare the *layer-specific* default root and any
extra path segment they need (``passed`` / ``failed`` for silver).
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID

import duckdb
import pandas as pd


class LakeStorage:
    """Base class for the bronze and silver landing zones."""

    def __init__(self, root: str | Path):
        self._root = Path(root)
        self._root.mkdir(parents=True, exist_ok=True)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(root={self._root})"

    @property
    def root(self) -> Path:
        return self._root

    def _partition(
        self,
        endpoint: str,
        idserie: str,
        ingest_date: str,
        run_id: UUID,
        *extra: str,
    ) -> Path:
        """Resolve the partition directory; ``extra`` adds trailing segments
        (used by silver to append ``passed`` / ``failed``)."""
        base = (
            self._root
            / f"endpoint={endpoint}"
            / f"idserie={idserie}"
            / f"ingest_date={ingest_date}"
            / f"run={run_id}"
        )
        for seg in extra:
            base = base / seg
        return base

    @staticmethod
    def _now_utc() -> datetime:
        return datetime.now(tz=timezone.utc)

    @staticmethod
    def _ingest_date(now: datetime) -> str:
        return now.strftime("%Y-%m-%d")

    @staticmethod
    def _filename(now: datetime, extra_suffix: str = "") -> str:
        ts = now.strftime("%Y%m%dT%H%M%S%fZ")
        suffix = f"__{extra_suffix}" if extra_suffix else ""
        return f"{ts}{suffix}.parquet"

    def _write_parquet(self, df: pd.DataFrame, out: Path) -> None:
        """Materialise *df* at *out* via DuckDB COPY (ZSTD parquet)."""
        with duckdb.connect(":memory:") as conn:
            conn.register("_df", df)
            try:
                conn.execute(
                    f"COPY _df TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)"
                )
            finally:
                conn.unregister("_df")
