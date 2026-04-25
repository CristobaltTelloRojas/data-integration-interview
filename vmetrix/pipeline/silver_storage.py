"""Silver layer: validated records, split by validation outcome.

Layout — *same* ``run=<uuid>`` and partition keys as bronze, so a row in
silver is always traceable back to a single bronze parquet::

    s3_datalake/banxico/silver/
      endpoint=<values_between|last_value>/
        idserie=<SF43718>/
          ingest_date=YYYY-MM-DD/
            run=<uuid4>/
              passed/
                <UTC-timestamp>__<extra>.parquet   ← curated rows ready
                                                     for BANXICO_VALUES
              failed/
                <UTC-timestamp>__<extra>.parquet   ← one row per record
                                                     that failed Pydantic,
                                                     with error_type +
                                                     error_message + the
                                                     raw fecha/dato

**Por qué silver tiene el split (y bronze no):** la información "este
dato pasó la validación" es **derivada** del bronze. Si mañana el
parser cambia, re-correr sobre el bronze produce un silver distinto;
el bronze no se entera. Mezclar el outcome con el raw rompe esa
separación.

``passed.parquet`` se escribe **siempre** que haya al menos una fila
válida. ``failed.parquet`` solo si hay rechazos — ningún archivo
vacío en el lake.
"""

from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from uuid import UUID

import pandas as pd

from .lake_storage import LakeStorage

logger = logging.getLogger(__name__)

_DEFAULT_ROOT = Path(__file__).resolve().parents[2] / "s3_datalake" / "banxico" / "silver"

PASSED_SUBDIR = "passed"
FAILED_SUBDIR = "failed"


class SilverStorage(LakeStorage):
    """Validated landing zone, split by passed/failed outcome."""

    def __init__(self, root: str | Path | None = None):
        super().__init__(root or _DEFAULT_ROOT)

    def _resolve_outcome_path(
        self,
        outcome: str,
        endpoint: str,
        idserie: str,
        run_id: UUID,
        extra_suffix: str,
        now: datetime | None,
    ) -> tuple[Path, datetime]:
        """Build the destination path for a given validation outcome."""
        now = now or self._now_utc()
        partition = self._partition(
            endpoint, idserie, self._ingest_date(now), run_id, outcome,
        )
        partition.mkdir(parents=True, exist_ok=True)
        return partition / self._filename(now, extra_suffix), now

    def write_passed(
        self,
        df: pd.DataFrame,
        *,
        endpoint: str,
        idserie: str,
        run_id: UUID,
        extra_suffix: str = "",
        now: datetime | None = None,
    ) -> Path:
        """Persist validated rows ready for ``BANXICO_VALUES``."""
        out, _ = self._resolve_outcome_path(
            PASSED_SUBDIR, endpoint, idserie, run_id, extra_suffix, now,
        )
        self._write_parquet(df, out)
        logger.info(
            "silver/passed: endpoint=%s idserie=%s run=%s rows=%d -> %s",
            endpoint, idserie, run_id, len(df), out,
        )
        return out

    def write_failed(
        self,
        failed_rows: list[dict],
        *,
        endpoint: str,
        idserie: str,
        run_id: UUID,
        extra_suffix: str = "",
        now: datetime | None = None,
    ) -> Path | None:
        """Persist rows that failed Pydantic validation, one parquet row per fail.

        Returns ``None`` if *failed_rows* is empty (no empty files in the lake).
        Each row carries::

            idserie, fecha_raw, dato_raw, error_type, error_message, run_id, captured_at
        """
        if not failed_rows:
            return None

        out, ts = self._resolve_outcome_path(
            FAILED_SUBDIR, endpoint, idserie, run_id, extra_suffix, now,
        )
        df = pd.DataFrame(failed_rows)
        df["run_id"] = str(run_id)
        df["captured_at"] = pd.Timestamp(ts.replace(tzinfo=None))
        self._write_parquet(df, out)
        logger.warning(
            "silver/failed: endpoint=%s idserie=%s run=%s rows=%d -> %s",
            endpoint, idserie, run_id, len(df), out,
        )
        return out
