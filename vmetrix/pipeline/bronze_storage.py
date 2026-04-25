"""Bronze layer: immutable raw landing of every API response.

Layout::

    s3_datalake/banxico/bronze/
      endpoint=<values_between|last_value>/
        idserie=<SF43718>/
          ingest_date=YYYY-MM-DD/
            run=<uuid4>/
              <UTC-timestamp>__<extra>.parquet

**Invariantes del bronze:**
    * Lo que entra, queda. Nunca se mueve, nunca se borra, nunca se
      re-escribe el mismo archivo.
    * No hay ``status=ok|rejected`` — esa es señal de validación, vive
      en silver. Bronze es la verdad histórica de lo que dijo la API.
    * Un parser que cambia mañana se puede re-correr sobre todo el
      bronze sin tocar la API.

Si el payload no se puede parsear downstream, **el silver layer**
escribe un ``failed.parquet`` con la razón; bronze no se entera.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
import pandas as pd

from .lake_storage import LakeStorage

logger = logging.getLogger(__name__)

_DEFAULT_ROOT = Path(__file__).resolve().parents[2] / "s3_datalake" / "banxico" / "bronze"


class BronzeStorage(LakeStorage):
    """Immutable raw landing zone."""

    def __init__(self, root: str | Path | None = None):
        super().__init__(root or _DEFAULT_ROOT)

    def write(
        self,
        endpoint: str,
        idserie: str,
        payload: dict[str, Any],
        *,
        run_id: UUID,
        extra_suffix: str = "",
        now: datetime | None = None,
    ) -> Path:
        """Land *payload* in bronze; return the parquet path. Never overwrites."""
        now = now or self._now_utc()
        partition = self._partition(endpoint, idserie, self._ingest_date(now), run_id)
        partition.mkdir(parents=True, exist_ok=True)
        out = partition / self._filename(now, extra_suffix)

        df = pd.DataFrame([{
            "endpoint": endpoint,
            "idserie": idserie,
            "run_id": str(run_id),
            "fetched_at": pd.Timestamp(now.replace(tzinfo=None)),
            "payload_json": json.dumps(payload, ensure_ascii=False),
        }])

        self._write_parquet(df, out)
        logger.info(
            "bronze: endpoint=%s idserie=%s run=%s -> %s (bytes=%d)",
            endpoint, idserie, run_id, out, out.stat().st_size,
        )
        return out

    def read(self, path: str | Path) -> dict[str, Any]:
        """Re-hydrate a stored response by parquet path."""
        with duckdb.connect(":memory:") as conn:
            row = conn.execute(
                "SELECT payload_json FROM read_parquet(?)", [str(path)]
            ).fetchone()
        if not row:
            raise FileNotFoundError(path)
        return json.loads(row[0])
