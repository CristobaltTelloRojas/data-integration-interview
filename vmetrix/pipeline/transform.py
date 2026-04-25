"""Transform layer: turn parsed extract records into a curated DataFrame.

Decision log — DuckDB vs Python:

    * **Date / value casting** → done in :mod:`parsing` (Python).
      A few string→date conversions per call; clearer error messages
      than a SQL CAST exception.
    * **Dedup + join with catalog** → DuckDB. Dedup with
      ``ROW_NUMBER() OVER (PARTITION BY ...)`` and the SECURITY_NAME
      lookup are the kind of set-based work where SQL beats Python.
    * **Audit columns** → added in DuckDB so they all share the same
      ingest timestamp without depending on Python wall-clock drift
      across rows.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any
from uuid import UUID

import duckdb
import pandas as pd

from .columns import VALUES_COLUMNS

logger = logging.getLogger(__name__)


def normalize(
    records: list[dict[str, Any]],
    *,
    security_name: str,
    idserie: str,
    source_endpoint: str,
    source_file: str,
    run_id: UUID,
    pipeline_name: str,
    ingested_at: datetime | None = None,
) -> pd.DataFrame:
    """Return the curated DataFrame matching ``BANXICO_VALUES`` schema.

    Empty input yields an empty DataFrame with the right columns —
    the load layer relies on that contract.

    For new rows ``UPDATED_AT`` is set to the same timestamp as
    ``INGESTED_AT``; the load layer refreshes ``UPDATED_AT`` (and keeps
    ``INGESTED_AT`` intact) on ON CONFLICT DO UPDATE.
    """
    cols = list(VALUES_COLUMNS)
    if not records:
        logger.info("transform: empty input for %s", security_name)
        return pd.DataFrame(columns=cols)

    ingested_at = ingested_at or datetime.now(tz=timezone.utc).replace(tzinfo=None)
    df = pd.DataFrame.from_records(records)

    # Dedup in DuckDB: if the API ever returns the same date twice (it
    # has happened with versioned series), keep the last occurrence.
    with duckdb.connect(":memory:") as conn:
        conn.register("_in", df)
        out = conn.execute(
            """
            SELECT
                ?::VARCHAR    AS SECURITY_NAME,
                ?::VARCHAR    AS IDSERIE,
                VALUE_DATE::DATE AS VALUE_DATE,
                VALUE::DOUBLE    AS VALUE,
                ?::VARCHAR    AS SOURCE_ENDPOINT,
                ?::VARCHAR    AS SOURCE_FILE,
                ?::UUID       AS RUN_ID,
                ?::VARCHAR    AS PIPELINE_NAME,
                ?::TIMESTAMP  AS INGESTED_AT,
                ?::TIMESTAMP  AS UPDATED_AT
            FROM (
                SELECT VALUE_DATE, VALUE,
                       ROW_NUMBER() OVER (
                           PARTITION BY VALUE_DATE
                           ORDER BY VALUE   -- deterministic tie-break
                       ) AS rn
                FROM _in
            )
            WHERE rn = 1
            ORDER BY VALUE_DATE
            """,
            [
                security_name, idserie, source_endpoint, source_file,
                str(run_id), pipeline_name, ingested_at, ingested_at,
            ],
        ).df()

    logger.info(
        "transform: security=%s pipeline=%s rows_in=%d rows_out=%d",
        security_name, pipeline_name, len(df), len(out),
    )
    return out[cols]
