"""Extract layer: bronze → per-row validation → silver.

The flow per security:

    1. Hit the API (``get_values_between`` / ``get_last_value``).
    2. Land the **bronze** parquet — immutable, no status. Done.
    3. Validate each ``dato`` individually with Pydantic.
    4. Write **silver/passed.parquet** with the curated rows ready
       for ``BANXICO_VALUES`` (always, when there is at least one
       valid row).
    5. Write **silver/failed.parquet** with one row per Pydantic
       reject (only if there are rejects).

Bronze is never mutated by this layer. If the whole payload is
unparseable, silver/failed gets one synthetic row recording the
top-level shape error; bronze stays untouched.

**Batched extracts** (``extract_batch_*``) make a single HTTP call
for N series (Banxico SIE accepts up to ~20 IDs comma-separated) and
then split the response per ``idSerie`` *before* writing bronze, so
each security still owns its own bronze parquet — the partition
contract stays "one parquet = one security's view".
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any
from uuid import UUID

from vmetrix.banxico_api import BanxicoAPI

from .bronze_storage import BronzeStorage
from .parsing import validate_records
from .silver_storage import SilverStorage

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ExtractResult:
    idserie: str
    endpoint: str
    bronze_path: Path
    silver_passed_path: Path | None
    silver_failed_path: Path | None
    records: list[dict[str, Any]]
    n_failed: int
    run_id: UUID


def _land_and_validate(
    bronze: BronzeStorage,
    silver: SilverStorage,
    endpoint: str,
    idserie: str,
    payload: dict[str, Any],
    run_id: UUID,
    extra_suffix: str = "",
) -> ExtractResult:
    # --- 1) Bronze: always lands, immutable ---
    bronze_path = bronze.write(
        endpoint, idserie, payload, run_id=run_id, extra_suffix=extra_suffix
    )

    # --- 2) Per-row validation (Pydantic) ---
    outcome = validate_records(payload)

    # --- 3) Silver: passed (always when non-empty) + failed (only if any) ---
    import pandas as pd
    passed_path: Path | None = None
    if outcome.passed:
        df_passed = pd.DataFrame(outcome.passed)
        passed_path = silver.write_passed(
            df_passed,
            endpoint=endpoint,
            idserie=idserie,
            run_id=run_id,
            extra_suffix=extra_suffix,
        )

    failed_path = silver.write_failed(
        outcome.failed,
        endpoint=endpoint,
        idserie=idserie,
        run_id=run_id,
        extra_suffix=extra_suffix,
    )

    logger.info(
        "extract: endpoint=%s idserie=%s run=%s bronze=%s passed=%d failed=%d",
        endpoint, idserie, run_id, bronze_path.name,
        len(outcome.passed), len(outcome.failed),
    )

    return ExtractResult(
        idserie=idserie,
        endpoint=endpoint,
        bronze_path=bronze_path,
        silver_passed_path=passed_path,
        silver_failed_path=failed_path,
        records=outcome.passed,
        n_failed=len(outcome.failed),
        run_id=run_id,
    )


def extract_range(
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    idserie: str,
    start_date: date,
    end_date: date,
    *,
    run_id: UUID,
) -> ExtractResult:
    """Pull ``[start_date, end_date]`` for *idserie*; land bronze + silver."""
    payload = api.get_values_between(
        series=idserie,
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    suffix = f"{start_date.isoformat()}_{end_date.isoformat()}"
    return _land_and_validate(
        bronze, silver, "values_between", idserie, payload, run_id, extra_suffix=suffix,
    )


def extract_last(
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    idserie: str,
    *,
    run_id: UUID,
) -> ExtractResult:
    """Pull the most recent published value(s) for *idserie*."""
    payload = api.get_last_value(series=idserie)
    return _land_and_validate(
        bronze, silver, "last_value", idserie, payload, run_id,
    )


def _split_per_series(
    payload: dict[str, Any], requested: list[str],
) -> dict[str, dict[str, Any]]:
    """Split a multi-series Banxico response into one payload per idSerie.

    Each per-series payload preserves the same envelope shape so that
    parsers and downstream consumers don't need to know that the
    upstream call was batched::

        {"bmx": {"series": [<just_this_series>]}}

    Series in *requested* but missing from the response get an empty
    payload (zero ``datos``) so the caller can still emit a per-series
    bronze parquet recording "we asked, the API said nothing". That
    keeps the audit trail consistent with the non-batched extracts.
    """
    by_id: dict[str, dict[str, Any]] = {}
    for serie in payload.get("bmx", {}).get("series", []):
        sid = serie.get("idSerie")
        if sid is None:
            continue
        by_id[sid] = {"bmx": {"series": [serie]}}

    out: dict[str, dict[str, Any]] = {}
    for sid in requested:
        if sid in by_id:
            out[sid] = by_id[sid]
        else:
            out[sid] = {"bmx": {"series": [{"idSerie": sid, "datos": []}]}}
            logger.warning(
                "extract: batched call did not return any data for %s", sid,
            )
    return out


def _batched_join(idseries: list[str]) -> str:
    if not idseries:
        raise ValueError("idseries must be non-empty")
    return ",".join(idseries)


def extract_batch_range(
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    idseries: list[str],
    start_date: date,
    end_date: date,
    *,
    run_id: UUID,
) -> list[ExtractResult]:
    """Pull ``[start_date, end_date]`` for *all* idseries in **one** API call.

    Returns one ``ExtractResult`` per requested idSerie, in the same
    order as *idseries*, so callers can ``zip(secs, results)``.
    """
    payload = api.get_values_between(
        series=_batched_join(idseries),
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    suffix = f"{start_date.isoformat()}_{end_date.isoformat()}"
    per_series = _split_per_series(payload, idseries)
    logger.info(
        "extract[batch]: endpoint=values_between run=%s n_series=%d",
        run_id, len(idseries),
    )
    return [
        _land_and_validate(
            bronze, silver, "values_between", sid, per_series[sid], run_id,
            extra_suffix=suffix,
        )
        for sid in idseries
    ]


def extract_batch_last(
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    idseries: list[str],
    *,
    run_id: UUID,
) -> list[ExtractResult]:
    """Pull the most recent value for *all* idseries in **one** API call.

    Returns one ``ExtractResult`` per requested idSerie, in the same
    order as *idseries*.
    """
    payload = api.get_last_value(series=_batched_join(idseries))
    per_series = _split_per_series(payload, idseries)
    logger.info(
        "extract[batch]: endpoint=last_value run=%s n_series=%d",
        run_id, len(idseries),
    )
    return [
        _land_and_validate(
            bronze, silver, "last_value", sid, per_series[sid], run_id,
        )
        for sid in idseries
    ]
