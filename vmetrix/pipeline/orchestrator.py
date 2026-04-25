"""End-to-end orchestrators for historical and daily loads.

Two public entry points:

    * :func:`historical_load` — backfill ``[start, end]`` for the
      configured security list. Used once on bootstrap.
    * :func:`daily_incremental` — daily run. Pulls the latest value
      for every security, with a special path for UDIMXN.SPOT.

Each call generates **one** ``run_id = uuid4()`` and propagates it
through every layer (RAW path, curated table, log lines). If a single
security's pipeline fails — Pydantic rejection, DuckDB constraint,
anything — the orchestrator:

    1. Marks the RAW parquet as rejected (moves it to ``status=rejected``
       and writes a sibling ``.error.json``).
    2. Logs a WARNING with the exception type and run_id.
    3. **Continues** with the remaining securities — one bad batch
       must not cost us the whole run.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Iterable
from uuid import UUID, uuid4

from vmetrix.banxico_api import BanxicoAPI, get_banxico_api
from vmetrix.database import LocalDb, get_database

from .bronze_storage import BronzeStorage
from .catalog import Security, resolve
from .extract import (
    ExtractResult,
    extract_batch_last,
    extract_batch_range,
    extract_last,
    extract_range,
)
from .load import upsert
from .parsing import parse_metadata_horizon
from .schema import apply_schema
from .silver_storage import SilverStorage
from .transform import normalize

logger = logging.getLogger(__name__)

# Default security list as per the interview brief.
DEFAULT_SECURITIES: list[str] = [
    "USDMXN.FIX",
    "UDIMXN.SPOT",
    "MXN.TPFB",
    "MXN.TIIE-1D",
]

UDIS_NAME = "UDIMXN.SPOT"

# UDIS daily strategy — metadata pre-flight + delta pull:
#   1. get_metadata(SP68257)  → cheap (~1 KB); learns the published horizon.
#   2. Compare horizon vs MAX(VALUE_DATE) in BANXICO_VALUES.
#   3. If horizon <= what we have → SKIP (no values_between call).
#      Else → fetch [latest_in_db - 5d, horizon].  +5d = correction buffer.
#   4. Cold start (no UDIS rows yet) → fall back to a wide
#      [today-60, today+45] window so the first run still catches the
#      current block without depending on metadata.
_UDIS_LOOKBACK_DAYS = 60          # cold-start lookback
_UDIS_LOOKAHEAD_DAYS = 45         # cold-start lookahead
_UDIS_CORRECTION_BUFFER_DAYS = 5  # past days re-fetched on each delta run


@dataclass(frozen=True)
class RunSummary:
    run_id: UUID
    securities: list[str]
    rows_upserted: int
    bronze_files: list[str] = field(default_factory=list)
    silver_passed_files: list[str] = field(default_factory=list)
    silver_failed_files: list[str] = field(default_factory=list)
    failed_securities: list[str] = field(default_factory=list)


def _today() -> date:
    return datetime.now(tz=timezone.utc).date()


def _normalize_and_load(
    sec: Security,
    extracted: ExtractResult,
    db: LocalDb,
    pipeline_name: str,
) -> int:
    """Curate the validated rows from silver/passed and upsert them.

    ``SOURCE_FILE`` points to ``silver/passed/...parquet`` — the
    parquet that *directly* fed the curated row. Bronze stays
    traceable via the same ``run_id``.
    """
    if not extracted.records:
        return 0
    source_file = (
        str(extracted.silver_passed_path)
        if extracted.silver_passed_path is not None
        else str(extracted.bronze_path)
    )
    df = normalize(
        extracted.records,
        security_name=sec.security_name,
        idserie=sec.idserie,
        source_endpoint=extracted.endpoint,
        source_file=source_file,
        run_id=extracted.run_id,
        pipeline_name=pipeline_name,
    )
    return upsert(df, db=db)


def _record_extracted(
    sec: Security,
    extracted: ExtractResult,
    db: LocalDb,
    state: dict,
    pipeline_name: str,
) -> None:
    """Per-security normalize+load + state tracking for an *already
    extracted* result. Used by the batched flow where the API call
    happened once for many securities."""
    try:
        rows = _normalize_and_load(sec, extracted, db, pipeline_name)
        state["rows"] += rows
        state["bronze_files"].append(str(extracted.bronze_path))
        if extracted.silver_passed_path is not None:
            state["silver_passed_files"].append(str(extracted.silver_passed_path))
        if extracted.silver_failed_path is not None:
            state["silver_failed_files"].append(str(extracted.silver_failed_path))
            logger.warning(
                "pipeline: security=%s had %d failed rows (silver/failed)",
                sec.security_name, extracted.n_failed,
            )
        if extracted.silver_passed_path is None and extracted.n_failed > 0:
            state["failed_securities"].append(sec.security_name)
    except Exception as exc:  # noqa: BLE001
        state["bronze_files"].append(str(extracted.bronze_path))
        state["failed_securities"].append(sec.security_name)
        logger.warning(
            "pipeline: security=%s failed during load (%s): %s",
            sec.security_name, type(exc).__name__, exc,
        )


def _mark_batch_failed(
    secs: list[Security], state: dict, exc: BaseException,
) -> None:
    """The batched API call itself failed → no security got data.
    Mark them all as failed and log once."""
    for sec in secs:
        state["failed_securities"].append(sec.security_name)
    logger.warning(
        "pipeline: batched call failed for securities=%s (%s): %s",
        [s.security_name for s in secs], type(exc).__name__, exc,
    )


def _process_one(
    sec: Security,
    extract_fn,
    db: LocalDb,
    state: dict,
    pipeline_name: str,
) -> None:
    """Run extract→transform→load for one security.

    Bronze is always landed by ``extract_fn`` (immutable, no status).
    Silver splits the validated outcome:

        * ``silver/passed/`` — rows that flowed into ``BANXICO_VALUES``.
        * ``silver/failed/`` — rows that Pydantic rejected, with
          ``error_type`` and ``error_message`` per row.

    A security is reported in ``failed_securities`` only when *every*
    row failed (no passed parquet, only failed). Partial success
    (some passed + some failed) is the normal happy-degraded case.
    """
    extracted: ExtractResult | None = None
    try:
        extracted = extract_fn()
        rows = _normalize_and_load(sec, extracted, db, pipeline_name)
        state["rows"] += rows
        state["bronze_files"].append(str(extracted.bronze_path))
        if extracted.silver_passed_path is not None:
            state["silver_passed_files"].append(str(extracted.silver_passed_path))
        if extracted.silver_failed_path is not None:
            state["silver_failed_files"].append(str(extracted.silver_failed_path))
            logger.warning(
                "pipeline: security=%s had %d failed rows (silver/failed)",
                sec.security_name, extracted.n_failed,
            )
        # No silver/passed AND there were failed rows → real failure.
        # No silver/passed AND no failures (n_failed=0) → benign no-op
        # (e.g. UDIS metadata pre-flight skipped because horizon hadn't
        # advanced).
        if extracted.silver_passed_path is None and extracted.n_failed > 0:
            state["failed_securities"].append(sec.security_name)
    except Exception as exc:  # noqa: BLE001
        # Network / HTTP / unexpected. Bronze may or may not have landed.
        if extracted is not None:
            state["bronze_files"].append(str(extracted.bronze_path))
        state["failed_securities"].append(sec.security_name)
        logger.warning(
            "pipeline: security=%s failed (%s): %s",
            sec.security_name, type(exc).__name__, exc,
        )


def _new_state() -> dict:
    return {
        "rows": 0,
        "bronze_files": [],
        "silver_passed_files": [],
        "silver_failed_files": [],
        "failed_securities": [],
    }


def _summary_from_state(run_id: UUID, secs: list[Security], state: dict) -> RunSummary:
    return RunSummary(
        run_id=run_id,
        securities=[s.security_name for s in secs],
        rows_upserted=state["rows"],
        bronze_files=state["bronze_files"],
        silver_passed_files=state["silver_passed_files"],
        silver_failed_files=state["silver_failed_files"],
        failed_securities=state["failed_securities"],
    )


def historical_load(
    start_date: date,
    end_date: date | None = None,
    securities: Iterable[str] | None = None,
    *,
    api: BanxicoAPI | None = None,
    db: LocalDb | None = None,
    bronze: BronzeStorage | None = None,
    silver: SilverStorage | None = None,
    run_id: UUID | None = None,
) -> RunSummary:
    """Backfill ``[start_date, end_date]`` for *securities*.

    ``end_date`` defaults to today (UTC). Re-running is safe: the load
    layer upserts on PK ``(SECURITY_NAME, VALUE_DATE)``.
    """
    end_date = end_date or _today()
    if end_date < start_date:
        raise ValueError(f"end_date {end_date} < start_date {start_date}")

    db = db or get_database()
    bronze = bronze or BronzeStorage()
    silver = silver or SilverStorage()
    api = api or get_banxico_api()
    run_id = run_id or uuid4()

    apply_schema(db)
    secs = resolve(list(securities or DEFAULT_SECURITIES), db=db)
    logger.info(
        "historical_load: run_id=%s window=[%s, %s] securities=%s",
        run_id, start_date, end_date, [s.security_name for s in secs],
    )

    state = _new_state()
    # All securities share the same window → 1 batched API call instead
    # of N. The split per-idSerie happens inside extract_batch_range.
    try:
        results = extract_batch_range(
            api, bronze, silver,
            [s.idserie for s in secs],
            start_date, end_date,
            run_id=run_id,
        )
    except Exception as exc:  # noqa: BLE001
        _mark_batch_failed(secs, state, exc)
    else:
        for sec, extracted in zip(secs, results):
            _record_extracted(sec, extracted, db, state, "historical_load")

    summary = _summary_from_state(run_id, secs, state)
    logger.info("historical_load done: %s", summary)
    return summary


def _latest_value_date(db: LocalDb, security_name: str) -> date | None:
    """Return MAX(VALUE_DATE) for *security_name* in BANXICO_VALUES, or None.

    Empty tables come back as ``NaT`` from pandas, not ``None`` — must
    check both.
    """
    import pandas as pd

    df = db.query(
        "SELECT MAX(VALUE_DATE) AS d FROM BANXICO_VALUES WHERE SECURITY_NAME = ?",
        params=[security_name],
    )
    if df.empty:
        return None
    val = df.iloc[0]["d"]
    if val is None or pd.isna(val):
        return None
    # DuckDB returns datetime64 → date.
    return val.date() if hasattr(val, "date") else val


def _skip_extract_result(
    bronze_path,
    idserie: str,
    run_id: UUID,
) -> ExtractResult:
    """An extract result that intentionally produced no rows (no-op skip).

    Differs from a *failure*: ``n_failed=0`` and no silver/failed file.
    The orchestrator treats this as healthy.
    """
    return ExtractResult(
        idserie=idserie,
        endpoint="metadata",
        bronze_path=bronze_path,
        silver_passed_path=None,
        silver_failed_path=None,
        records=[],
        n_failed=0,
        run_id=run_id,
    )


def _run_security_incremental_extract(
    sec: Security,
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    db: LocalDb,
    today: date,
    run_id: UUID,
) -> ExtractResult:
    """Pick the right extract strategy per security.

    For UDIS we use a metadata pre-flight: ``get_metadata`` returns the
    latest published horizon (``fechaFin``) for ~1 KB. We compare it
    with what we already have in the DB and only call the heavier
    ``get_values_between`` if there's actually new data. On most days
    (no new block published) the pipeline only spends one tiny
    metadata call for UDIS and goes home.
    """
    if sec.security_name == UDIS_NAME:
        return _udis_incremental_extract(sec, api, bronze, silver, db, today, run_id)
    return extract_last(api, bronze, silver, sec.idserie, run_id=run_id)


def _udis_incremental_extract(
    sec: Security,
    api: BanxicoAPI,
    bronze: BronzeStorage,
    silver: SilverStorage,
    db: LocalDb,
    today: date,
    run_id: UUID,
) -> ExtractResult:
    # 1) Metadata pre-flight (cheap). Land in bronze for traceability.
    meta_payload = api.get_metadata(sec.idserie)
    meta_path = bronze.write("metadata", sec.idserie, meta_payload, run_id=run_id)
    horizon = parse_metadata_horizon(meta_payload)

    if horizon is None:
        # Metadata returned something we couldn't parse — fall back to
        # the safe wide window so we never silently miss data.
        logger.warning(
            "incremental[UDIS]: could not parse fechaFin; falling back to wide window",
        )
        start = today - timedelta(days=_UDIS_LOOKBACK_DAYS)
        end = today + timedelta(days=_UDIS_LOOKAHEAD_DAYS)
        return extract_range(api, bronze, silver, sec.idserie, start, end, run_id=run_id)

    # 2) What's in the DB?
    latest_in_db = _latest_value_date(db, sec.security_name)

    # 3) Decide.
    if latest_in_db is None:
        # Cold start — DB has no UDIS rows yet. Use the wide window so
        # the first daily-incremental run after a fresh DB still catches
        # the current block.
        logger.info(
            "incremental[UDIS]: cold start, wide window [today-%dd, today+%dd]",
            _UDIS_LOOKBACK_DAYS, _UDIS_LOOKAHEAD_DAYS,
        )
        start = today - timedelta(days=_UDIS_LOOKBACK_DAYS)
        end = today + timedelta(days=_UDIS_LOOKAHEAD_DAYS)
        return extract_range(api, bronze, silver, sec.idserie, start, end, run_id=run_id)

    if horizon <= latest_in_db:
        # No new block published — skip the heavy call entirely.
        logger.info(
            "incremental[UDIS]: horizon=%s <= db_max=%s, no-op (skipped values_between)",
            horizon, latest_in_db,
        )
        return _skip_extract_result(meta_path, sec.idserie, run_id)

    # Delta pull: the gap + small lookback for corrections.
    start = latest_in_db - timedelta(days=_UDIS_CORRECTION_BUFFER_DAYS)
    end = horizon
    logger.info(
        "incremental[UDIS]: delta pull [%s, %s] (db_max=%s, horizon=%s)",
        start, end, latest_in_db, horizon,
    )
    return extract_range(api, bronze, silver, sec.idserie, start, end, run_id=run_id)


def daily_incremental(
    value_date: date | None = None,
    securities: Iterable[str] | None = None,
    *,
    api: BanxicoAPI | None = None,
    db: LocalDb | None = None,
    bronze: BronzeStorage | None = None,
    silver: SilverStorage | None = None,
    run_id: UUID | None = None,
) -> RunSummary:
    """Run the daily increment for *value_date* (defaults to today)."""
    value_date = value_date or _today()
    db = db or get_database()
    bronze = bronze or BronzeStorage()
    silver = silver or SilverStorage()
    api = api or get_banxico_api()
    run_id = run_id or uuid4()

    apply_schema(db)
    secs = resolve(list(securities or DEFAULT_SECURITIES), db=db)
    logger.info(
        "daily_incremental: run_id=%s value_date=%s securities=%s",
        run_id, value_date, [s.security_name for s in secs],
    )

    state = _new_state()
    udis_secs = [s for s in secs if s.security_name == UDIS_NAME]
    other_secs = [s for s in secs if s.security_name != UDIS_NAME]

    # Non-UDIS go through one batched ``get_last_value`` call.
    if other_secs:
        try:
            results = extract_batch_last(
                api, bronze, silver,
                [s.idserie for s in other_secs],
                run_id=run_id,
            )
        except Exception as exc:  # noqa: BLE001
            _mark_batch_failed(other_secs, state, exc)
        else:
            for sec, extracted in zip(other_secs, results):
                _record_extracted(sec, extracted, db, state, "daily_incremental")

    # UDIS keeps its own metadata-preflight path (different endpoint).
    for sec in udis_secs:
        _process_one(
            sec,
            lambda s=sec: _run_security_incremental_extract(
                s, api, bronze, silver, db, value_date, run_id,
            ),
            db, state,
            pipeline_name="daily_incremental",
        )

    summary = _summary_from_state(run_id, secs, state)
    logger.info("daily_incremental done: %s", summary)
    return summary
