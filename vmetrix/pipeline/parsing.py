"""Parsing helpers for Banxico SIE responses.

The Banxico API returns dates as ``DD/MM/YYYY`` strings and values as
strings (sometimes ``"N/E"`` for "no existe"). We use **Pydantic** to:

    * Document the expected shape of the API response in code.
    * Fail loudly with a precise field path (e.g.
      ``bmx.series[0].datos[3].fecha``) if Banxico ever changes the
      schema — instead of a deep ``KeyError`` 50 lines downstream.
    * Centralize the type coercion (``DD/MM/YYYY`` → ``date``,
      ``"N/E"`` → ``None``) in field validators.

The helpers :func:`parse_banxico_date` / :func:`parse_banxico_value`
remain exported for unit-tests and any caller that needs to parse a
single field outside the response context.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Iterable

from pydantic import BaseModel, ConfigDict, Field, field_validator

logger = logging.getLogger(__name__)


# Sentinel values Banxico uses for "no value yet"
_MISSING_TOKENS = {"N/E", "ND", "", None}


@dataclass(frozen=True)
class SeriesPoint:
    """A single (idserie, value_date, value) record."""

    idserie: str
    value_date: date
    value: float


# ---------------------------------------------------------------------------
# Public single-field helpers (kept for callers / tests)
# ---------------------------------------------------------------------------

def parse_banxico_date(s: str) -> date:
    """Parse ``DD/MM/YYYY`` → :class:`datetime.date`."""
    return datetime.strptime(s, "%d/%m/%Y").date()


def parse_banxico_value(s: str | None) -> float | None:
    """Parse a Banxico value string into ``float`` or ``None`` if missing."""
    if s in _MISSING_TOKENS:
        return None
    return float(s)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Pydantic models — the API contract
# ---------------------------------------------------------------------------

class BanxicoDato(BaseModel):
    """One ``{"fecha": "DD/MM/YYYY", "dato": "<num>|N/E"}`` entry."""

    model_config = ConfigDict(frozen=True)

    fecha: date
    dato: float | None  # None ⇔ Banxico returned "N/E" / "ND" / ""

    @field_validator("fecha", mode="before")
    @classmethod
    def _coerce_fecha(cls, v: Any) -> Any:
        if isinstance(v, date):
            return v
        return parse_banxico_date(v)

    @field_validator("dato", mode="before")
    @classmethod
    def _coerce_dato(cls, v: Any) -> Any:
        if isinstance(v, (int, float)):
            return v
        return parse_banxico_value(v)


class BanxicoSerie(BaseModel):
    """One series in the response. ``datos`` is empty for the metadata endpoint."""

    model_config = ConfigDict(frozen=True)

    idSerie: str = Field(min_length=1)
    titulo: str | None = None
    datos: list[BanxicoDato] = Field(default_factory=list)


class BanxicoBmx(BaseModel):
    series: list[BanxicoSerie]


class BanxicoResponse(BaseModel):
    """Top-level Banxico response — wrapper around ``bmx.series``."""

    bmx: BanxicoBmx

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "BanxicoResponse":
        """Validate a raw dict (typically from ``response.json()``)."""
        return cls.model_validate(payload)


# ---------------------------------------------------------------------------
# Iteration helpers — work on the validated model
# ---------------------------------------------------------------------------

def iter_series_points(payload: dict[str, Any]) -> Iterable[SeriesPoint]:
    """Yield :class:`SeriesPoint` records from a validated Banxico payload.

    Skips data points whose value is missing (``N/E``).
    """
    response = BanxicoResponse.from_payload(payload)
    for serie in response.bmx.series:
        for d in serie.datos:
            if d.dato is None:
                continue
            yield SeriesPoint(idserie=serie.idSerie, value_date=d.fecha, value=d.dato)


def to_records(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten a Banxico response into a list of dict records."""
    return [
        {"IDSERIE": p.idserie, "VALUE_DATE": p.value_date, "VALUE": p.value}
        for p in iter_series_points(payload)
    ]


def parse_metadata_horizon(payload: dict[str, Any]) -> date | None:
    """Extract ``fechaFin`` from a ``get_metadata`` response.

    For UDIS this is the date of the *latest published horizon* — the
    furthest day for which Banxico has emitted a value. Used by the
    orchestrator to decide whether to fetch new UDIS data at all.

    Returns ``None`` if the field is missing or the payload is malformed
    — the caller then falls back to its safe default (e.g. wide window).
    """
    if not isinstance(payload, dict):
        return None
    series = (payload.get("bmx") or {}).get("series") or []
    if not series:
        return None
    horizon_str = series[0].get("fechaFin")
    if not horizon_str:
        return None
    try:
        return parse_banxico_date(horizon_str)
    except (ValueError, TypeError):
        return None


# ---------------------------------------------------------------------------
# Per-row validation for the silver layer
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ValidationOutcome:
    """Result of validating a Banxico payload row-by-row.

    Attributes:
        passed:  curated dict records ready to feed ``BANXICO_VALUES``.
        failed:  one entry per ``dato`` that Pydantic rejected,
                 carrying the raw ``fecha`` and ``dato`` plus the error
                 type/message — ready to be written to ``silver/failed/``.
    """

    passed: list[dict[str, Any]]
    failed: list[dict[str, Any]]


def validate_records(payload: dict[str, Any]) -> ValidationOutcome:
    """Validate each ``dato`` individually — partial pass is allowed.

    Strategy:

      1. **Top-level shape**: a manual check (``payload`` is a dict,
         ``bmx.series`` is a list). We deliberately do NOT route the
         whole payload through ``BanxicoResponse`` here, because that
         would short-circuit on the first bad ``dato`` and cost us
         per-row granularity. The full Pydantic model is exposed for
         callers that *do* want fail-fast behavior
         (:meth:`BanxicoResponse.from_payload`).

      2. **Per-row**: every ``{fecha, dato}`` runs through
         :class:`BanxicoDato`. Good rows → ``passed``. Bad rows →
         ``failed`` with raw values + validation error.

    On a top-level shape error we record one synthetic failed row with
    ``idserie="<unknown>"`` and bail. Bronze still has the original
    payload for offline triage.
    """
    from pydantic import ValidationError

    passed: list[dict[str, Any]] = []
    failed: list[dict[str, Any]] = []

    if not isinstance(payload, dict):
        failed.append({
            "idserie": "<unknown>", "fecha_raw": None, "dato_raw": None,
            "error_type": "PayloadShapeError",
            "error_message": f"payload is {type(payload).__name__}, expected dict",
        })
        return ValidationOutcome(passed=passed, failed=failed)

    bmx = payload.get("bmx")
    if not isinstance(bmx, dict):
        failed.append({
            "idserie": "<unknown>", "fecha_raw": None, "dato_raw": None,
            "error_type": "PayloadShapeError",
            "error_message": "missing 'bmx' object in payload",
        })
        return ValidationOutcome(passed=passed, failed=failed)

    series_list = bmx.get("series")
    if not isinstance(series_list, list):
        failed.append({
            "idserie": "<unknown>", "fecha_raw": None, "dato_raw": None,
            "error_type": "PayloadShapeError",
            "error_message": "'bmx.series' is not a list",
        })
        return ValidationOutcome(passed=passed, failed=failed)

    for raw_serie in series_list:
        if not isinstance(raw_serie, dict):
            failed.append({
                "idserie": "<unknown>", "fecha_raw": None, "dato_raw": None,
                "error_type": "PayloadShapeError",
                "error_message": f"series entry is {type(raw_serie).__name__}",
            })
            continue
        idserie = raw_serie.get("idSerie", "<unknown>")
        for raw_dato in raw_serie.get("datos") or []:
            try:
                dato = BanxicoDato.model_validate(raw_dato)
            except ValidationError as exc:
                failed.append({
                    "idserie": idserie,
                    "fecha_raw": (raw_dato or {}).get("fecha")
                                 if isinstance(raw_dato, dict) else None,
                    "dato_raw": (raw_dato or {}).get("dato")
                                if isinstance(raw_dato, dict) else None,
                    "error_type": "ValidationError",
                    "error_message": str(exc),
                })
                continue
            if dato.dato is None:
                # ``N/E`` — not an error, just no observation. Skip.
                continue
            passed.append({
                "IDSERIE": idserie,
                "VALUE_DATE": dato.fecha,
                "VALUE": dato.dato,
            })

    return ValidationOutcome(passed=passed, failed=failed)
