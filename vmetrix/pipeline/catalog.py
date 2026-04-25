"""Resolve SECURITY_NAME ↔ IDSERIE from BANXICO_SERIES.

Kept as a tiny standalone module so:

    * The orchestrator never hand-codes IDSERIE strings.
    * Tests can stub the catalog with an in-memory DuckDB.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from vmetrix.database import LocalDb, get_database

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Security:
    security_name: str
    idserie: str


def resolve(security_names: list[str], db: LocalDb | None = None) -> list[Security]:
    """Return :class:`Security` records for the given names, in the same order.

    Raises :class:`KeyError` if any name is missing from the catalog —
    silently dropping a security would corrupt the pipeline.
    """
    db = db or get_database()
    placeholders = ", ".join(["?"] * len(security_names))
    sql = (
        "SELECT SECURITY_NAME, IDSERIE FROM BANXICO_SERIES "
        f"WHERE SECURITY_NAME IN ({placeholders})"
    )
    df = db.query(sql, params=list(security_names))
    found = {row.SECURITY_NAME: row.IDSERIE for row in df.itertuples()}
    missing = [n for n in security_names if n not in found]
    if missing:
        raise KeyError(f"Securities not in BANXICO_SERIES: {missing}")
    logger.debug("catalog resolved: %s", found)
    return [Security(security_name=n, idserie=found[n]) for n in security_names]
