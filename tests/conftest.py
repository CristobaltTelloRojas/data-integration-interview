"""Shared pytest fixtures.

The tests must NOT touch the production DB at ``vmetrix/db.duckdb``,
so :func:`tmp_db` builds an empty DuckDB in a temp dir and seeds the
``BANXICO_SERIES`` catalog.
"""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

import pandas as pd
import pytest

from vmetrix.database import LocalDb
from vmetrix.pipeline.schema import apply_schema


# Fixed UUID used across tests for reproducibility.
TEST_RUN_ID = UUID("11111111-1111-1111-1111-111111111111")


_SEED_SERIES = pd.DataFrame(
    [
        ("USDMXN.FIX",  "SF43718",  "FIX",   "Diaria", "TC", "MXN/USD"),
        ("UDIMXN.SPOT", "SP68257",  "UDIS",  "Diaria", "TC", "UDI"),
        ("MXN.TPFB",    "SF43773",  "TPFB",  "Diaria", "%",  "%"),
        ("MXN.TIIE-1D", "SF331451", "TIIE",  "Diaria", "%",  "%"),
    ],
    columns=["SECURITY_NAME", "IDSERIE", "TITULO", "PERIODICIDAD", "CIFRA", "UNIDAD"],
)


@pytest.fixture
def tmp_db(tmp_path: Path) -> LocalDb:
    db = LocalDb(tmp_path / "test.duckdb")
    apply_schema(db)
    db.write_df("BANXICO_SERIES", _SEED_SERIES, mode="append")
    return db


@pytest.fixture
def tmp_lake(tmp_path: Path) -> Path:
    lake = tmp_path / "s3_datalake" / "banxico"
    lake.mkdir(parents=True)
    return lake


def banxico_payload(
    idserie: str, points: list[tuple[str, str]]
) -> dict:
    """Build a minimal Banxico-shaped payload for tests."""
    return {
        "bmx": {
            "series": [
                {
                    "idSerie": idserie,
                    "titulo": "test",
                    "datos": [{"fecha": f, "dato": d} for f, d in points],
                }
            ]
        }
    }
