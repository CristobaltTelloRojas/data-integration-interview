"""ETL pipeline for the Banxico SIE → DuckDB integration.

Layered design::

    parsing.py        Pydantic models + per-row validate_records()
    catalog.py        SECURITY_NAME ↔ IDSERIE lookup
    bronze_storage    s3_datalake/banxico/bronze/...  (immutable raw)
    silver_storage    s3_datalake/banxico/silver/.../{passed,failed}/...
    extract.py        bronze → validate → silver (passed + failed)
    transform.py      curated DataFrame (DuckDB)
    load.py           idempotent upsert into BANXICO_VALUES
    schema.py         apply DDL (with legacy migration)
    orchestrator.py   historical_load / daily_incremental
"""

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
from .orchestrator import (
    DEFAULT_SECURITIES,
    RunSummary,
    UDIS_NAME,
    daily_incremental,
    historical_load,
)
from .parsing import (
    BanxicoBmx,
    BanxicoDato,
    BanxicoResponse,
    BanxicoSerie,
    SeriesPoint,
    ValidationOutcome,
    iter_series_points,
    parse_banxico_date,
    parse_banxico_value,
    to_records,
    validate_records,
)
from .schema import apply_schema
from .silver_storage import SilverStorage
from .transform import normalize

__all__ = [
    "BanxicoBmx",
    "BanxicoDato",
    "BanxicoResponse",
    "BanxicoSerie",
    "BronzeStorage",
    "DEFAULT_SECURITIES",
    "ExtractResult",
    "extract_batch_last",
    "extract_batch_range",
    "RunSummary",
    "Security",
    "SeriesPoint",
    "SilverStorage",
    "UDIS_NAME",
    "ValidationOutcome",
    "apply_schema",
    "daily_incremental",
    "extract_last",
    "extract_range",
    "historical_load",
    "iter_series_points",
    "normalize",
    "parse_banxico_date",
    "parse_banxico_value",
    "resolve",
    "to_records",
    "upsert",
    "validate_records",
]
