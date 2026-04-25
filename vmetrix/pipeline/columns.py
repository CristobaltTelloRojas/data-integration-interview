"""Single source of truth for the ``BANXICO_VALUES`` column contract.

Used by:

    * :mod:`vmetrix.pipeline.transform` — order of the curated DataFrame.
    * :mod:`vmetrix.pipeline.load`      — composes INSERT and ON CONFLICT
                                          DO UPDATE SET clauses.
    * :mod:`vmetrix.pipeline.schema`    — knows which audit columns
                                          must trigger a migration.
    * tests                              — fixtures share the schema
                                          contract with the production
                                          code instead of hand-coding it.

If the table grows a column, this is the only place to touch on the
Python side; the DDL in ``vmetrix/database.sql`` is the matching
source of truth on the SQL side.
"""

from __future__ import annotations


# Full column list, in the canonical order shared by the curated
# DataFrame and the INSERT statement in the load layer.
VALUES_COLUMNS: tuple[str, ...] = (
    "SECURITY_NAME",
    "IDSERIE",
    "VALUE_DATE",
    "VALUE",
    "SOURCE_ENDPOINT",
    "SOURCE_FILE",
    "RUN_ID",
    "PIPELINE_NAME",
    "INGESTED_AT",
    "UPDATED_AT",
)

# Primary key columns. Driver of ON CONFLICT (...) clause and *never*
# included in the SET clause.
VALUES_PK: tuple[str, ...] = ("SECURITY_NAME", "VALUE_DATE")

# Columns whose value must be preserved on conflict (first-seen
# semantics). They are written on INSERT and ignored on UPDATE.
VALUES_PRESERVE_ON_CONFLICT: tuple[str, ...] = ("INGESTED_AT",)

# Columns that DuckDB receives as text from pandas and must be cast on
# the SELECT side of the INSERT.
VALUES_SQL_CASTS: dict[str, str] = {"RUN_ID": "UUID"}

# Audit columns added in later schema versions. If any is missing on
# an existing BANXICO_VALUES table, ``schema.apply_schema`` rebuilds
# the table and backfills these from the legacy data.
VALUES_AUDIT_COLUMNS: frozenset[str] = frozenset(
    {"RUN_ID", "PIPELINE_NAME", "UPDATED_AT"}
)


def select_clause() -> str:
    """SELECT projection that casts text columns to their target types."""
    return ", ".join(
        f"{c}::{VALUES_SQL_CASTS[c]}" if c in VALUES_SQL_CASTS else c
        for c in VALUES_COLUMNS
    )


def update_set_clause() -> str:
    """ON CONFLICT DO UPDATE SET clause — every non-PK, non-preserved column."""
    skip = set(VALUES_PK) | set(VALUES_PRESERVE_ON_CONFLICT)
    return ",\n    ".join(
        f"{c} = EXCLUDED.{c}" for c in VALUES_COLUMNS if c not in skip
    )
