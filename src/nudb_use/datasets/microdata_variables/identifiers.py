from __future__ import annotations

from typing import TYPE_CHECKING

import duckdb as db

if TYPE_CHECKING:
    from nudb_use.datasets.nudb_data import NudbData


def require_event_ids(dataset: NudbData) -> None:
    """Reject missing or null identifiers in a contributing event dataset."""
    if "utd_hendelse_id" not in dataset.get_available_cols():
        raise ValueError(f"Dataset '{dataset.name}' lacks required utd_hendelse_id.")
    if dataset.execute(
        f"SELECT 1 FROM {dataset.alias} WHERE utd_hendelse_id IS NULL LIMIT 1"
    ).fetchall():
        raise ValueError(
            f"MicroData requires non-null utd_hendelse_id values. "
            f"Dataset '{dataset.name}' contains NULL event IDs."
        )


def nonmissing(measure: str) -> str:
    """Return a DuckDB predicate excluding missing observations."""
    # Physical floating-point NaN can survive a SQL IS NOT NULL filter.
    return f"""{measure} IS NOT NULL AND CASE
        WHEN typeof({measure}) IN ('FLOAT', 'DOUBLE')
        THEN NOT isnan(TRY_CAST({measure} AS DOUBLE))
        ELSE TRUE END"""


def store_person_measure(
    connection: db.DuckDBPyConnection,
    alias: str,
    variable: str,
    source: str,
) -> None:
    """Map SNR to current FNR and require one distinct observation per person."""
    from nudb_use.datasets.nudb_data import NudbData

    mapping = NudbData("_snrkat_snr2fnr")
    connection.execute(f"""
        CREATE OR REPLACE TABLE {alias} AS
        SELECT DISTINCT person.fnr, obs.{variable},
            obs.refdate AS utd_hendelse_dato_start,
            obs.refdate AS utd_hendelse_dato_slutt
        FROM ({source}) AS obs
        JOIN {mapping.alias} AS person USING (snr)
        WHERE person.fnr IS NOT NULL AND {nonmissing(f"obs.{variable}")}
    """)
    if connection.execute(
        f"SELECT 1 FROM {alias} GROUP BY fnr HAVING count(*) > 1 LIMIT 1"
    ).fetchall():
        connection.execute(f"DROP TABLE {alias}")
        raise ValueError(f"Conflicting observations for '{variable}' per FNR.")
