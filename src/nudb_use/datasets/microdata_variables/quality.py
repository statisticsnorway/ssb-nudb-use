"""Non-blocking checks for MicroData education periods and person identifiers."""

from __future__ import annotations

from typing import TYPE_CHECKING
from weakref import WeakSet

import duckdb as db

from nudb_use.datasets.microdata_variables.selection import _current_fnr_mapping
from nudb_use.nudb_logger import logger

if TYPE_CHECKING:
    from nudb_use.datasets.nudb_data import NudbData


# Check each attached source once, without keeping it alive across database resets.
_checked: WeakSet[NudbData] = WeakSet()


def _check_bu(connection: db.DuckDBPyConnection, bu: NudbData) -> None:
    from nudb_use.datasets.nudb_database import nudb_database

    source = nudb_database._datasets[bu.name]
    if source in _checked:
        return
    code = "utd_datakilde" if "utd_datakilde" in bu.get_available_cols() else "NULL"
    duplicates, missing, codes = connection.execute(f"""
        WITH years AS (
            SELECT snr, TRY_CAST(utd_hoeyeste_aar AS INTEGER) AS yr, {code} AS code
            FROM {bu.alias}
        )
        SELECT
            (SELECT count(DISTINCT snr) FROM (
                SELECT snr, yr FROM years WHERE yr IS NOT NULL
                GROUP BY snr, yr HAVING count(*) > 1
            )),
            count(*), string_agg(DISTINCT code::VARCHAR, ', ' ORDER BY code::VARCHAR)
        FROM years WHERE yr IS NULL
    """).fetchall()[0]
    if duplicates:
        logger.warning(
            f"utd_hoeyeste has duplicate years for {duplicates} distinct SNRs. "
            "STOP may precede START."
        )
    if missing:
        logger.warning(
            f"{missing} rows in utd_hoeyeste have missing or invalid utd_hoeyeste_aar. "
            f"Check utd_aktivitet_slutt. Affected utd_datakilde values: {codes or 'unknown'}."
        )
    _checked.add(source)


def _check_mapping(connection: db.DuckDBPyConnection, snrkat: NudbData) -> str:
    from nudb_use.datasets.nudb_database import nudb_database

    source = nudb_database._datasets[snrkat.name]
    mapping = _current_fnr_mapping(snrkat.alias)
    if source not in _checked:
        shared, conflicting = connection.execute(f"""
            WITH pairs AS (SELECT * FROM {mapping} WHERE snr IS NOT NULL)
            SELECT
                (SELECT count(*) FROM (SELECT fnr FROM pairs GROUP BY fnr HAVING count(*) > 1)),
                (SELECT count(*) FROM (SELECT snr FROM pairs GROUP BY snr HAVING count(*) > 1))
        """).fetchall()[0]
        if shared:
            logger.warning(
                f"{shared} current FNRs map to multiple SNRs in snrkat. "
                "This may produce duplicates or overlapping periods."
            )
        if conflicting:
            paths = nudb_database._dataset_paths.get(snrkat.alias, [])
            location = ", ".join(map(str, paths)) or snrkat.alias
            logger.warning(
                f"{conflicting} SNRs map to multiple current FNRs in {location}. "
                "This should be reported to FREG."
            )
        _checked.add(source)
    return mapping


def _log_unmapped(
    connection: db.DuckDBPyConnection, variable: str, observations: str, mapping: str
) -> None:
    count = connection.execute(f"""
        SELECT count(DISTINCT snr) FROM ({observations}) AS obs
        ANTI JOIN {mapping} AS person USING (snr)
    """).fetchall()[0][0]
    logger.info(
        f"MicroData {variable} excluded {count} distinct SNRs without a current FNR."
    )
