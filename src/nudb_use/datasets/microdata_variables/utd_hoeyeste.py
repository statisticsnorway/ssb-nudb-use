from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.identifiers import nonmissing
from nudb_use.datasets.microdata_variables.identifiers import require_event_ids


def _generate_utd_hoeyeste_intervals_view(
    alias: str, connection: db.DuckDBPyConnection
) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    education = NudbData("utd_hoeyeste")
    require_event_ids(education)
    # A missing measure still ends the previous interval. Filter only downstream.
    connection.execute(f"""
        CREATE OR REPLACE VIEW {alias} AS
        WITH dated AS (
            SELECT *, make_date(utd_hoeyeste_aar::INTEGER, 10, 1) AS utd_hendelse_dato_start
            FROM {education.alias}
        )
        SELECT *, lead(utd_hendelse_dato_start) OVER (
            PARTITION BY snr ORDER BY utd_hendelse_dato_start
        ) - 1 AS utd_hendelse_dato_slutt
        FROM dated
    """)


def _get_generator_utd_hoeyeste_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        intervals = NudbData("_utd_hoeyeste_intervals")
        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT utd_hendelse_id, {variable}, utd_hendelse_dato_start, utd_hendelse_dato_slutt
            FROM {intervals.alias}
            WHERE {nonmissing(variable)}
        """)

    return generate
