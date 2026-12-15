from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.identifiers import nonmissing
from nudb_use.datasets.microdata_variables.identifiers import require_event_ids

UTD_HOEYESTE_EVENT_ID = "utd_hendelse_id_utd_hoyeste"


def _generate_utd_hoeyeste_intervals_view(
    alias: str, connection: db.DuckDBPyConnection
) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    education = NudbData("utd_hoeyeste")
    mapping = NudbData("_snrkat_snr2fnr")
    # A missing measure still ends the previous interval. Filter only downstream.
    connection.execute(f"""
        CREATE OR REPLACE VIEW {alias} AS
        WITH dated AS (
            SELECT *, make_date(utd_hoeyeste_aar::INTEGER, 10, 1) AS utd_hendelse_dato_start
            FROM {education.alias}
        ), periods AS (
            SELECT *, lead(utd_hendelse_dato_start) OVER (
                PARTITION BY snr ORDER BY utd_hendelse_dato_start
            ) - 1 AS utd_hendelse_dato_slutt
            FROM dated
        )
        SELECT person.fnr, periods.*
        FROM periods
        JOIN {mapping.alias} AS person USING (snr)
        WHERE person.fnr IS NOT NULL
    """)


def _get_generator_utd_hoeyeste_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        measure = variable
        if variable == UTD_HOEYESTE_EVENT_ID:
            require_event_ids(NudbData("utd_hoeyeste"))
            measure = "utd_hendelse_id"
        intervals = NudbData("_utd_hoeyeste_intervals")
        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT fnr, {measure} AS {variable}, utd_hendelse_dato_start, utd_hendelse_dato_slutt
            FROM {intervals.alias}
            WHERE {nonmissing(measure)}
        """)

    return generate
