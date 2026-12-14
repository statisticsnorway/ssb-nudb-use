from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.identifiers import nonmissing
from nudb_use.datasets.microdata_variables.identifiers import require_event_ids
from nudb_use.datasets.microdata_variables.identifiers import store_person_measure


def _generate_education_intervals(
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


def _get_education_generator(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        intervals = NudbData("_education_intervals")
        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT utd_hendelse_id, {variable}, utd_hendelse_dato_start, utd_hendelse_dato_slutt
            FROM {intervals.alias}
            WHERE {nonmissing(variable)}
        """)

    return generate


def _get_parents_generator(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        parents = NudbData("utd_foreldres_utdnivaa")
        education = NudbData("utd_hoeyeste")
        source = f"{parents.alias} AS child"
        value = f"child.{variable}"
        if variable in ("mor_fnr", "far_fnr"):
            mapping = NudbData("_snrkat_snr2fnr")
            key = variable.removesuffix("_fnr") + "_snr"
            source += f" JOIN {mapping.alias} AS parent ON child.{key} = parent.snr"
            value = "parent.fnr"

        # One snapshot date for all children, independent of pers_aar_16.
        store_person_measure(
            connection,
            alias,
            variable,
            f"""
            SELECT child.snr, {value} AS {variable}, refdate
            FROM {source}
            CROSS JOIN (
                SELECT make_date(max(utd_hoeyeste_aar::INTEGER), 10, 1) AS refdate
                FROM {education.alias}
            ) AS snapshot
        """,
        )

    return generate
