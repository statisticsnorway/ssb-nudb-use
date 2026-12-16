from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.selection import BU_COLUMNS
from nudb_use.datasets.microdata_variables.selection import BU_EVENT_ID
from nudb_use.datasets.microdata_variables.selection import _current_fnr_mapping
from nudb_use.datasets.microdata_variables.selection import _microdata_dates
from nudb_use.datasets.microdata_variables.selection import _nonmissing_measure


def _get_generator_education_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        bu = NudbData("utd_hoeyeste")
        snrkat = NudbData("snrkat")
        mapping = _current_fnr_mapping(snrkat.alias)
        if variable in BU_COLUMNS:
            measure = "utd_hendelse_id" if variable == BU_EVENT_ID else variable
            # Calculate periods before dropping missing values so gaps remain gaps.
            observations = f"""
                SELECT snr, {measure} AS {variable},
                    make_date(utd_hoeyeste_aar::INTEGER, 10, 1) AS start_date,
                    lead(start_date) OVER (PARTITION BY snr ORDER BY utd_hoeyeste_aar::INTEGER) - 1 AS stop_date
                FROM {bu.alias}
            """
        else:
            parents = NudbData("utd_foreldres_utdnivaa")
            source = f"{parents.alias} AS child"
            value = f"child.{variable}"
            if variable in ("mor_fnr", "far_fnr"):
                key = variable.replace("_fnr", "_snr")
                source += f" JOIN {mapping} AS parent ON child.{key} = parent.snr"
                value = "parent.fnr"
            observations = f"""
                SELECT child.snr, {value} AS {variable}, refdate AS start_date, refdate AS stop_date
                FROM {source} CROSS JOIN (
                    SELECT make_date(max(utd_hoeyeste_aar::INTEGER), 10, 1) AS refdate FROM {bu.alias}
                )
            """

        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT person.fnr, obs.{variable}, {_microdata_dates("start_date", "stop_date")}
            FROM ({observations}) AS obs JOIN {mapping} AS person USING (snr)
            WHERE {_nonmissing_measure(f"obs.{variable}")}
        """)

    return generate
