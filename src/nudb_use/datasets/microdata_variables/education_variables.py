from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.quality import _check_bu
from nudb_use.datasets.microdata_variables.quality import _check_mapping
from nudb_use.datasets.microdata_variables.quality import _log_unmapped
from nudb_use.datasets.microdata_variables.selection import BU_COLUMNS
from nudb_use.datasets.microdata_variables.selection import BU_EVENT_ID
from nudb_use.datasets.microdata_variables.selection import _microdata_dates
from nudb_use.datasets.microdata_variables.selection import _nonmissing_measure


def _get_generator_education_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        bu = NudbData("utd_hoeyeste")
        _check_bu(connection, bu)
        mapping = _check_mapping(connection, NudbData("snrkat"))
        if variable in BU_COLUMNS:
            measure = "utd_hendelse_id" if variable == BU_EVENT_ID else variable
            # Calculate periods before dropping missing values so gaps remain gaps.
            observations = f"""
                SELECT snr, {measure} AS {variable},
                    make_date(TRY_CAST(utd_hoeyeste_aar AS INTEGER), 10, 1) AS start_date,
                    lead(start_date) OVER (PARTITION BY snr ORDER BY TRY_CAST(utd_hoeyeste_aar AS INTEGER)) - 1 AS stop_date
                FROM {bu.alias}
            """
        else:
            parents = NudbData("utd_foreldres_utdnivaa")
            source = f"{parents.alias} AS child"
            value = f"child.{variable}"
            if variable in ("mor_fnr", "far_fnr"):
                key = variable.replace("_fnr", "_snr")
                source += f" JOIN {mapping} AS parent ON child.{key} = parent.snr"
                _log_unmapped(
                    connection,
                    variable + " parent",
                    f"SELECT {key} AS snr FROM {parents.alias}",
                    mapping,
                )
                value = "parent.fnr"
            observations = f"""
                SELECT child.snr, {value} AS {variable}, refdate AS start_date, refdate AS stop_date
                FROM {source} CROSS JOIN (
                    SELECT make_date(max(TRY_CAST(utd_hoeyeste_aar AS INTEGER)), 10, 1) AS refdate FROM {bu.alias}
                )
            """

        observations = f"SELECT * FROM ({observations}) AS obs WHERE {_nonmissing_measure(f'obs.{variable}')}"
        _log_unmapped(connection, variable, observations, mapping)
        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT person.fnr, obs.{variable}, {_microdata_dates("start_date", "stop_date")}
            FROM ({observations}) AS obs JOIN {mapping} AS person USING (snr)
        """)

    return generate
