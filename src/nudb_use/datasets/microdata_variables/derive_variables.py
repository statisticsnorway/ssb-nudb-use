from collections.abc import Callable

import duckdb as db
from nudb_config import settings

from nudb_use.datasets.microdata_variables.first_class_variables import (
    _get_available_variables,
)
from nudb_use.datasets.microdata_variables.quality import _check_mapping
from nudb_use.datasets.microdata_variables.quality import _log_unmapped
from nudb_use.datasets.microdata_variables.selection import _event_variable_name
from nudb_use.datasets.microdata_variables.selection import _is_person_derive
from nudb_use.datasets.microdata_variables.selection import _microdata_dates
from nudb_use.datasets.microdata_variables.selection import _nonmissing_measure
from nudb_use.nudb_logger import logger

EXCLUDE_VARS = ["utd_hendelse_id"]

# Get all derive variables
DERIVE_VARIABLES = [
    variable
    for variable in settings.variables.keys()
    if (
        settings.variables[variable].derived_from  # is a derived variable
        and variable not in EXCLUDE_VARS  # not to be excluded
        and settings.variables[variable].unit != "utdatert"  # not an outdated variable
    )
]


def _derive_inputs(variable: str) -> list[str]:
    need = settings.variables[variable].derived_from

    if not need:
        msg = f"'{variable}' doesn't seem to be derived from anything. This is probably a bug!"
        logger.error(msg)
        raise ValueError(msg)

    missing = list(set(need) - set(_get_available_variables()) - set(DERIVE_VARIABLES))

    if missing:
        msg = f"'{variable}' seems to be derived from variables which aren't available! Unavailable variables: {missing}"
        logger.error(msg)
        raise ValueError(msg)
    return need


def _derive_query(variable: str, inputs: list[str]) -> str:
    from nudb_use.datasets.nudb_data import NudbData

    sources = []
    for i, name in enumerate(inputs):
        source = NudbData(_event_variable_name(name)).alias
        # A downstream derive can turn a missing input into a valid measure.
        if name in DERIVE_VARIABLES:
            source += "_unfiltered"
        columns = f"utd_hendelse_id, {name}"
        if i == 0:
            columns += ", utd_hendelse_dato_start, utd_hendelse_dato_slutt"
        using = " USING (utd_hendelse_id)" if i else ""
        sources.append(f"(SELECT {columns} FROM {source}){using}")

    basequery = "SELECT * FROM (" + "\nFULL JOIN\n".join(sources) + ")"

    # The ordinary derive uses orgnrbed when supplied. Fetch it here for
    # MicroData without making it a required input in derived_from.
    if variable == "bof_eierforhold" and "orgnrbed" in _get_available_variables():
        bed = NudbData(_event_variable_name("orgnrbed"))
        basequery = f"""
            SELECT utd_hendelse_id, orgnr_foretak, orgnrbed,
                COALESCE(f.utd_hendelse_dato_start, b.utd_hendelse_dato_start) AS utd_hendelse_dato_start,
                COALESCE(f.utd_hendelse_dato_slutt, b.utd_hendelse_dato_slutt) AS utd_hendelse_dato_slutt
            FROM ({basequery}) AS f
            FULL JOIN {bed.alias} AS b USING (utd_hendelse_id)
        """
    return basequery


def _create_person_table(
    variable: str, alias: str, connection: db.DuckDBPyConnection
) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    mapping = _check_mapping(connection, NudbData("snrkat"))
    observations = f"""
        SELECT DISTINCT snr, {variable}
        FROM tmp_df_basequery
        WHERE {_nonmissing_measure(variable)}
    """
    _log_unmapped(connection, variable, observations, mapping)
    connection.execute(f"""
        CREATE OR REPLACE TABLE {alias} AS
        SELECT DISTINCT person.fnr, obs.{variable},
            {_microdata_dates()}
        FROM ({observations}) AS obs
        JOIN {mapping} AS person USING (snr)
    """)
    if connection.execute(
        f"SELECT 1 FROM {alias} GROUP BY fnr HAVING count(*) > 1 LIMIT 1"
    ).fetchall():
        connection.execute(f"DROP TABLE {alias}")
        raise ValueError(f"Conflicting values for '{variable}' per FNR.")


def _get_generator_derive_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    logger.debug(f"Creating generator for {variable}")

    def _generate_variable_view(
        alias: str,
        connection: db.DuckDBPyConnection,
    ) -> None:

        from nudb_use.variables import derive

        inputs = _derive_inputs(variable)
        logger.info(f"Creating MicroData dataset for {variable}...")
        basequery = _derive_query(variable, inputs)
        logger.debug(f"Base query:\n{basequery}")

        # derive
        df = getattr(derive, variable)(connection.sql(basequery).df())
        person_level = _is_person_derive(variable)
        if not person_level and df.utd_hendelse_id.duplicated().any():
            raise ValueError(
                f"utd_hendelse_id is not unique after deriving '{variable}' for MicroData."
            )
        connection.register("tmp_df_basequery", df)

        if df.utd_hendelse_id.isna().any():
            logger.warning(
                "Found missing values in `utd_hendelse_id` column. This should not be possible, and is likely a bug!"
            )

        # Keep event rows for recursive derivations. Only the public output
        # collapses FIXED person measures to one value per current FNR.
        connection.execute(f"""
            CREATE OR REPLACE TABLE
                {alias}_unfiltered AS
            SELECT
                utd_hendelse_id,
                {variable},
                utd_hendelse_dato_start,
                utd_hendelse_dato_slutt
            FROM
                tmp_df_basequery
        """)
        if person_level:
            _create_person_table(variable, alias, connection)
            return

        connection.execute(f"""
            CREATE OR REPLACE VIEW {alias} AS
            SELECT utd_hendelse_id, {variable},
                COALESCE(utd_hendelse_dato_start::VARCHAR, '') AS utd_hendelse_dato_start,
                COALESCE(utd_hendelse_dato_slutt::VARCHAR, '') AS utd_hendelse_dato_slutt
            FROM {alias}_unfiltered
            WHERE {_nonmissing_measure(variable)}
        """)

    return _generate_variable_view
