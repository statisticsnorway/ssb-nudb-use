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


def _get_generator_derive_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    logger.debug(f"Creating generator for {variable}")

    def _generate_variable_view(
        alias: str,
        connection: db.DuckDBPyConnection,
    ) -> None:

        from nudb_use.datasets.nudb_data import NudbData
        from nudb_use.variables import derive

        need = settings.variables[variable].derived_from

        if not need:
            msg = f"'{variable}' doesn't seem to be derived from anything. This is probably a bug!"
            logger.error(msg)
            raise ValueError(msg)

        # after we know that need is not None
        missing = list(
            set(need) - set(_get_available_variables()) - set(DERIVE_VARIABLES)
        )

        if missing:
            msg = f"'{variable}' seems to be derived from variables which aren't available! Unavailable variables: {missing}"
            logger.error(msg)
            raise ValueError(msg)

        logger.info(f"Creating MicroData dataset for {variable}...")

        # This is likely not the most efficient way of doing this, but it's clean...
        # Also, I (Kjell) suspect the derive.<variable>() call is going to be more
        # expensive anyways...

        # A downstream derive can turn a missing input into a valid measure.
        # Read the original derived rows before the delivery filter.
        aliases = []
        for dvar in need:
            source = NudbData(_event_variable_name(dvar)).alias
            aliases.append(
                f"{source}_unfiltered" if dvar in DERIVE_VARIABLES else source
            )

        # we should have no missing values in the keys, and all keys should be present in all microdata variable datasets.
        # so INNER, LEFT, RIGHT and FULL JOIN should all yield the same results. Here we use a FULL JOIN just in case...
        join_type = "FULL"

        def get_select(i: int) -> str:
            return f"utd_hendelse_id, {need[i]}" + (
                ", utd_hendelse_dato_start, utd_hendelse_dato_slutt" if i == 0 else ""
            )

        def get_using(i: int) -> str:
            return "USING (utd_hendelse_id)" if i > 0 else ""

        basequery = (
            "SELECT * FROM (\n"
            + f"\n{join_type} JOIN\n".join(
                [
                    f"(SELECT {get_select(i)} FROM {alias} AS {alias}) {get_using(i)}"
                    for i, alias in enumerate(aliases)
                ]
            )
            + "\n)"
        )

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
