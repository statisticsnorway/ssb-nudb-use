from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.identifiers import store_person_measure


def _get_generator_utd_foreldres_utdnivaa_variable(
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
