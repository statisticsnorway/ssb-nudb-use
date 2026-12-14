from collections.abc import Callable

import duckdb as db
from nudb_config import settings

from nudb_use.datasets.microdata_variables.identifiers import nonmissing
from nudb_use.datasets.microdata_variables.identifiers import require_event_ids
from nudb_use.datasets.microdata_variables.identifiers import store_person_measure
from nudb_use.datasets.utils import _EVENT_DATASETS


def _get_generator_derived_event_variable(
    variable: str, events: list[str]
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData
        from nudb_use.variables import derive
        from nudb_use.variables.derive.all_data_helpers import (
            _get_baselevel_derived_from_variables,
        )

        # Derive wrappers resolve intermediate variables and external lookups.
        inputs = _get_baselevel_derived_from_variables(
            settings.variables[variable].derived_from or []
        )
        queries = []
        for name in events:
            dataset = NudbData(name)
            require_event_ids(dataset)
            columns = ["utd_hendelse_id", *inputs]
            # The ownership lookup can fall back to establishment number.
            if (
                variable == "bof_eierforhold"
                and "orgnrbed" in dataset.get_available_cols()
            ):
                columns.append("orgnrbed")
            queries.append(f"SELECT {', '.join(columns)} FROM {dataset.alias}")

        rows = connection.sql(" UNION ALL BY NAME ".join(queries)).df()
        frame = getattr(derive, variable)(rows)
        table = f"{alias}_input"
        connection.register(table, frame[["utd_hendelse_id", variable]])
        try:
            connection.execute(f"""
                CREATE OR REPLACE TABLE {alias} AS
                SELECT utd_hendelse_id, {variable},
                    NULL::DATE AS utd_hendelse_dato_start,
                    NULL::DATE AS utd_hendelse_dato_slutt
                FROM {table}
                WHERE {nonmissing(variable)}
            """)
        finally:
            connection.unregister(table)

    return generate


def _get_generator_derived_person_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData
        from nudb_use.variables import derive

        # The derive decorators load any required dependencies themselves.
        sources = [NudbData(name) for name in _EVENT_DATASETS]
        people = " UNION ".join(
            f"SELECT DISTINCT snr FROM {ds.alias} WHERE snr IS NOT NULL"
            for ds in sources
            if "snr" in ds.get_available_cols()
        )
        if not people:
            raise ValueError(f"Deriving '{variable}' requires snr.")
        frame = getattr(derive, variable)(connection.sql(people).df())
        table = f"{alias}_input"
        connection.register(table, frame[["snr", variable]])
        try:
            store_person_measure(
                connection,
                alias,
                variable,
                f"SELECT snr, {variable}, NULL::DATE AS refdate FROM {table}",
            )
        finally:
            connection.unregister(table)

    return generate
