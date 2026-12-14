from collections.abc import Callable

import duckdb as db

from nudb_use.datasets.microdata_variables.identifiers import nonmissing
from nudb_use.datasets.microdata_variables.identifiers import require_event_ids
from nudb_use.datasets.utils import _EVENT_DATASETS


def _get_generator_first_class_variable(
    variable: str,
) -> Callable[[str, db.DuckDBPyConnection], None]:
    def generate(alias: str, connection: db.DuckDBPyConnection) -> None:
        from nudb_use.datasets.nudb_data import NudbData

        queries = []
        for name in _EVENT_DATASETS:
            dataset = NudbData(name)
            columns = dataset.get_available_cols()
            source = f"{dataset.alias} AS events"
            if variable == "utd_record_type":
                value = f"'{name}'"
            elif variable == "fnr" and "snr" in columns:
                mapping = NudbData("_snrkat_snr2fnr")
                source += f" LEFT JOIN {mapping.alias} AS person USING (snr)"
                value = (
                    "COALESCE(person.fnr, events.fnr)"
                    if "fnr" in columns
                    else "person.fnr"
                )
            elif variable in columns:
                value = f"events.{variable}"
            else:
                continue

            require_event_ids(dataset)
            queries.append(f"""
                SELECT events.utd_hendelse_id, {value} AS {variable},
                    NULL::DATE AS utd_hendelse_dato_start,
                    NULL::DATE AS utd_hendelse_dato_slutt
                FROM {source}
                WHERE {nonmissing(value)}
            """)

        if not queries:
            raise ValueError(f"No event dataset contains '{variable}'.")
        union = " UNION ALL BY NAME ".join(queries)
        connection.execute(f"CREATE OR REPLACE VIEW {alias} AS {union}")

    return generate
