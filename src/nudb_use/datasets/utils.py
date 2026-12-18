from _typeshed import Viewable
from pathlib import Path
from re import ASCII

import duckdb as db

_EVENT_DATASETS = ("igang", "avslutta", "eksamen")


def _default_alias_from_name(name: str) -> str:
    return f"NUDB_DATA_{name.upper().replace('-','_')}"


def _parquet_columns(path: Path, connection: db.DuckDBPyConnection) -> set[str]:
    try:
        columns = connection.sql(f"DESCRIBE SELECT * FROM read_parquet('{path}')").df()[
            "column_name"
        ]
    except Exception:
        return set()

    return set(columns)


def _nudb_data_select_all(
    path: Path,
    connection: db.DuckDBPyConnection,
    dataset: str | None = None,
    exclude: tuple[str, ...] | None = ("__index_level_0__", "nudb_dataset_id"),
) -> str:
    cols = {column.lower() for column in _parquet_columns(path, connection)}
    excluded = {column.lower() for column in exclude or ()}
    exclude_in_cols = tuple(excluded & cols)
    excluding_id = "nudb_dataset_id" in exclude_in_cols

    select = "*"

    if exclude_in_cols:
        select += f"EXCLUDE {exclude_in_cols}"

    if dataset in _EVENT_DATASETS and "utd_hendelse_id" not in excluded:
        if "utd_hendelse_id" in cols:
            select += " REPLACE (CAST(utd_hendelse_id AS UBIGINT) AS utd_hendelse_id)"
        else:
            select += ",\nCAST(NULL AS UBIGINT) AS utd_hendelse_id"

    if excluding_id and dataset:
        select += f",\nCONCAT(nudb_dataset_id, '>{dataset}') AS nudb_dataset_id"

    elif excluding_id:
        select += ",\nnudb_dataset_id"

    elif "nudb_dataset_id" not in cols and dataset:
        select += f",\n'{dataset}' AS nudb_dataset_id"

    return select


def _generate_generic_view(
    dataset_name: str,
    alias: str,
    connection: db.DuckDBPyConnection,
    ) -> None:
    """Generate a standard DuckDB view for a parquet-backed dataset"""
    from nudb_use.datasets.nudb_read_parquet import _nudb_read_parquet
    from nudb_use.paths.latest import latest_shared_path

    last_key, last_path = latest_shared_path(dataset_name)
    if not alias:
        alias = _default_alias_from_name(last_key)

    query = f"""
    CREATE VIEW
        {alias} AS
    SELECT
        {_nudb_data_select_all(last_path, connection, dataset_name)}
    FROM
        {_nudb_read_parquet(last_path, alias)}
    """

    connection.sql(query)
    