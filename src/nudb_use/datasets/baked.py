from pathlib import Path

import duckdb as db

from nudb_use.datasets.nudb_read_parquet import _nudb_read_parquet
from nudb_use.datasets.utils import _default_alias_from_name
from nudb_use.datasets.utils import _nudb_data_select_all


def _generate_baked_dataset_view(
    name: str, path: Path, alias: str, connection: db.DuckDBPyConnection
) -> None:
    if not alias:
        alias = _default_alias_from_name(name)

    columns = _nudb_data_select_all(
        path, connection, name, exclude=("__index_level_0__",)
    )
    query = f"""
        CREATE OR REPLACE VIEW
            {alias} AS
        SELECT
            {columns}
        FROM
            {_nudb_read_parquet(path, alias)}
    """

    connection.sql(query)
