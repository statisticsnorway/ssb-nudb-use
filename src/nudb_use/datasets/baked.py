from pathlib import Path
from tempfile import NamedTemporaryFile

import duckdb as db
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from nudb_use.datasets.nudb_read_parquet import _nudb_read_parquet
from nudb_use.datasets.utils import _default_alias_from_name
from nudb_use.datasets.utils import _nudb_data_select_all
from nudb_use.datasets.utils import _parquet_columns
from nudb_use.metadata.nudb_config.map_get_dtypes import DTYPE_MAPPINGS_PANDAS
from nudb_use.metadata.nudb_config.map_get_dtypes import INTEGER_DTYPE_NAME
from nudb_use.metadata.nudb_config.map_get_dtypes import STRING_DTYPE_NAME
from nudb_use.metadata.nudb_config.map_get_dtypes import UINTEGER_DTYPE_NAME
from nudb_use.metadata.nudb_config.map_get_dtypes import get_dtypes
from nudb_use.metadata.nudb_config.map_get_dtypes import map_to_preferred_dtypes

_YEAR_COLUMN_PARTS = {"aar", "aargang", "foedselsaar", "skoleaar", "year"}


def _write_baked_parquet(
    relation: db.DuckDBPyRelation, path: Path, dataset_name: str
) -> None:
    with NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as temp:
        temp_path = Path(temp.name)

    try:
        # DuckDB 1.4 exposes this reader as fetch_record_batch.
        arrow_reader = (
            getattr(relation, "to_arrow_reader", None) or relation.fetch_record_batch
        )
        with arrow_reader(100_000) as reader:
            empty = reader.schema.empty_table().to_pandas(types_mapper=pd.ArrowDtype)
            dtypes = map_to_preferred_dtypes(empty)
            configured = get_dtypes(reader.schema.names, dataset_name=dataset_name)
            dtypes.update({col: dtype for col, dtype in configured.items() if dtype})

            numeric_years = {}
            for col, dtype in empty.dtypes.items():
                if col.lower() == "utd_hendelse_id":
                    dtypes[col] = DTYPE_MAPPINGS_PANDAS[UINTEGER_DTYPE_NAME]
                elif _YEAR_COLUMN_PARTS.intersection(col.lower().split("_")):
                    dtypes[col] = DTYPE_MAPPINGS_PANDAS[STRING_DTYPE_NAME]
                    if pd.api.types.is_float_dtype(dtype):
                        numeric_years[col] = DTYPE_MAPPINGS_PANDAS[INTEGER_DTYPE_NAME]

            schema = pa.Schema.from_pandas(empty.astype(dtypes), preserve_index=False)
            with pq.ParquetWriter(temp_path, schema, compression="snappy") as writer:
                for batch in reader:
                    frame = batch.to_pandas(types_mapper=pd.ArrowDtype)
                    # Keep integral years like 2025.0 from becoming strings with decimals.
                    frame = frame.astype(numeric_years).astype(dtypes)
                    writer.write_batch(
                        pa.RecordBatch.from_pandas(
                            frame, schema=schema, preserve_index=False
                        )
                    )
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def _generate_baked_dataset_view(
    name: str, path: Path, alias: str, connection: db.DuckDBPyConnection
) -> None:
    if not alias:
        alias = _default_alias_from_name(name)

    columns = _nudb_data_select_all(
        path, connection, name, exclude=("__index_level_0__",)
    )
    snr_filter = ""
    if name.endswith("_hoeyeste") and "snr" in _parquet_columns(path, connection):
        snr_filter = "WHERE SNR_MRK(snr)"
    query = f"""
        CREATE OR REPLACE VIEW
            {alias} AS
        SELECT
            {columns}
        FROM
            {_nudb_read_parquet(path, alias)}
        {snr_filter}
    """

    connection.sql(query)
