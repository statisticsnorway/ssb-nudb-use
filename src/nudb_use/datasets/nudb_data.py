import copy
import datetime
from collections.abc import Callable
from functools import partial
from pathlib import Path
from typing import Any
from typing import cast

import duckdb as db
import pandas as pd
from nudb_config import settings
from requests.exceptions import RequestException

from nudb_use.datasets.baked import _generate_baked_dataset_view
from nudb_use.datasets.baked import _write_baked_parquet
from nudb_use.datasets.nudb_database import STRING_DTYPE
from nudb_use.datasets.nudb_database import nudb_database
from nudb_use.datasets.nudb_read_parquet import _nudb_read_parquet
from nudb_use.datasets.utils import _default_alias_from_name
from nudb_use.datasets.utils import _nudb_data_select_all
from nudb_use.metadata.nudb_config.datadoc_from_config import _initialize_datadoc
from nudb_use.metadata.nudb_config.datadoc_from_config import _parse_version_description
from nudb_use.nudb_logger import LoggerStack
from nudb_use.nudb_logger import logger
from nudb_use.paths import latest
from nudb_use.paths.path_utils import metadatapath_from_path
from nudb_use.paths.paths_baked import _BakedDatasetNotFoundError
from nudb_use.paths.paths_baked import _get_latest_path_baked_data
from nudb_use.paths.paths_baked import _next_baked_path
from nudb_use.paths.paths_baked import _previous_baked_metadata

JOIN_TYPES = {"left", "right", "inner", "cross", "full", "outer", "self"}


def _indent(
    x: str,
    indent_first: bool = True,
    indent_last: bool = True,
    pad: str = 4 * " ",
) -> str:
    if indent_first:
        x = pad + x

    if not indent_last:
        split = x.split("\n")
        prev = split[: (len(split) - 1)]
        last = split[-1]
        return ("\n" + pad).join(prev) + "\n" + last
    else:
        return x.replace("\n", "\n" + pad)


class NudbData:
    """Lazy representation of a NUDB dataset.

    When baked data is enabled, initialization propagates a `FileNotFoundError`
    if a dataset configured as baked has no eligible file.
    Set `paths_max_period_date` and `paths_max_creation_date` before creating
    the first `NudbData` instance.

    Args:
        name: Name of the dataset.
        attach_using_init: Should dataset be attached to the internal database?
        *args: Unnamed arguments passed on to the dataset generator.
        **kwargs: Named arguments passed on to the dataset generator.

    Raises:
        FileNotFoundError: If required source files are missing. Check bucket mounts
            and configured path date limits.
        ValueError: If the dataset name isn't recognized.
    """

    _baked_options: tuple[bool, bool] | None
    _baked_path: Path | None

    def __init__(
        self, name: str, attach_using_init: bool = True, *args: Any, **kwargs: Any
    ) -> None:
        with LoggerStack(f"Getting NUDB dataset ({name.upper()})"):
            name = name.lower()

            if name not in nudb_database._dataset_generators:
                available = ",\n\t".join(
                    sorted(
                        dataset
                        for dataset in nudb_database._dataset_generators
                        if not dataset.startswith("_")
                    )
                )
                raise ValueError(
                    f"Unrecognized NUDB dataset ({name})!\nAvailable datasets:\n\t{available}"
                )

            existing = nudb_database._datasets.get(name)
            self._bof_date_limits = (
                (
                    settings.options.paths_max_period_date,
                    settings.options.paths_max_creation_date,
                )
                if name.startswith("_bof_")
                and name not in nudb_database._parquet_overrides
                else None
            )
            # Rebuild historical BOF views when the eligible snapshots change.
            cached = existing
            if cached is not None and cached._bof_date_limits != self._bof_date_limits:
                cached = None
            baked_options = _current_baked_options(name)
            if cached is not None and cached._baked_options == baked_options:
                logger.info("Dataset is already initialized!")
                self._copy_attributes_from_existing(cached)
                return

            self._baked_options = baked_options
            self._baked_path = (
                _get_latest_path_baked_data(name, use_v0=baked_options[1])
                if baked_options is not None and baked_options[0]
                else None
            )
            if cached is not None and cached._baked_path == self._baked_path:
                cached._baked_options = baked_options
                self._copy_attributes_from_existing(cached)
                return

            self.name: str = name
            alias = kwargs.pop("alias", _default_alias_from_name(name))
            self.alias: str = existing.alias if existing is not None else alias
            self.exists: bool = False
            self.is_view: bool = False

            if self._baked_path is not None:
                logger.debug("Using baked version of dataset...")
                self.generator: Callable[..., None] = partial(
                    _generate_baked_dataset_view, name, self._baked_path
                )
                self.is_baked = True

            else:
                self.generator = partial(
                    nudb_database._dataset_generators[name], *args, **kwargs
                )
                self.is_baked = False

            self._select = "*"
            self._where = ""
            self._limit = ""
            self._sample = ""
            self._join = ""
            self._join_type = ""
            self._join_as = ""
            self._using = ""
            self._as = ""
            self._on = ""

            if attach_using_init:  # Setting the default to `True` may be a bad idea...
                logger.info("Initializing dataset!")
                self._attach()

    def __str__(self) -> str:
        """Get string representation of NUDB dataset."""
        query = self._get_query(check_validity=False)

        return f"""
NUDB DATASET:
    name:     {self.name}
    alias:    {self.alias}
    exists:   {self.exists}
    is_view:  {self.is_view}
    is_baked: {self.is_baked}

QUERY:
    {_indent(query, indent_first = False)};
"""

    def __repr__(self) -> str:
        """Get string representation of NUDB dataset."""
        return self.__str__()

    @classmethod
    def from_parquet(
        cls,
        path: str | Path,
        name: str | None = None,
        force: bool = False,
        **kwargs: Any,
    ) -> "NudbData":
        """Create NudbData from parquet, adding its name to dataset provenance."""
        if isinstance(path, str):
            path = Path(path)
        elif not isinstance(path, Path):
            raise TypeError("path must be either a string or a pathlib.Path object!")

        if not path.is_file() or path.suffix.lower() != ".parquet":
            raise ValueError("path must point to a parquet file!")

        if not name:
            name = path.name.replace(".", "_").replace("-", "_").lower()

        alias = _default_alias_from_name(name)
        logger.info(f"Creating NudbData object with name='{name}'...")
        logger.debug(f"Creating NudbData object with alias={alias}...")

        if name in nudb_database._dataset_generators:
            if not force:
                raise ValueError(
                    f"Name {name} is already defined, if you really want to overwrite it pass `force=True`"
                )

            logger.warning(f"Overwriting existing dataset: {name}")
            nudb_database._datasets.pop(name, None)

            if alias in nudb_database._dataset_paths.keys():
                previous_paths = nudb_database._dataset_paths[alias]
                logger.warning(
                    f"Overwriting existing dataset input paths:\n{previous_paths}"
                )
                nudb_database._dataset_paths.pop(alias, None)

        def generator(alias: str, connection: db.DuckDBPyConnection) -> None:
            query = f"""
            CREATE OR REPLACE VIEW
                {alias} AS
            SELECT
                {_nudb_data_select_all(path, connection, dataset=name)}
            FROM
                {_nudb_read_parquet(path, alias)}
            """

            connection.execute(query)

        logger.debug("Attaching generator...")
        nudb_database._dataset_generators[name] = generator
        nudb_database._parquet_overrides.add(name)
        nudb_database._dataset_names = list(nudb_database._dataset_generators.keys())

        return cls(name=name, alias=alias, **kwargs)

    def _attach(self) -> None:
        paths = nudb_database._dataset_paths
        previous_paths = paths.pop(self.alias, None)
        try:
            self.generator(alias=self.alias, connection=nudb_database.get_connection())
        except Exception:
            paths.pop(self.alias, None)
            if previous_paths is not None:
                paths[self.alias] = previous_paths
            raise
        self.is_view = _is_view(self.alias)
        self.exists = _is_in_database(self.alias)

        if self.exists:
            nudb_database._datasets[self.name] = self
        else:
            logger.critical(f"Failed to attach {self.name} to database!")

    def get_available_cols(
        self,
    ) -> list[
        str | Any
    ]:  # always returns list[str] but mypy struggles with STRING_DTYPE
        """Get available columns in dataset."""
        if self.exists:
            return _fetch_string_column(
                f"DESCRIBE {self.alias}",
                "column_name",
            )
        else:
            logger.warning(f"{self.name} is not available in duckdb database!")
            return []

    def _copy_attributes_from_existing(self, other: "NudbData") -> None:
        self.name = other.name
        self.alias = other.alias
        self.is_view = other.is_view
        self.exists = other.exists
        self.generator = other.generator
        self._select = other._select
        self._where = other._where
        self._limit = other._limit
        self._sample = other._sample
        self._join = other._join
        self._join_type = other._join_type
        self._join_as = other._join_as
        self._using = other._using
        self._as = other._as
        self._on = other._on
        self.is_baked = other.is_baked
        self._baked_options = other._baked_options
        self._baked_path = other._baked_path

    def _check_query_validity(self) -> None:
        if self._join and not self._using and not self._on:
            raise ValueError(f"Missing USING/ON statement for {self._join_type} JOIN!")

        if self._using and not self._join:
            raise ValueError("Missing JOIN statement for USING statement!")

        if self._on and not self._join:
            raise ValueError("Missing JOIN statement for ON statement!")

        if self._using and self._on:
            raise ValueError(
                "The USING statement cannot be used at the same time as the ON statement!"
            )

    def _get_query(self, check_validity: bool = False) -> str:
        if check_validity:
            self._check_query_validity()

        # SELECT ... FROM ...
        query = f"SELECT\n    {self._select}\nFROM\n    {self.alias}"

        # AS
        if self._as:
            query += " AS " + self._as

        # <TYPE> JOIN ...
        if self._join and self._join_type:
            query += f"\n{self._join_type} JOIN {_indent(self._join, indent_first=False, indent_last=False)}"

            if self._join_as:
                query += " AS " + self._join_as

        # USING ...
        if self._using:
            query += f"\nUSING (\n{_indent(self._using)}\n)"

        if self._on:
            query += f"\nON\n{_indent(self._on)}"

        # WHERE ...
        if self._where:
            query += f"\nWHERE\n{_indent(self._where)}"

        # USING SAMPLE ...
        if self._sample:
            query += f"\nUSING SAMPLE\n{_indent(self._sample)}"

        # LIMIT ...
        if self._limit:
            query += f"\nLIMIT\n{_indent(self._limit)}"

        # SELECT
        #   ...
        # FROM
        #   ... AS ...
        # <TYPE> JOIN
        #   ...
        # USING (
        #   <keys>
        # )
        # WHERE
        #   ...
        # USING SAMPLE ...
        # LIMIT ...;
        return query

    def where(self, *exprs: str) -> "NudbData":
        """Specify (inner part) of the WHERE statement in SQL query."""
        expr = " AND ".join(exprs)

        out = copy.copy(self)
        out._where = expr

        return out

    def select(self, *exprs: str) -> "NudbData":
        """Specify (inner part) of the SELECT statement in SQL query."""
        expr = ", ".join(exprs)

        out = copy.copy(self)
        out._select = expr

        return out

    def select_distinct(self, *exprs: str) -> "NudbData":
        """Specify (inner part) of the SELECT DISTINCT statement in SQL query."""
        expr = ", ".join(exprs)
        return self.select("DISTINCT " + expr)

    def limit(self, expr: str | int) -> "NudbData":
        """Specify (inner part) of the LIMIT statement in SQL query."""
        out = copy.copy(self)
        out._limit = str(expr)
        return out

    def sample(self, expr: str | int | float, percent: bool = False) -> "NudbData":
        """Specify (inner part) of the USING SAMPLE statement in SQL query.

        Args:
            expr: Number of rows, or a percentage string such as "1%".
            percent: Interpret expr as a percentage of rows. Percentage samples
                use DuckDB's default system sampling and have approximate sizes.

        Returns:
            NudbData: A copy with the sample applied.
        """
        expr = str(expr).strip()
        if percent and not expr.endswith("%"):
            expr += "%"

        out = copy.copy(self)
        out._sample = expr
        return out

    def join(
        self,
        data: "str | pd.DataFrame | NudbData",
        how: str = "inner",
        as_name: str | None = None,
    ) -> "NudbData":
        """Specify (inner part) of the JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            how: A string indicator the join type.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.

        Raises:
            _BakedDatasetNotFoundError: A `FileNotFoundError` when a named dataset
                requires baked data and no eligible file exists.
            RequestException: If a request fails while initializing a named dataset.
            ValueError: If `how` is not a supported join type.
        """
        if isinstance(data, str):
            try:
                logger.debug("Checking if string is the name of an NUDB datasett")
                nudb_data = NudbData(data)

                logger.debug("Getting alias...")
                # Since it's the name of an NUDB datasett we can get the alias from the
                # NudbData object. When the user passes an NudbData object directly
                # we must get the query, but here the query should be default/empty
                expr = _indent(nudb_data.alias)
                _as = nudb_data._as

            except (_BakedDatasetNotFoundError, RequestException):
                raise
            except Exception:
                logger.debug("Using raw string...")
                expr = _indent(data)
                _as = ""

        elif isinstance(data, NudbData):
            # If the user passes an NudbData object, it might have some
            # query attributes, so we cannot use the raw alias
            logger.debug("Getting query from NudbData")
            expr = f"(\n{data._get_query(check_validity = True)}\n)"
            _as = data._as

        elif isinstance(data, pd.DataFrame):
            logger.debug("Registering pandas DataFrame in Database...")
            connection = nudb_database.get_connection()
            name = "_TMP_DATAFRAME_INPUT"
            _as = ""
            connection.register(name, data.copy())
            expr = _indent(name)

        if how.lower() not in JOIN_TYPES:
            raise ValueError(f"how must be one of: {list(JOIN_TYPES)}")

        out = copy.copy(self)
        out._join = expr
        out._join_type = how.upper()
        out._join_as = as_name if as_name is not None else _as

        return out

    def left_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the LEFT JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="left", as_name=as_name)

    def right_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the RIGHT JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="right", as_name=as_name)

    def inner_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the INNER JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="inner", as_name=as_name)

    def full_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the FULL JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="full", as_name=as_name)

    def cross_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the CROSS JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="cross", as_name=as_name)

    def self_join(
        self, data: "str | pd.DataFrame | NudbData", as_name: str = ""
    ) -> "NudbData":
        """Specify (inner part) of the SELF JOIN statement in SQL query.

        Args:
            data: Input data. Either an NudbData object, a string indicating the name
                  of the NudbData-datasett (e.g., "avslutta"), or a pandas DataFrame.
            as_name: Should the dataset be given an alias in the join (e.g., "T2")?

        Returns:
            NudbData: An NudbData object.
        """
        return self.join(data, how="self", as_name=as_name)

    def using(self, *exprs: str) -> "NudbData":
        """Specify (inner part) of the USING statement in SQL query."""
        expr = ", ".join(exprs)

        out = copy.copy(self)
        out._using = expr

        return out

    def on(self, *exprs: str) -> "NudbData":
        """Specify (inner part) of the ON statement in SQL query."""
        expr = " AND ".join(exprs)

        out = copy.copy(self)
        out._on = expr

        return out

    def as_name(self, expr: str) -> "NudbData":
        """Specify (inner part) of the AS statement in SQL query."""
        out = copy.copy(self)
        out._as = expr

        return out

    def df(self) -> pd.DataFrame:
        """Return dataset as a pandas DataFrame."""
        query = self._get_query(check_validity=True)
        result: pd.DataFrame = nudb_database.get_connection().sql(query).df()
        return result

    def sql(self, expr: str | None = None) -> Any:
        """Use sql method of database connection."""
        if expr is None:
            expr = self._get_query(check_validity=True)

        return nudb_database.get_connection().sql(expr)

    def execute(self, expr: str) -> Any:
        """Use execute method of database connection."""
        return nudb_database.get_connection().execute(expr)

    @property
    def input_paths(self) -> list[Path] | None:
        """Get input paths used to create data. Returned in the order they were read."""
        if self.alias in nudb_database._dataset_paths.keys():
            return nudb_database._dataset_paths[self.alias]
        else:
            return None

    def _bake(
        self,
        v0: bool = False,
        copy_metadata: bool = True,
        *,
        version_description: str | dict[str, str] | None = None,
        overwrite_from_metadata_systems: bool = False,
        use_vardef: bool = True,
    ) -> None:
        """Bake a NUDB dataset with a version description for the new version.

        Args:
            v0: Write the pre-publishing version, overwriting it if present.
            copy_metadata: Use the previous version's Datadoc as starting metadata.
            version_description: Bokmål text or a dictionary with Bokmål (nb) and
                optional English (en) and Nynorsk (nn) entries. An overwritten v0
                retains the description in its existing sidecar.
            overwrite_from_metadata_systems: Replace populated Datadoc fields
                or translations when new values are available.
            use_vardef: Retrieve variable definitions from Vardef.

        Raises:
            RuntimeError: If produkt is searchable or the database has cached produkt inputs.
        """
        produkt = Path(latest.PRODUKT)
        if produkt in latest.POSSIBLE_PATHS:
            raise RuntimeError(
                "Cannot bake while produkt paths are searchable. Call "
                "_hide_produkt_paths() before initializing NudbData. "
                "If you already initialized datasets, call reset_nudb_database() "
                "and recreate the dataset before baking."
            )

        produkt = produkt.resolve()
        for paths in nudb_database._dataset_paths.values():
            for cached_path in paths:
                if cached_path.resolve().is_relative_to(produkt):
                    raise RuntimeError(
                        f"Cannot bake with a cached produkt input: {cached_path}. "
                        "Call reset_nudb_database() and recreate the dataset before baking."
                    )

        path = _next_baked_path(self.name, datetime.date.today(), v0=v0)
        preserve_version_description = (
            v0 and path.is_file() and metadatapath_from_path(path).is_file()
        )
        description = (
            None
            if preserve_version_description
            else _parse_version_description(version_description)
        )
        logger.info(f"Writing baked data to {path}")
        _write_baked_parquet(self.sql(), path, self.name)

        logger.info("Writing metadata from config")
        previous = (
            _previous_baked_metadata(self.name, path, warn_if_missing=copy_metadata)
            if copy_metadata or description is not None
            else None
        )
        _initialize_datadoc(
            path,
            previous_metadata_path=previous,
            version_description=description,
            preserve_version_description=preserve_version_description,
            copy_metadata=copy_metadata,
            overwrite_from_metadata_systems=overwrite_from_metadata_systems,
            use_vardef=use_vardef,
        )


def _current_baked_options(name: str) -> tuple[bool, bool] | None:
    dataset = settings.datasets.get(name)
    if dataset is None or not dataset.baked or name in nudb_database._parquet_overrides:
        return None
    return settings.options.baked_data_use, settings.options.baked_data_use_v0


def _is_view(alias: str) -> bool:
    views = _fetch_string_column(
        "SELECT view_name FROM duckdb_views()",
        "view_name",
    )

    return alias in views


def _is_in_database(alias: str) -> bool:
    return _is_table(alias) or _is_view(alias)


def _is_table(alias: str) -> bool:
    tables = _fetch_string_column(
        "SHOW TABLES",
        "name",
    )

    return alias in tables


def _fetch_string_column(sql: str, column_name: str) -> list[str]:
    series = (
        nudb_database.get_connection().sql(sql).df()[column_name].astype(STRING_DTYPE)
    )
    return list(cast("pd.Series[str]", series))
