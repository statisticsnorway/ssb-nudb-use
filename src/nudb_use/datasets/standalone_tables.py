import duckdb as db

from nudb_use.datasets.utils import _generate_generic_view


def _generate_gr_karakterer_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    _generate_generic_view("gr_karakterer", alias, connection)


def _generate_gr_nasjprov_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    _generate_generic_view("gr_nasjprov", alias, connection)


def _generate_vg_karakterer_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    _generate_generic_view("vg_karakterer", alias, connection)


def _generate_vg_vitnemaal_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    _generate_generic_view("vg_vitnemaal", alias, connection)


def _generate_vg_vitnemaal_karakterer_view(
    alias: str, connection: db.DuckDBPyConnection
) -> None:
    _generate_generic_view("vg_vitnemaal_karakterer", alias, connection)
