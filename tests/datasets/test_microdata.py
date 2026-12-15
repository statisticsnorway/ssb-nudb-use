import datetime
from collections.abc import Iterator
from pathlib import Path

import duckdb as db
import pandas as pd
import pytest
from nudb_config import settings

from nudb_use.datasets import NudbData
from nudb_use.datasets import nudb_database as database_module
from nudb_use.datasets.microdata import MicroData
from nudb_use.datasets.microdata import show_available_microdata_variables
from nudb_use.datasets.microdata_variables.registry import _microdata_generators
from nudb_use.datasets.utils import _default_alias_from_name
from nudb_use.variables import derive


@pytest.fixture
def microdata_sources(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[db.DuckDBPyConnection]:
    database = database_module.nudb_database
    with db.connect(":memory:") as connection:
        monkeypatch.setattr(database, "_connection", connection)
        monkeypatch.setattr(database, "_datasets", {})
        monkeypatch.setattr(settings.options, "baked_data_use", False)
        for name, query in {
            "igang": "SELECT 1 AS utd_hendelse_id, '2020' AS utd_skoleaar_start, 'a' AS snr, '100' AS fnr",
            "avslutta": """
                SELECT * FROM (VALUES
                    (2, DATE '2021-06-01', 'a', '101'), (3, NULL, 'b', '202')
                ) AS data(utd_hendelse_id, utd_aktivitet_slutt, snr, fnr)
            """,
            "eksamen": """
                SELECT * FROM (VALUES
                    (4, DATE '2022-06-01', 'c', '303'), (5, NULL, 'b', '202')
                ) AS data(utd_hendelse_id, uh_eksamen_dato, snr, fnr)
            """,
            "snrkat": """
                SELECT *, 'source' AS nudb_dataset_id FROM (VALUES
                    ('a', '100', '111'), ('a', '101', '111'), ('b', '202', '222')
                ) AS data(snr, fnr, fnr_naa)
            """,
            "utd_hoeyeste": """
                SELECT * FROM (VALUES
                    (3, 'a', '2025', '3', 'other'),
                    (2, 'a', '2021', NULL, 'other'),
                    (1, 'a', '2019', '1', 'other'),
                    (4, 'b', '2020', '2', 'other')
                ) AS data(utd_hendelse_id, snr, utd_hoeyeste_aar, utd_hoeyeste_nus2000, utd_studieland)
            """,
            "utd_foreldres_utdnivaa": """
                SELECT * FROM (VALUES
                    ('a','b','c','111111'), ('b',NULL,'a','222222'), ('c','a','b','2024')
                ) AS data(snr, mor_snr, far_snr, utd_hoeyeste_mor_nus2000)
            """,
        }.items():
            alias = _default_alias_from_name(name)
            connection.execute(f"CREATE TABLE {alias} AS {query}")
            monkeypatch.setitem(
                database._dataset_generators, name, lambda alias, connection: None
            )
        yield connection


def test_snrkat_mapping_directions(microdata_sources: db.DuckDBPyConnection) -> None:
    current = NudbData("_snrkat_snr2fnr").df()
    historical = NudbData("_snrkat_fnr2snr").df()[["fnr", "snr"]]

    assert sorted(current.itertuples(index=False, name=None)) == [
        ("a", "111"),
        ("b", "222"),
    ]
    assert sorted(historical.itertuples(index=False, name=None)) == [
        ("100", "a"),
        ("101", "a"),
        ("202", "b"),
    ]


@pytest.mark.parametrize(
    ("variable", "event_id", "expected_date"),
    [
        ("utd_aktivitet_slutt", 2, datetime.date(2021, 6, 1)),
        ("uh_eksamen_dato", 4, datetime.date(2022, 6, 1)),
    ],
)
def test_microdata_date_dependencies(
    microdata_sources: db.DuckDBPyConnection,
    variable: str,
    event_id: int,
    expected_date: datetime.date,
) -> None:
    assert variable in show_available_microdata_variables()

    data = MicroData(variable)
    result = microdata_sources.execute(
        f"SELECT utd_hendelse_id, {variable}, "
        f"utd_hendelse_dato_start, utd_hendelse_dato_slutt FROM {data.alias}"
    ).fetchall()

    assert result == [(event_id, expected_date, None, None)]


def test_microdata_source_without_fnr_column(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    alias = _default_alias_from_name("igang")
    microdata_sources.execute(f"ALTER TABLE {alias} DROP COLUMN fnr")

    result = MicroData("fnr").df().set_index("utd_hendelse_id")

    assert result.loc[1, "fnr"] == "111"


def test_microdata_record_type_keeps_event_identifier(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    result = MicroData("utd_record_type").df().set_index("utd_hendelse_id")

    assert "fnr" not in result.columns
    assert set(result.index) == {1, 2, 3, 4, 5}


def test_microdata_fnr_without_mapping_or_original_is_omitted(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    alias = _default_alias_from_name("igang")
    microdata_sources.execute(
        f"INSERT INTO {alias} VALUES (6, '2020', 'unknown', NULL)"
    )

    result = MicroData("fnr").df()

    assert 6 not in result["utd_hendelse_id"].tolist()
    assert not result["fnr"].isna().any()


def test_microdata_physical_float_nan_is_omitted(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    alias = _default_alias_from_name("igang")
    variable = "uh_eksamen_studpoeng"
    microdata_sources.execute(f"ALTER TABLE {alias} ADD COLUMN {variable} DOUBLE")
    microdata_sources.execute(f"UPDATE {alias} SET {variable} = 'NaN'::DOUBLE")
    microdata_sources.execute(f"""
        INSERT INTO {alias} VALUES
            (6, '2020', 'a', '100', NULL),
            (7, '2020', 'a', '100', 0.0),
            (8, '2020', 'a', '100', 1.0)
    """)

    result = MicroData(variable).df()

    assert sorted(result[variable].tolist()) == [0.0, 1.0]


def test_fixed_fnr_keeps_undated_events_and_falls_back(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    data = MicroData("fnr")
    assert data.sql().order("utd_hendelse_id").fetchall() == [
        (1, "111", None, None),
        (2, "111", None, None),
        (3, "222", None, None),
        (4, "303", None, None),
        (5, "222", None, None),
    ]
    assert list(map(str, data.sql().types[-2:])) == ["DATE", "DATE"]


def test_event_id_only_required_for_contributing_sources(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    microdata_sources.execute("ALTER TABLE nudb_data_igang DROP COLUMN utd_hendelse_id")
    assert len(MicroData("uh_eksamen_dato").df()) == 1
    with pytest.raises(ValueError, match="utd_hendelse_id"):
        MicroData("utd_skoleaar_start")


def test_highest_education_intervals(microdata_sources: db.DuckDBPyConnection) -> None:
    date = datetime.date
    microdata_sources.execute("""
        INSERT INTO nudb_data_utd_hoeyeste VALUES (5, 'c', '2023', '4', 'other')
    """)
    result = (
        MicroData("utd_hoeyeste_nus2000").sql().order("fnr, utd_hendelse_dato_start")
    )
    assert result.fetchall() == [
        ("111", "1", date(2019, 10, 1), date(2021, 9, 30)),
        ("111", "3", date(2025, 10, 1), None),
        ("222", "2", date(2020, 10, 1), None),
    ]
    assert len(MicroData("utd_hoeyeste_aar").df()) == 4


def test_highest_education_event_link(microdata_sources: db.DuckDBPyConnection) -> None:
    name = "utd_hendelse_id_utd_hoyeste"
    assert name in show_available_microdata_variables()
    link = MicroData(name)
    years = MicroData("utd_hoeyeste_aar")
    events = MicroData("utd_record_type")
    assert link.get_available_cols() == [
        "fnr",
        name,
        "utd_hendelse_dato_start",
        "utd_hendelse_dato_slutt",
    ]
    assert microdata_sources.sql(f"""
        SELECT link.fnr, years.utd_hoeyeste_aar, link.{name}, events.utd_record_type
        FROM {link.alias} AS link
        JOIN {years.alias} AS years
          ON link.fnr = years.fnr
         AND link.utd_hendelse_dato_start = years.utd_hendelse_dato_start
         AND link.utd_hendelse_dato_slutt IS NOT DISTINCT FROM years.utd_hendelse_dato_slutt
        JOIN {events.alias} AS events ON link.{name} = events.utd_hendelse_id
        ORDER BY link.{name}
    """).fetchall() == [
        ("111", "2019", 1, "igang"),
        ("111", "2021", 2, "avslutta"),
        ("111", "2025", 3, "avslutta"),
        ("222", "2020", 4, "eksamen"),
    ]


def test_shared_column_uses_event_sources(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    microdata_sources.execute(
        "ALTER TABLE nudb_data_avslutta ADD COLUMN utd_studieland VARCHAR DEFAULT ''"
    )
    assert MicroData("utd_studieland").sql().order("utd_hendelse_id").fetchall() == [
        (2, "", None, None),
        (3, "", None, None),
    ]


def test_only_event_link_requires_event_ids(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    microdata_sources.execute(
        "UPDATE nudb_data_utd_hoeyeste SET utd_hendelse_id = NULL"
    )
    with pytest.raises(ValueError, match="utd_hendelse_id"):
        MicroData("utd_hendelse_id_utd_hoyeste")
    assert len(MicroData("utd_hoeyeste_aar").df()) == 4


def test_parent_snapshot_and_mapping(microdata_sources: db.DuckDBPyConnection) -> None:
    ref = datetime.date(2025, 10, 1)
    assert MicroData("mor_fnr").sql().fetchall() == [("111", "222", ref, ref)]
    assert MicroData("far_fnr").sql().fetchall() == [("222", "111", ref, ref)]
    assert MicroData("utd_hoeyeste_mor_nus2000").sql().order("fnr").fetchall() == [
        ("111", "111111", ref, ref),
        ("222", "222222", ref, ref),
    ]


def test_person_fixed_date(
    microdata_sources: db.DuckDBPyConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    microdata_sources.execute("UPDATE nudb_data_avslutta SET utd_hendelse_id=NULL")
    variable = "vg_foerste_fullfoert_dato"
    date = datetime.date(2020, 3, 1)
    monkeypatch.setattr(
        derive, variable, lambda df: df.assign(vg_foerste_fullfoert_dato=date)
    )
    assert MicroData(variable).sql().order("fnr").fetchall() == [
        ("111", date, None, None),
        ("222", date, None, None),
    ]


@pytest.mark.parametrize("other", [None, False, True])
def test_person_conflicts(
    microdata_sources: db.DuckDBPyConnection,
    monkeypatch: pytest.MonkeyPatch,
    other: bool | None,
) -> None:
    variable = "vg_foerste_fullfoert_dato"

    def values(df: pd.DataFrame) -> pd.DataFrame:
        return pd.DataFrame({"snr": ["a", "a"], variable: [False, other]})

    monkeypatch.setattr(derive, variable, values)
    if other:
        with pytest.raises(ValueError, match="Conflicting"):
            MicroData(variable)
    else:
        assert MicroData(variable).sql().fetchall() == [("111", False, None, None)]


def test_delivery_variables_and_csv(
    microdata_sources: db.DuckDBPyConnection, tmp_path: Path
) -> None:
    available = show_available_microdata_variables()
    assert not {
        "snr",
        "mor_snr",
        "far_snr",
        "nudb_dataset_id",
        "utd_hendelse_id",
    }.intersection(available)
    data = MicroData("mor_fnr")
    path = tmp_path / "mor.csv"
    data.to_csv(path)
    assert path.read_text().splitlines() == [
        "fnr,nudb_mor_fnr,utd_hendelse_dato_start,utd_hendelse_dato_slutt",
        "111,222,2025-10-01,2025-10-01",
    ]
    assert "mor_fnr" in data.df().columns


def test_microdata_excludes_pers_variables() -> None:
    assert not any(
        name.startswith("pers_") for name in show_available_microdata_variables()
    )
    for name in ("pers_kjoenn", "pers_aar_16", "pers_invkat"):
        with pytest.raises(ValueError, match="Unrecognized Microdata Variable"):
            MicroData(name)


def test_person_derivation_requires_both_relevance_and_snr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    name = "vg_foerste_fullfoert_dato"
    metadata = settings.variables[name]
    assert name in _microdata_generators()
    monkeypatch.setattr(metadata, "derived_relevant_datasets", None)
    assert name not in _microdata_generators()
    monkeypatch.setattr(metadata, "derived_relevant_datasets", ["utd_person"])
    monkeypatch.setattr(metadata, "derived_join_keys", ["snr", "nus2000"])
    assert name not in _microdata_generators()


def test_event_derivation_uses_only_relevant_sources(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    microdata_sources.execute("""
        ALTER TABLE nudb_data_igang ADD COLUMN utd_utdanningstype VARCHAR DEFAULT '400';
        ALTER TABLE nudb_data_igang ADD COLUMN utd_datakilde VARCHAR DEFAULT '11';
        ALTER TABLE nudb_data_avslutta ADD COLUMN utd_utdanningstype VARCHAR DEFAULT '311';
        ALTER TABLE nudb_data_avslutta ADD COLUMN utd_datakilde VARCHAR DEFAULT '11';
        UPDATE nudb_data_avslutta SET utd_utdanningstype = '999' WHERE utd_hendelse_id = 2;
        UPDATE nudb_data_eksamen SET utd_hendelse_id = NULL;
    """)
    rows = MicroData("uh_univ_eller_hoegskole").sql().order("utd_hendelse_id")
    assert rows.fetchall() == [(1, "1", None, None), (3, "2", None, None)]


def test_event_derivation_resolves_dependencies_and_checks_ids(
    microdata_sources: db.DuckDBPyConnection,
) -> None:
    for name in ("igang", "avslutta", "eksamen"):
        microdata_sources.execute(f"""
            ALTER TABLE nudb_data_{name} ADD COLUMN utd_skolekom VARCHAR DEFAULT '0301';
            ALTER TABLE nudb_data_{name} ADD COLUMN nus2000 VARCHAR DEFAULT '200000';
        """)
    microdata_sources.execute("UPDATE nudb_data_igang SET utd_skolekom = '2599'")
    rows = MicroData("gr_ergrunnskole_registrering").sql().order("utd_hendelse_id")
    assert rows.fetchall() == [
        (1, False, None, None),
        (2, True, None, None),
        (3, True, None, None),
    ]
    assert len(MicroData("utd_erutland").df()) == 5
    microdata_sources.execute("UPDATE nudb_data_avslutta SET utd_hendelse_id = NULL")
    with pytest.raises(ValueError, match="utd_hendelse_id"):
        MicroData("vg_ervgo_registrering")
