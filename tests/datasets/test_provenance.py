from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import duckdb as db
import pandas as pd
import pytest
from nudb_config import settings

from nudb_use.datasets import NudbData
from nudb_use.datasets import bof
from nudb_use.datasets import nudb_database as database_module
from nudb_use.datasets.microdata import MicroData
from nudb_use.datasets.microdata import show_available_microdata_variables
from nudb_use.datasets.nudb_database import _NudbDatabase
from nudb_use.paths import latest
from nudb_use.variables import derive


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch) -> _NudbDatabase:
    database = _NudbDatabase()
    monkeypatch.setattr(settings.options, "baked_data_use", False)
    monkeypatch.setattr(database_module, "nudb_database", database)
    monkeypatch.setattr("nudb_use.datasets.nudb_data.nudb_database", database)
    monkeypatch.setattr(
        "nudb_use.datasets.microdata_variables.first_class_variables.AVAILABLE_VARIABLES",
        None,
    )
    return database


def _input(database: _NudbDatabase, name: str, frame: pd.DataFrame) -> None:
    table = f"input_{name}"
    database.get_connection().register(table, frame)

    def generator(alias: str, connection: db.DuckDBPyConnection) -> None:
        connection.execute(f"CREATE VIEW {alias} AS SELECT * FROM {table}")

    database._dataset_generators[name] = generator


def test_hoeyeste_retains_provenance_of_selected_event(database: _NudbDatabase) -> None:
    _input(
        database,
        "eksamen_avslutta_hoeyeste",
        pd.DataFrame(
            {
                "snr": ["1000001", "1000001"],
                "nus2000": ["411101", "711101"],
                "utd_aktivitet_slutt": pd.to_datetime(["2010-06-01", "2010-06-01"]),
                "uh_eksamen_dato": pd.Series(
                    pd.NaT, index=range(2), dtype="datetime64[ns]"
                ),
                "uh_eksamen_studpoeng": [0, 0],
                "uh_gruppering_nus": ["99", "99"],
                "utd_klassetrinn": ["13", "18"],
                "utd_skoleaar_start": ["2009", "2009"],
                "utd_rectype": ["4", "4"],
                "utd_studieland": ["000", "000"],
                "utd_datakilde": ["04", "04"],
                "utd_hendelse_id": [1, 2],
                "nudb_dataset_id": ["lower_source", "winning_source"],
            }
        ),
    )

    highest = NudbData("utd_hoeyeste").df()
    assert highest["utd_hendelse_id"].tolist() == [2]
    assert highest["utd_foerste_aar"].tolist() == ["2010"]
    assert highest["nudb_dataset_id"].tolist() == ["winning_source>utd_hoeyeste"]
    latest = NudbData("utd_hoeyeste_last").df()
    assert latest["last_utd_hoeyeste_aar"].tolist() == ["2010"]
    assert latest["nudb_dataset_id"].tolist() == [
        "winning_source>utd_hoeyeste>utd_hoeyeste_last"
    ]


@pytest.mark.parametrize("exam_id", [None, 12345678901234567])
def test_hoeyeste_with_legacy_parquet_sources(
    database: _NudbDatabase,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    exam_id: int | None,
) -> None:
    monkeypatch.setattr(latest, "POSSIBLE_PATHS", [tmp_path])
    exams = pd.DataFrame(
        {
            "snr": ["Exa1234"],
            "nus2000": "611101",
            "uh_institusjon_id": "1",
            "utd_skoleaar_start": "2025",
            "uh_studienivaa": "1",
            "uh_eksamen_ergjentak": False,
            "orgnrbed": "1",
            "orgnr_foretak": "2",
            "uh_antall_deleksamener": 1,
            "uh_antall_deleksamener_bestatt": 1,
            "fnr": "1",
            "uh_eksamen_dato": pd.Timestamp("2026-06-01"),
            "uh_eksamen_karakter": "A",
            "uh_eksamen_studpoeng": 120,
            "utd_datakilde": "04",
        }
    )
    if exam_id is not None:
        exams["utd_hendelse_id"] = pd.Series([exam_id], dtype="Int64")
    exams.to_parquet(tmp_path / "eksamen_p2026-06-01_v1.parquet", index=False)
    completions = pd.DataFrame(
        {
            "snr": ["Grad123"],
            "nus2000": "611101",
            "utd_skoleaar_start": "2025",
            "utd_aktivitet_slutt": pd.Timestamp("2026-06-01"),
            "utd_klassetrinn": "16",
            "utd_fullfoertkode": "8",
            "utd_datakilde": "04",
            "utd_studieland": "000",
        }
    )
    completions.to_parquet(tmp_path / "avslutta_p2026-06-01_v1.parquet", index=False)
    pd.DataFrame({"snr": ["Iga1234"], "nudb_dataset_id": ["source"]}).to_parquet(
        tmp_path / "igang_p2026-06-01_v1.parquet", index=False
    )
    _input(
        database,
        "nuskat",
        pd.DataFrame(
            {
                "nus2000": ["611101"],
                "utd_klassetrinn_lav_nus": ["16"],
                "uh_gruppering_nus": ["99"],
            }
        ),
    )

    igang = NudbData("igang").df()
    assert igang["utd_hendelse_id"].isna().all()
    assert igang["nudb_dataset_id"].tolist() == ["source>igang"]

    highest = NudbData("utd_hoeyeste").df().set_index("snr")
    event_ids = highest["utd_hendelse_id"]
    assert str(event_ids.dtype) == "UInt64"
    assert pd.isna(event_ids["Grad123"])
    if exam_id is None:
        assert pd.isna(event_ids["Exa1234"])
    else:
        assert event_ids["Exa1234"] == exam_id
    assert highest["nudb_dataset_id"].to_dict() == {
        "Exa1234": "eksamen>eksamen_aggregated>eksamen_hoeyeste>eksamen_avslutta_hoeyeste>utd_hoeyeste",
        "Grad123": "avslutta>avslutta_fullfoert>eksamen_avslutta_hoeyeste>utd_hoeyeste",
    }


def test_hoeyeste_filters_invalid_snr_from_exams_and_completions(
    database: _NudbDatabase,
) -> None:
    invalid = [
        None,
        "",
        "123456",
        "123-567",
        " Grad123 ",
        "123e4567-e89b-42d3-a456-426614174000",
    ]
    exams = pd.DataFrame(
        {
            "snr": ["Exa1234", *invalid],
            "nus2000": "611101",
            "utd_skoleaar_start": "2025",
            "uh_eksamen_dato": pd.Timestamp("2026-06-01"),
            "uh_eksamen_studpoeng": 120,
            "uh_eksamen_ergjentak": False,
            "utd_datakilde": "04",
            "nudb_dataset_id": "exam",
            "utd_hendelse_id": 1,
        }
    )
    _input(database, "eksamen_aggregated", exams)
    _input(
        database,
        "nuskat",
        pd.DataFrame(
            {
                "nus2000": ["611101"],
                "utd_klassetrinn_lav_nus": ["16"],
                "uh_gruppering_nus": ["99"],
            }
        ),
    )
    _input(
        database,
        "avslutta_fullfoert",
        pd.DataFrame(
            {
                "snr": ["Grad123", *invalid],
                "nus2000": "611101",
                "utd_skoleaar_start": "2025",
                "utd_aktivitet_slutt": pd.Timestamp("2026-06-01"),
                "utd_klassetrinn": "16",
                "utd_fullfoertkode": "8",
                "uh_gruppering_nus": "99",
                "utd_datakilde": "04",
                "utd_studieland": "000",
                "nudb_dataset_id": "completion",
                "utd_hendelse_id": 2,
            }
        ),
    )

    assert NudbData("eksamen_hoeyeste").df()["snr"].tolist() == ["Exa1234"]
    for name in ("eksamen_avslutta_hoeyeste", "utd_hoeyeste", "utd_hoeyeste_last"):
        assert sorted(NudbData(name).df()["snr"]) == ["Exa1234", "Grad123"]


def test_parental_education_uses_completion_and_exam_records(
    database: _NudbDatabase,
) -> None:
    _input(
        database,
        "avslutta_fullfoert",
        pd.DataFrame(
            {
                "snr": ["1000001", "1000001"],
                "nus2000": ["411101", "611101"],
                "utd_skoleaar_start": ["2025", "2026"],
                "utd_aktivitet_slutt": pd.to_datetime(["2026-06-01", "2026-10-01"]),
                "utd_klassetrinn": ["13", "16"],
                "utd_fullfoertkode": ["8", "8"],
                "uh_gruppering_nus": ["99", "99"],
                "utd_datakilde": ["04", "04"],
                "utd_studieland": ["000", "000"],
                "utd_hendelse_id": [1, 2],
                "nudb_dataset_id": ["completed_2025", "completed_2026"],
            }
        ),
    )
    _input(
        database,
        "eksamen_hoeyeste",
        pd.DataFrame(
            {
                "snr": ["1000002"],
                "nus2000": ["611101"],
                "utd_skoleaar_start": ["2026"],
                "uh_eksamen_dato": pd.to_datetime(["2026-09-01"]),
                "uh_eksamen_studpoeng": [120],
                "uh_gruppering_nus": ["99"],
                "utd_datakilde": ["04"],
                "utd_klassetrinn": ["16"],
                "utd_hendelse_id": [3],
                "nudb_dataset_id": ["exam_2026"],
            }
        ),
    )
    _input(
        database,
        "slekt_snr",
        pd.DataFrame(
            {"snr": ["child"], "far_snr": ["1000001"], "mor_snr": ["1000002"]}
        ),
    )
    _input(
        database,
        "freg_situttak",
        pd.DataFrame(
            {
                "snr": ["child"],
                "foedselsdato": pd.to_datetime(["2012-01-01"]),
                "nudb_dataset_id": ["freg"],
            }
        ),
    )

    highest = NudbData("utd_hoeyeste").df()
    assert sorted(highest["utd_hendelse_id"]) == [1, 2, 3]

    parental = NudbData("utd_foreldres_utdnivaa").df()
    assert parental["pers_aar_16"].tolist() == ["2027"]
    assert parental["utd_hoeyeste_far_nus2000"].notna().all()
    assert parental["utd_hoeyeste_mor_nus2000"].notna().all()


@pytest.mark.parametrize(
    ("father_rank", "mother_rank", "winner"),
    [
        ("9", "5", "father"),
        ("5", "9", "mother"),
        ("5", "5", "mother"),
        (None, "5", "mother"),
        ("5", None, "father"),
        (None, None, None),
    ],
)
def test_parent_provenance_follows_winning_education(
    database: _NudbDatabase,
    father_rank: str | None,
    mother_rank: str | None,
    winner: str | None,
) -> None:
    _input(
        database,
        "slekt_snr",
        pd.DataFrame({"snr": ["child"], "far_snr": ["father"], "mor_snr": ["mother"]}),
    )
    _input(
        database,
        "_snr2alder16",
        pd.DataFrame(
            {
                "snr": ["child"],
                "pers_foedselsdato": pd.to_datetime(["1994-01-01"]),
                "pers_aar_16": [2010],
            }
        ),
    )
    parents = pd.DataFrame(
        {
            "snr": ["father", "mother", "father", "mother"],
            "utd_hoeyeste_nus2000": ["father_code", "mother_code", "future", "future"],
            "utd_hoeyeste_rangering": pd.Series(
                [father_rank, mother_rank, "99", "99"], dtype="string"
            ),
            "utd_hoeyeste_aar": [2009, 2009, 2020, 2020],
            "utd_foerste_aar": [2009] * 4,
            "nudb_dataset_id": [
                "father_source",
                "mother_source",
                "future_source",
                "future_source",
            ],
        }
    )
    parents = parents[parents["utd_hoeyeste_rangering"].notna()]
    _input(database, "utd_hoeyeste", parents)

    result = NudbData("utd_foreldres_utdnivaa").df()
    if winner is None:
        assert result["utd_foreldres_utdnivaa_16aar_nus2000"].isna().all()
        assert result["nudb_dataset_id"].tolist() == [
            "no-parent-education-hoeyeste>utd_foreldres_utdnivaa"
        ]
    else:
        assert result["utd_foreldres_utdnivaa_16aar_nus2000"].tolist() == [
            f"{winner}_code"
        ]
        assert result["nudb_dataset_id"].tolist() == [
            f"{winner}_source>utd_foreldres_utdnivaa"
        ]


def test_identifier_mapping_keeps_one_row_per_pair(database: _NudbDatabase) -> None:
    _input(
        database,
        "snrkat",
        pd.DataFrame(
            {
                "fnr": ["person", "person"],
                "snr": ["1", "1"],
                "nudb_dataset_id": ["source_b", "source_a"],
            }
        ),
    )
    assert NudbData("_snrkat_fnr2snr").df().to_dict("list") == {
        "fnr": ["person"],
        "snr": ["1"],
        "nudb_dataset_id": ["source_a>_snrkat_fnr2snr"],
    }


def test_bokommune_provenance_follows_selected_residence(
    database: _NudbDatabase,
) -> None:
    _input(database, "_snrkat_fnr2snr", pd.DataFrame({"fnr": ["person"], "snr": ["1"]}))
    _input(
        database,
        "bokommune_16aar_fnr",
        pd.DataFrame(
            {
                "fnr": ["person", "person"],
                "komm_nr": ["0301", "1103"],
                "innflyttingsdato": pd.to_datetime(["2000-01-01", "2001-01-01"]),
                "alderu_ved_innflytting": [15, 16],
                "nudb_dataset_id": ["older_residence", "newer_residence"],
            }
        ),
    )
    result = NudbData("bokommune_16aar_snr").df()
    assert result["komm_nr"].tolist() == ["1103"]
    assert result["nudb_dataset_id"].tolist() == ["newer_residence>bokommune_16aar_snr"]


def test_age_view_preserves_population_source(database: _NudbDatabase) -> None:
    _input(database, "utd_hoeyeste", pd.DataFrame({"utd_hoeyeste_aar": [2025]}))
    _input(
        database,
        "freg_situttak",
        pd.DataFrame(
            {
                "snr": ["1"],
                "foedselsdato": pd.to_datetime(["1990-01-01"]),
                "nudb_dataset_id": ["population_source"],
            }
        ),
    )
    result = NudbData("_snr2alder16").df()
    assert result["nudb_dataset_id"].tolist() == ["population_source>_snr2alder16"]
    assert result["pers_foedselsaar"].tolist() == ["1990"]
    assert result["pers_foedselsdato"].dtype == "datetime64[s]"


def test_bu_igang_starts_fresh_provenance(database: _NudbDatabase) -> None:
    _input(
        database,
        "igang",
        pd.DataFrame(
            {
                "snr": ["1000001"],
                "nus2000": ["411101"],
                "utd_skoleaar_start": ["2010"],
                "uh_erhovedaktivitet": [True],
                "fa_erhovedaktivitet": [False],
                "vg_erhovedaktivitet": [False],
                "nudb_dataset_id": ["source_igang"],
            }
        ),
    )
    _input(
        database,
        "avslutta",
        pd.DataFrame({"snr": ["1000001"], "utd_skoleaar_start": ["2010"]}),
    )
    _input(database, "eksamen", pd.DataFrame({"snr": ["1000001"]}))
    _input(
        database,
        "utd_hoeyeste",
        pd.DataFrame(
            {
                "snr": ["1000001"],
                "utd_hoeyeste_nus2000": ["411101"],
                "utd_hoeyeste_aar": ["2010"],
            }
        ),
    )
    result = NudbData("bu_igang", from_year=2010, to_year=2010).df()
    assert result["nudb_dataset_id"].tolist() == [
        "cross-row-aggregate-igang-avslutta-eksamen-utd_hoeyeste>bu_igang"
    ]
    assert result["bu_2010"].tolist() == ["411101"]


def test_nuskat_starts_with_klass_origin(
    database: _NudbDatabase, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "klass.KlassClassification",
        lambda _id: SimpleNamespace(
            get_codes=lambda: SimpleNamespace(
                data=pd.DataFrame({"code": ["411101"], "name": ["Education"]})
            )
        ),
    )
    for variable in (
        "uh_gruppering_nus",
        "utd_klassetrinn_lav_nus",
        "utd_klassetrinn_hoey_nus",
    ):
        monkeypatch.setattr(derive, variable, lambda frame: frame)
    assert NudbData("nuskat").df()["nudb_dataset_id"].tolist() == [
        "nus2000-from-klass>nuskat"
    ]


@pytest.mark.parametrize("source", ["igang", "avslutta", "eksamen"])
def test_microdata_rejects_a_source_with_null_event_ids(
    database: _NudbDatabase, source: str
) -> None:
    for name in ("igang", "avslutta", "eksamen"):
        event_ids = [1, None if name == source else 2]
        _input(
            database,
            name,
            pd.DataFrame({"utd_hendelse_id": pd.array(event_ids, dtype="UInt64")}),
        )

    with pytest.raises(
        ValueError, match=rf"Dataset '{source}' contains NULL event IDs"
    ):
        MicroData("utd_record_type")


def test_microdata_source_priority(
    database: _NudbDatabase,
) -> None:
    for event_id, name in enumerate(("igang", "avslutta", "eksamen"), start=1):
        _input(
            database,
            name,
            pd.DataFrame(
                {
                    "utd_hendelse_id": [event_id],
                    "nudb_dataset_id": [f"original_{name}"],
                    "utd_studieland": ["000"],
                    "utd_skoleaar_start": ["2010"],
                    "utd_aktivitet_slutt": pd.to_datetime(["2010-06-01"]),
                    "uh_eksamen_dato": pd.to_datetime(["2010-06-01"]),
                    "snr": ["1000001"],
                }
            ),
        )
    available = show_available_microdata_variables()
    assert {
        "utd_erutland",
        "vg_foerste_fullfoert_dato",
        "utd_hendelse_id_utd_hoeyeste",
    } <= set(available)
    for name in ("nudb_dataset_id", "snr", "pers_kjoenn", "utd_hendelse_id"):
        assert name not in available
        with pytest.raises(ValueError, match="Unrecognized"):
            MicroData(name)
    records = MicroData("utd_record_type").df()
    assert "nudb_dataset_id" not in records.columns
    assert records["utd_hendelse_dato_start"].tolist() == [""] * 3
    assert records["utd_hendelse_dato_slutt"].tolist() == [""] * 3
    # This column also exists on BU. Event data must take precedence.
    events = MicroData("utd_studieland").df().sort_values("utd_hendelse_id")
    assert events["utd_hendelse_id"].tolist() == [1, 2, 3]
    assert events["utd_hendelse_dato_start"].tolist() == [
        "2010-08-01",
        "2010-06-01",
        "2010-06-01",
    ]
    assert events["utd_hendelse_dato_slutt"].tolist() == [""] * 3


def test_microdata_fnr_matches_person_identifiers(database: _NudbDatabase) -> None:
    _input(
        database,
        "snrkat",
        pd.DataFrame({"snr": ["a", "a", "b"], "fnr_naa": ["001", "001", None]}),
    )
    for i, source in enumerate(("igang", "avslutta", "eksamen")):
        _input(
            database,
            source,
            pd.DataFrame(
                {
                    "utd_hendelse_id": [i, i + 3, i + 6],
                    "snr": ["a", "b", "unmapped"],
                    "fnr": ["old" if i == 0 else None, "002", "003"],
                    "utd_skoleaar_start": ["2020"] * 3,
                    "utd_aktivitet_slutt": pd.to_datetime(["2021-06-01"] * 3),
                    "uh_eksamen_dato": pd.NaT,
                }
            ),
        )
    assert MicroData("fnr").sql().order("utd_hendelse_id").fetchall() == [
        (0, "001", "2020-08-01", ""),
        (1, "001", "2021-06-01", ""),
        (2, "001", "", ""),
    ]


@pytest.mark.parametrize("with_orgnrbed", [True, False])
def test_microdata_bof_optional_orgnrbed(
    database: _NudbDatabase, with_orgnrbed: bool
) -> None:
    _input(
        database,
        "_bof_eierforhold",
        pd.DataFrame(
            {
                "orgnr_foretak": ["111111111", "222222222"],
                "orgnrbed": ["333333333", "444444444"],
                "bof_eierforhold": ["1", "4"],
            }
        ),
    )
    for name in ("avslutta", "eksamen"):
        _input(database, name, pd.DataFrame({"utd_hendelse_id": [99]}))
    events = pd.DataFrame(
        {
            "utd_hendelse_id": [1, 2, 3],
            "utd_skoleaar_start": ["2020"] * 3,
            "orgnr_foretak": ["111111111", "999999999", None],
        }
    )
    if with_orgnrbed:
        events["orgnrbed"] = "444444444"
    _input(database, "igang", events)

    expected = [(1, "1", "2020-08-01", "")]
    if with_orgnrbed:
        expected.extend([(2, "4", "2020-08-01", ""), (3, "4", "2020-08-01", "")])
    result = MicroData("bof_eierforhold").sql().order("utd_hendelse_id")
    assert result.fetchall() == expected

    # User files may supply orgnrbed, but only orgnr_foretak is required.
    columns = ["orgnr_foretak", "orgnrbed"] if with_orgnrbed else ["orgnr_foretak"]
    supplied = pd.read_parquet(BytesIO(events[columns].to_parquet(index=False)))
    direct = derive.bof_eierforhold(supplied.copy())
    batch = derive.derive_variables(supplied.copy(), ["bof_eierforhold"])
    expected_values = ["1", "4", "4"] if with_orgnrbed else ["1"]
    assert direct["bof_eierforhold"].dropna().tolist() == expected_values
    assert batch["bof_eierforhold"].dropna().tolist() == expected_values


def test_microdata_rejects_duplicate_derived_events(
    database: _NudbDatabase, monkeypatch: pytest.MonkeyPatch
) -> None:
    for i, name in enumerate(("igang", "avslutta", "eksamen")):
        _input(
            database,
            name,
            pd.DataFrame(
                {
                    "utd_hendelse_id": [i],
                    "utd_skolekom": ["0301"],
                    "utd_skoleaar_start": ["2020"],
                    "utd_aktivitet_slutt": pd.NaT,
                    "uh_eksamen_dato": pd.NaT,
                }
            ),
        )

    def duplicate(df: pd.DataFrame) -> pd.DataFrame:
        return pd.concat([df, df]).assign(utd_erutland=False)

    monkeypatch.setattr(derive, "utd_erutland", duplicate)
    with pytest.raises(
        ValueError, match=r"utd_hendelse_id is not unique.*utd_erutland"
    ):
        MicroData("utd_erutland")


def test_microdata_missing_measures(
    database: _NudbDatabase, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("igang", "avslutta"):
        _input(database, name, pd.DataFrame({"utd_hendelse_id": [99]}))

    def exams(alias: str, connection: db.DuckDBPyConnection) -> None:
        # Physical NaN would be converted to NULL by a pandas scan.
        connection.execute(f"""
            CREATE VIEW {alias} AS
            SELECT *, NULL::DATE AS uh_eksamen_dato FROM (VALUES
                (1, '', 'NaN'::DOUBLE), (2, 'NaN', NULL),
                (3, '0301', 0.0), (4, '0025', 0.0)
            ) t(utd_hendelse_id, utd_skolekom, uh_eksamen_studpoeng)
        """)

    database._dataset_generators["eksamen"] = exams
    assert MicroData("uh_eksamen_studpoeng").df()["uh_eksamen_studpoeng"].tolist() == [
        0,
        0,
    ]
    assert sorted(MicroData("utd_skolekom").df()["utd_skolekom"]) == [
        "",
        "0025",
        "0301",
        "NaN",
    ]

    def intermediate(df: pd.DataFrame) -> pd.DataFrame:
        return df.assign(
            utd_erutland=df.utd_hendelse_id.map({3: False, 4: True}).astype("boolean")
        )

    def downstream(df: pd.DataFrame) -> pd.DataFrame:
        return df.assign(vg_ervgo_registrering=df.utd_erutland.isna())

    monkeypatch.setattr(derive, "utd_erutland", intermediate)
    monkeypatch.setattr(
        settings.variables.vg_ervgo_registrering, "derived_from", ["utd_erutland"]
    )
    monkeypatch.setattr(derive, "vg_ervgo_registrering", downstream)
    assert MicroData("utd_erutland").sql().order("utd_hendelse_id").fetchall() == [
        (3, False, "", ""),
        (4, True, "", ""),
    ]
    assert MicroData("vg_ervgo_registrering").sql().order(
        "utd_hendelse_id"
    ).fetchall() == [
        (1, True, "", ""),
        (2, True, "", ""),
        (3, False, "", ""),
        (4, False, "", ""),
    ]


@pytest.mark.parametrize("conflict", [False, True])
def test_microdata_fixed_person_derive(
    database: _NudbDatabase, monkeypatch: pytest.MonkeyPatch, conflict: bool
) -> None:
    monkeypatch.setattr(
        "nudb_use.variables.derive.all_data_helpers.nudb_database", database
    )
    _input(
        database,
        "snrkat",
        pd.DataFrame(
            {
                "snr": ["a", "a", "b", "c"],
                "fnr_naa": ["001", "001", "001" if conflict else "002", "003"],
            }
        ),
    )
    for index, source in enumerate(("igang", "avslutta", "eksamen")):
        _input(
            database,
            source,
            pd.DataFrame(
                {
                    "utd_hendelse_id": [index * 4 + i for i in range(4)],
                    "snr": ["a", "b", "c", "unmapped"],
                    "nus2000": ["300000", "300000", "100000", "300000"],
                    "utd_skoleaar_start": ["2020"] * 4,
                    "utd_aktivitet_start": pd.to_datetime(
                        ["2020-01-01", "2021-01-01", "2022-01-01", "2023-01-01"]
                    ),
                    "utd_aktivitet_slutt": pd.to_datetime(["2024-01-01"] * 4),
                    "uh_eksamen_dato": pd.to_datetime(["2024-01-01"] * 4),
                }
            ),
        )
    name = "vg_foerste_registrert_dato"
    if conflict:
        with pytest.raises(ValueError, match="Conflicting values"):
            MicroData(name)
        return

    result = MicroData(name).sql().order("fnr")
    assert result.columns == [
        "fnr",
        name,
        "utd_hendelse_dato_start",
        "utd_hendelse_dato_slutt",
    ]
    assert result.fetchall() == [
        ("001", pd.Timestamp("2020-01-01"), "", ""),
        ("002", pd.Timestamp("2021-01-01"), "", ""),
    ]


def test_microdata_education_warnings(
    database: _NudbDatabase, monkeypatch: pytest.MonkeyPatch
) -> None:
    warnings: list[str] = []
    infos: list[str] = []
    monkeypatch.setattr(
        "nudb_use.datasets.microdata_variables.quality.logger",
        SimpleNamespace(warning=warnings.append, info=infos.append),
    )
    _input(
        database,
        "snrkat",
        pd.DataFrame(
            {
                "snr": ["a", "a", "b", "c", "c"],
                "fnr_naa": ["111", "111", "111", "222", "333"],
            }
        ),
    )
    database._dataset_paths[NudbData("snrkat").alias] = [Path("snrkat_test.parquet")]
    _input(
        database,
        "utd_hoeyeste",
        pd.DataFrame(
            {
                "snr": ["a", "a", "a", "a", "b", "c", "d", "d"],
                "utd_hoeyeste_aar": [
                    "2018",
                    "2018",
                    "2019",
                    "2019",
                    None,
                    "bad",
                    "2020",
                    "2021",
                ],
                "utd_datakilde": ["01"] * 4 + ["03", "02", "01", "01"],
                "utd_hendelse_id": range(8),
            }
        ),
    )
    result = MicroData("utd_hendelse_id_utd_hoeyeste").df()
    assert len(result) == 7
    assert any("duplicate years for 1 distinct SNR" in msg for msg in warnings)
    assert any("2 rows" in msg and "02, 03" in msg for msg in warnings)
    assert any("1 current FNR" in msg and "duplicates" in msg for msg in warnings)
    assert any(
        "snrkat_test.parquet" in msg and "reported to FREG" in msg for msg in warnings
    )
    assert any("excluded 1 distinct SNR" in msg for msg in infos)


def test_microdata_education_periods(database: _NudbDatabase) -> None:
    _input(
        database, "snrkat", pd.DataFrame({"snr": ["a", "b"], "fnr_naa": ["111", "222"]})
    )
    _input(
        database,
        "utd_hoeyeste",
        pd.DataFrame(
            {
                "snr": ["a", "b", "a"],
                "utd_hoeyeste_aar": ["2021", "2019", "2018"],
                "utd_hendelse_id": [2, 3, 1],
                "utd_hoeyeste_nus2000": [None, "B", "A"],
            }
        ),
    )
    _input(
        database,
        "utd_foreldres_utdnivaa",
        pd.DataFrame(
            {
                "snr": ["a", "b"],
                "mor_snr": ["b", None],
                "utd_hoeyeste_mor_nus2000": ["B", None],
            }
        ),
    )
    start, stop, ref = "2018-10-01", "2021-09-30", "2021-10-01"
    assert MicroData("utd_hendelse_id_utd_hoeyeste").sql().order(
        "utd_hendelse_id_utd_hoeyeste"
    ).fetchall() == [
        ("111", 1, start, stop),
        ("111", 2, ref, ""),
        ("222", 3, "2019-10-01", ""),
    ]
    assert MicroData("utd_hoeyeste_nus2000").sql().order("fnr").fetchall() == [
        ("111", "A", start, stop),
        ("222", "B", "2019-10-01", ""),
    ]
    assert MicroData("mor_fnr").sql().fetchall() == [("111", "222", ref, ref)]
    assert MicroData("utd_hoeyeste_mor_nus2000").sql().fetchall() == [
        ("111", "B", ref, ref)
    ]


def test_bof_views_track_source_snapshots(
    database: _NudbDatabase, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    old_path = tmp_path / "bof_p2013-10_v1.parquet"
    new_path = tmp_path / "bof_p2025-10_v1.parquet"
    pd.DataFrame(
        {"org_nr": ["111111111"], "orgnrbed": ["222222222"], "sektor": ["610"]}
    ).to_parquet(old_path)
    pd.DataFrame(
        {
            "org_nr": ["111111111"],
            "orgnrbed": ["222222222"],
            "org_form": ["KOMM"],
            "sektor_2014": ["6500"],
            "undersektor_2014": ["006"],
        }
    ).to_parquet(new_path)
    monkeypatch.setattr(
        bof,
        "_get_all_bof_situttak_october_paths",
        lambda want_cols=None: (
            [new_path] if want_cols == bof.WANT_COLS_LATEST else [old_path, new_path]
        ),
    )

    ownership = NudbData("_bof_eierforhold").df().sort_values("bof_period_date")
    assert ownership["bof_eierforhold"].tolist() == ["1", "4"]
    assert ownership["nudb_dataset_id"].tolist() == [
        f"{old_path.stem}>_bof_eierforhold",
        f"{new_path.stem}>_bof_eierforhold",
    ]
    for name in ("_bof_unique_orgnrbed", "_bof_unique_orgnr_foretak"):
        assert NudbData(name).df()["nudb_dataset_id"].tolist() == [
            f"{new_path.stem}>{name}"
        ]
