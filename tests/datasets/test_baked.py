from collections.abc import Iterator
from datetime import date
from datetime import datetime
from pathlib import Path

import duckdb as db
import pandas as pd
import pytest
from dapla_metadata.datasets.core import Datadoc
from nudb_config import settings

from nudb_use.datasets import NudbData
from nudb_use.datasets import reset_nudb_database
from nudb_use.datasets.microdata import MicroData
from nudb_use.datasets.nudb_database import nudb_database
from nudb_use.metadata import initial_datadoc_from_nudb_config
from nudb_use.paths import latest
from nudb_use.paths.path_utils import metadatapath_from_path
from nudb_use.paths.paths_baked import _previous_baked_metadata


@pytest.fixture
def baked_mounts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Path, Path]]:
    external_bucket = tmp_path / "shared" / "utd-nudb" / "utdanning"
    external = external_bucket / "nudb-data"
    internal = tmp_path / "delt-utdanning" / "nudb-data"
    for root in (external, internal):
        (root / "klargjorte-data" / "bakt").mkdir(parents=True)

    monkeypatch.setattr(latest, "SHARED_ROOT_EXTERNAL", tmp_path / "shared")
    monkeypatch.setattr(latest, "SHARED_UTDANNING_EXTERNAL", external)
    monkeypatch.setattr(latest, "SHARED_UTDANNING_INTERNAL", internal)
    monkeypatch.setattr(latest, "POSSIBLE_PATHS", [internal, external])
    monkeypatch.setattr(settings.options, "baked_data_use", True)
    monkeypatch.setattr(settings.options, "baked_data_use_v0", False)

    reset_nudb_database()
    yield internal, external
    reset_nudb_database()


def _write_baked(root: Path, stem: str, value: int) -> Path:
    path = root / "klargjorte-data" / "bakt" / f"{stem}.parquet"
    pd.DataFrame({"value": [value]}).to_parquet(path, index=False)
    return path


def test_baked_source_changes_with_options(
    baked_mounts: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    internal, external = baked_mounts
    name = "utd_hoeyeste"
    _write_baked(internal, "utd-hoeyeste_p2026-01-01_v2", 2)
    published = _write_baked(external, "utd-hoeyeste_p2026-01-01_v10", 10)
    draft = _write_baked(internal, "utd-hoeyeste_p2026-02-01_v0", 20)
    assert latest.latest_shared_paths() == {}

    def derive(alias: str, connection: db.DuckDBPyConnection) -> None:
        connection.execute(
            f"CREATE OR REPLACE VIEW {alias} AS "
            f"SELECT -1::BIGINT AS value, 'derived>{name}' AS nudb_dataset_id"
        )

    monkeypatch.setitem(nudb_database._dataset_generators, name, derive)
    first = NudbData(name, alias="highest_education")
    assert first.is_baked
    assert first.input_paths == [published]
    assert first.df()["value"].tolist() == [10]
    connection = nudb_database.get_connection()
    connection.execute(f"CREATE VIEW dependent AS SELECT * FROM {first.alias}")

    new_published = _write_baked(external, "utd-hoeyeste_p2026-01-01_v11", 11)
    assert NudbData(name).input_paths == [published]

    monkeypatch.setattr(settings.options, "baked_data_use_v0", True)
    assert NudbData(name).input_paths == [draft]
    assert first.df()["value"].tolist() == [20]

    monkeypatch.setattr(settings.options, "baked_data_use", False)
    lazy = NudbData(name, attach_using_init=False)
    assert not lazy.exists
    assert first.df()["value"].tolist() == [20]

    derived = NudbData(name)
    assert derived.alias == first.alias
    assert not derived.is_baked
    assert derived.input_paths is None
    assert derived.df()["value"].tolist() == [-1]
    assert connection.sql("SELECT * FROM dependent").fetchall() == [
        (-1, f"derived>{name}")
    ]

    monkeypatch.setattr(settings.options, "baked_data_use_v0", False)
    monkeypatch.setattr(settings.options, "baked_data_use", True)
    assert NudbData(name).input_paths == [new_published]


def test_baked_path_cutoff_applies_at_initialization(
    baked_mounts: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    internal, _ = baked_mounts
    older = _write_baked(internal, "utd-hoeyeste_p2025-01-01_v1", 1)
    _write_baked(internal, "utd-hoeyeste_p2026-01-01_v1", 2)

    monkeypatch.setattr(settings.options, "paths_max_period_date", datetime(2025, 1, 1))
    assert NudbData("utd_hoeyeste").input_paths == [older]
    monkeypatch.setattr(settings.options, "paths_max_period_date", None)
    assert NudbData("utd_hoeyeste").input_paths == [older]


def test_shared_path_cutoff_applies_at_initialization(
    baked_mounts: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    internal, _ = baked_mounts
    older = _write_baked(internal, "igang_p2025-01-01_v1", 1)
    _write_baked(internal, "igang_p2026-01-01_v1", 2)
    monkeypatch.setattr(latest, "POSSIBLE_PATHS", [older.parent])

    monkeypatch.setattr(settings.options, "paths_max_period_date", datetime(2025, 1, 1))
    assert NudbData("igang").input_paths == [older]


def test_baked_hoeyeste_filters_invalid_snr(baked_mounts: tuple[Path, Path]) -> None:
    _, external = baked_mounts
    path = external / "klargjorte-data" / "bakt" / "utd-hoeyeste_p2026-01-01_v1.parquet"
    pd.DataFrame(
        {"snr": ["Ab12cD3", " Ab12cD3 ", None, "", "Ab12-34", "12345678"]}
    ).to_parquet(path, index=False)

    highest = NudbData("utd_hoeyeste")
    assert highest.is_baked
    assert highest.df()["snr"].tolist() == ["Ab12cD3"]


def test_baked_microdata_intervals(
    baked_mounts: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    def snrkat(alias: str, connection: db.DuckDBPyConnection) -> None:
        connection.execute(
            f"CREATE VIEW {alias} AS SELECT 'Ab12cD3' AS snr, '001' AS fnr_naa"
        )

    monkeypatch.setitem(nudb_database._dataset_generators, "snrkat", snrkat)
    _, external = baked_mounts
    path = external / "klargjorte-data" / "bakt" / "utd-hoeyeste_p2026-01-01_v1.parquet"
    pd.DataFrame(
        {
            "snr": ["Ab12cD3", "Ab12cD3"],
            "utd_hendelse_id": pd.array([2**63 + 1, 1], dtype="UInt64"),
            "utd_hoeyeste_aar": ["2024", "2020"],
        }
    ).to_parquet(path, index=False)

    rows = (
        MicroData("utd_hoeyeste_aar").sql().order("utd_hendelse_dato_start").fetchall()
    )
    assert rows == [
        ("001", "2020", date(2020, 10, 1), date(2024, 9, 30)),
        ("001", "2024", date(2024, 10, 1), None),
    ]
    csv = MicroData("utd_hendelse_id_utd_hoyeste").to_csv()
    assert csv is not None
    assert "001,9223372036854775809,2024-10-01," in csv.splitlines()


def test_bake_requires_hidden_produkt_paths_and_fresh_inputs(
    baked_mounts: tuple[Path, Path], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    internal, _ = baked_mounts
    produkt = tmp_path / "produkt"
    produkt.mkdir()
    produkt_input = produkt / "igang_p2026-01-01_v1.parquet"
    pd.DataFrame({"value": [1]}).to_parquet(produkt_input, index=False)
    monkeypatch.setattr(latest, "PRODUKT", produkt)
    monkeypatch.setattr(latest, "POSSIBLE_PATHS", [produkt, internal])
    monkeypatch.setattr(settings.options, "baked_data_use", False)

    def derive(alias: str, connection: db.DuckDBPyConnection) -> None:
        source = NudbData("igang")
        connection.execute(f"CREATE VIEW {alias} AS SELECT * FROM {source.alias}")

    monkeypatch.setitem(nudb_database._dataset_generators, "utd_hoeyeste", derive)
    highest = NudbData("utd_hoeyeste")
    assert highest.input_paths is None
    assert NudbData("igang").input_paths == [produkt_input]

    with pytest.raises(RuntimeError, match=r"_hide_produkt_paths\(\)"):
        highest._bake(v0=True)
    assert produkt in latest.POSSIBLE_PATHS

    latest._hide_produkt_paths()
    with pytest.raises(RuntimeError, match="cached produkt input"):
        highest._bake(v0=True)
    output_dir = internal / "klargjorte-data" / "bakt"
    assert list(output_dir.iterdir()) == []

    internal_input = internal / produkt_input.name
    pd.DataFrame({"value": [2]}).to_parquet(internal_input, index=False)
    reset_nudb_database()
    NudbData("utd_hoeyeste")._bake(v0=True, copy_metadata=False, use_vardef=False)

    output = output_dir / f"utd-hoeyeste_p{date.today()}_v0.parquet"
    assert pd.read_parquet(output)["value"].tolist() == [2]


@pytest.mark.parametrize("name", ["utd_hoeyeste", "utd_foreldres_utdnivaa"])
def test_baked_writer_and_required_source(
    baked_mounts: tuple[Path, Path],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    name: str,
) -> None:
    internal, external = baked_mounts
    stem = name.replace("_", "-")

    def derive(alias: str, connection: db.DuckDBPyConnection) -> None:
        connection.execute(f"CREATE OR REPLACE VIEW {alias} AS SELECT 42 AS value")

    monkeypatch.setitem(nudb_database._dataset_generators, name, derive)
    with pytest.raises(
        FileNotFoundError, match=f"No eligible baked file for {name}"
    ) as error:
        NudbData(name)
    message = str(error.value)
    assert str(internal / "klargjorte-data" / "bakt" / f"{stem}_p") in message
    assert str(external / "klargjorte-data" / "bakt" / f"{stem}_p") in message
    assert "baked_data_use=False" in message
    assert name not in nudb_database._datasets

    older_draft = _write_baked(internal, f"{stem}_p2025-01-01_v0", 0)
    initial_datadoc_from_nudb_config(
        older_draft, version_description="Tidligere utkast", use_vardef=False
    )
    with pytest.raises(FileNotFoundError, match="Only version 0 matched"):
        NudbData(name)

    monkeypatch.setattr(settings.options, "baked_data_use", False)
    derived = NudbData(name)
    assert not derived.is_baked
    assert derived.df()["value"].tolist() == [42]

    monkeypatch.setattr(settings.options, "baked_data_use", True)
    with pytest.raises(FileNotFoundError, match="Only version 0 matched"):
        derived.join(name)
    monkeypatch.setattr(settings.options, "baked_data_use", False)

    derived._bake(v0=True, version_description="Før publisering")
    draft = internal / "klargjorte-data" / "bakt" / f"{stem}_p{date.today()}_v0.parquet"
    assert draft.is_file()
    draft_sidecar = metadatapath_from_path(draft)
    draft_description = Datadoc(
        metadata_document_path=draft_sidecar
    ).dataset.version_description
    assert draft_description is not None
    assert draft_description.model_dump() == [
        {"languageCode": "nb", "languageText": "Før publisering"}
    ]

    derived._bake(version_description={"nb": "Publisert", "en": "Published"})
    first_published_sidecar = metadatapath_from_path(
        draft.with_name(draft.name.replace("_v0", "_v1"))
    )
    first_published = Datadoc(metadata_document_path=first_published_sidecar)
    assert first_published.dataset.version_description is not None
    assert first_published.dataset.version_description.model_dump() == [
        {"languageCode": "nb", "languageText": "Publisert"},
        {"languageCode": "en", "languageText": "Published"},
    ]
    with caplog.at_level("WARNING"):
        derived._bake(
            copy_metadata=False,
            version_description={"nb": "Publisert", "en": "Published"},
        )
    assert "matches the previous version" in caplog.text
    caplog.clear()

    derived._bake()
    derived._bake(v0=True, version_description="Tidligere utkast")
    derived._bake(v0=True, copy_metadata=False)
    assert "matches the previous version" not in caplog.text
    assert (
        Datadoc(metadata_document_path=draft_sidecar).dataset.version_description
        == draft_description
    )

    expected = (
        internal / "klargjorte-data" / "bakt" / f"{stem}_p{date.today()}_v3.parquet"
    )
    assert expected.is_file()
    published = Datadoc(metadata_document_path=metadatapath_from_path(expected))
    assert published.dataset.version_description is None
    assert not NudbData(name).is_baked

    monkeypatch.setattr(settings.options, "baked_data_use", True)
    baked = NudbData(name)
    assert baked.is_baked
    assert baked.input_paths == [expected]
    assert baked.df()["value"].tolist() == [42]


def test_baked_writer_enforces_configured_and_preferred_dtypes(
    baked_mounts: tuple[Path, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    internal, _ = baked_mounts
    monkeypatch.setattr(settings.options, "baked_data_use", False)

    def derive(alias: str, connection: db.DuckDBPyConnection) -> None:
        connection.execute(f"""
            CREATE VIEW {alias} AS
            SELECT
                2025.0::DOUBLE AS utd_foerste_aar,
                2026::INTEGER AS utd_hoeyeste_aar,
                DATE '2000-10-01' AS pers_foedselsdato,
                18446744073709551615::UBIGINT AS utd_hendelse_id,
                '08' AS utd_klassetrinn,
                'example' AS label,
                1.5::DOUBLE AS score,
                true AS flag
            UNION ALL SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL
        """)

    monkeypatch.setitem(nudb_database._dataset_generators, "utd_hoeyeste", derive)
    highest = NudbData("utd_hoeyeste")
    highest._bake(use_vardef=False)
    highest.where("FALSE")._bake(copy_metadata=True, use_vardef=False)

    directory = internal / "klargjorte-data" / "bakt"
    full = pd.read_parquet(directory / f"utd-hoeyeste_p{date.today()}_v1.parquet")
    empty = pd.read_parquet(directory / f"utd-hoeyeste_p{date.today()}_v2.parquet")
    assert empty.empty
    assert empty.dtypes.equals(full.dtypes)
    assert full.loc[1].isna().all()
    for column in ("utd_foerste_aar", "utd_hoeyeste_aar", "label"):
        assert full[column].dtype == pd.StringDtype(storage="pyarrow")
    assert full.at[0, "utd_foerste_aar"] == "2025"
    assert full.at[0, "utd_hoeyeste_aar"] == "2026"
    assert full["pers_foedselsdato"].dtype.kind == "M"
    assert full.at[0, "pers_foedselsdato"] == pd.Timestamp("2000-10-01")
    assert full["utd_hendelse_id"].dtype == "UInt64"
    assert full.at[0, "utd_hendelse_id"] == 2**64 - 1
    assert full["utd_klassetrinn"].dtype == "Int64"
    assert full.at[0, "utd_klassetrinn"] == 8
    assert full["score"].dtype == "Float64"
    assert full["flag"].dtype == "bool[pyarrow]"


def test_previous_baked_metadata_uses_end_period_and_numeric_version(
    baked_mounts: tuple[Path, Path],
) -> None:
    internal, external = baked_mounts
    source_dir = internal / "klargjorte-data" / "bakt"
    other_dir = external / "klargjorte-data" / "bakt"
    target = source_dir / "utd-hoeyeste_p2026-03-01_v10.parquet"
    previous = other_dir / "utd-hoeyeste_p2026-01-01_p2026-03-01_v9__DOC.json"
    for sidecar in (
        previous,
        metadatapath_from_path(target),
        source_dir / "utd-hoeyeste_p2026-03-01_v2__DOC.json",
        source_dir / "utd-hoeyeste_p2026-02-01_v99__DOC.json",
        source_dir / "utd-hoeyeste_p2026-04-01_v1__DOC.json",
        source_dir / "utd-foreldres-utdnivaa_p2026-03-01_v9__DOC.json",
    ):
        sidecar.touch()

    assert _previous_baked_metadata("utd_hoeyeste", target) == previous
