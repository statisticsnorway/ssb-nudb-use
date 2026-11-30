from datetime import date
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest
from nudb_config import settings

from nudb_use.datasets import NudbData
from nudb_use.datasets import reset_nudb_database
from nudb_use.datasets.nudb_database import nudb_database
from nudb_use.nudb_logger import logger
from nudb_use.paths import latest
from nudb_use.paths.path_utils import metadatapath_from_path


@pytest.fixture
def baked_mounts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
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


def test_baked_source_changes_with_options(baked_mounts, monkeypatch):
    internal, external = baked_mounts
    name = "utd_hoeyeste"
    _write_baked(internal, "utd-hoeyeste_p2026-01-01_v2", 2)
    published = _write_baked(external, "utd-hoeyeste_p2026-01-01_v10", 10)
    draft = _write_baked(internal, "utd-hoeyeste_p2026-02-01_v0", 20)
    assert latest.latest_shared_paths() == {}

    def derive(alias, connection):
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


@pytest.mark.parametrize("name", ["utd_hoeyeste", "utd_foreldres_utdnivaa"])
def test_baked_writer_and_fallback(baked_mounts, monkeypatch, name):
    internal, external = baked_mounts
    stem = name.replace("_", "-")
    _write_baked(internal, f"{stem}_p2025-01-01_v0", 0)

    def derive(alias, connection):
        connection.execute(f"CREATE OR REPLACE VIEW {alias} AS SELECT 42 AS value")

    monkeypatch.setitem(nudb_database._dataset_generators, name, derive)
    warning = Mock()
    monkeypatch.setattr(logger, "warning", warning)
    derived = NudbData(name)
    assert not derived.is_baked
    warning.assert_called_once()
    message = warning.call_args.args[0]
    assert "Using the derivation instead" in message
    assert "Only version 0 matched" in message
    assert str(internal / "klargjorte-data" / "bakt" / f"{stem}_p") in message
    assert str(external / "klargjorte-data" / "bakt" / f"{stem}_p") in message

    derived._bake(v0=True)
    draft = internal / "klargjorte-data" / "bakt" / f"{stem}_p{date.today()}_v0.parquet"
    assert draft.is_file()
    assert metadatapath_from_path(draft).is_file()
    derived._bake()
    derived._bake()
    expected = (
        internal / "klargjorte-data" / "bakt" / f"{stem}_p{date.today()}_v2.parquet"
    )
    assert expected.is_file()
    assert metadatapath_from_path(expected).is_file()
    assert not NudbData(name).is_baked

    reset_nudb_database()
    baked = NudbData(name)
    assert baked.is_baked
    assert baked.input_paths == [expected]
    assert baked.df()["value"].tolist() == [42]
