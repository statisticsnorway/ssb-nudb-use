from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import Mock

import pandas as pd
import pytest
from dapla_metadata import datadoc_model as model  # type: ignore[attr-defined]
from dapla_metadata.datasets.core import Datadoc
from dapla_metadata.variable_definitions.exceptions import VariableNotFoundError
from dapla_metadata.variable_definitions.vardef import Vardef
from nudb_config.pydantic.variables import Variable
from pydantic import BaseModel

from nudb_use import initial_datadoc_from_nudb_config
from nudb_use.metadata.nudb_config import datadoc_from_config
from nudb_use.paths.path_utils import metadatapath_from_path


def _texts(field: BaseModel | None) -> dict[str, str | None]:
    entries = (
        cast(list[dict[str, str]] | None, field.model_dump())
        if field is not None
        else []
    )
    return {entry["languageCode"]: entry["languageText"] for entry in entries or []}


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (None, {}),
        ("  ", {}),
        ("Ny versjon", {"nb": "Ny versjon"}),
        ({"nb": "Ny versjon"}, {"nb": "Ny versjon"}),
        (
            {"nb": "Ny versjon", "en": "New version"},
            {"nb": "Ny versjon", "en": "New version"},
        ),
        (
            {"nb": "Ny versjon", "nn": "Ny utgåve", "en": "New version"},
            {"nb": "Ny versjon", "nn": "Ny utgåve", "en": "New version"},
        ),
    ],
)
def test_parse_version_description(
    description: str | dict[str, str] | None, expected: dict[str, str]
) -> None:
    result = datadoc_from_config._parse_version_description(description)
    if not expected:
        assert result is None
        return

    assert isinstance(result, model.LanguageStringType)
    assert result.root is not None
    assert all(isinstance(item, model.LanguageStringTypeItem) for item in result.root)
    assert _texts(result) == expected


@pytest.mark.parametrize(
    ("description", "message"),
    [
        ({"nn": "Ny utgåve"}, "must include Bokmål"),
        ({"nb": " ", "en": "New version"}, "must include Bokmål"),
        ({"nb": "Ny versjon", "xx": "New version"}, "Unsupported version_description"),
    ],
)
def test_parse_version_description_rejects_invalid_languages(
    description: dict[str, str], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        datadoc_from_config._parse_version_description(description)


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (None, [("WARNING", "No version_description supplied")]),
        (
            "Ny versjon",
            [("WARNING", "Consider adding English (en) to version_description")],
        ),
        (
            {"nb": "Ny versjon", "en": "New version"},
            [("INFO", "Consider adding Nynorsk (nn) to version_description")],
        ),
        ({"nb": "Ny versjon", "nn": "Ny utgåve", "en": "New version"}, []),
    ],
)
def test_version_description_logging(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    description: str | dict[str, str] | None,
    expected: list[tuple[str, str]],
) -> None:
    target = tmp_path / "dept-data_p2026_v1.parquet"
    pd.DataFrame({"local": ["value"]}).to_parquet(target, index=False)

    initial_datadoc_from_nudb_config(
        target, version_description=description, use_vardef=False, write=False
    )

    assert [
        (record.levelname, record.getMessage().split(" for ", 1)[0])
        for record in caplog.records
        if "version_description" in record.getMessage()
    ] == expected


@pytest.mark.parametrize(
    ("previous_version", "new_version", "new_english", "warns"),
    [
        (1, 2, " Same description ", True),
        (1, 2, "Updated description", False),
        (0, 0, "Same description", False),
        (0, 1, "Same description", True),
    ],
)
def test_warns_when_version_description_matches_previous_version(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    previous_version: int,
    new_version: int,
    new_english: str,
    warns: bool,
) -> None:
    previous = tmp_path / f"dept-data_p2025_v{previous_version}.parquet"
    target = tmp_path / f"dept-data_p2026_v{new_version}.parquet"
    for path in (previous, target):
        pd.DataFrame({"local": ["value"]}).to_parquet(path, index=False)
    initial_datadoc_from_nudb_config(
        previous,
        version_description={"nb": "Samme beskrivelse", "en": "Same description"},
        use_vardef=False,
    )

    new_description = {"en": new_english, "nb": "Samme beskrivelse"}
    meta = initial_datadoc_from_nudb_config(
        target,
        previous_metadata_path=metadatapath_from_path(previous),
        version_description=new_description,
        use_vardef=False,
        write=False,
    )

    assert meta is not None
    assert _texts(meta.dataset.version_description) == new_description
    assert warns == any(
        "matches the previous version" in record.getMessage()
        for record in caplog.records
        if record.levelname == "WARNING"
    )


def test_copy_and_enrich_datadoc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    previous = tmp_path / "dept-data_p2025_v1.parquet"
    target = tmp_path / "dept-data_p2026_v1.parquet"
    pd.DataFrame({"local": ["ab"], "removed": [1]}).to_parquet(previous, index=False)
    pd.DataFrame({"local": ["ab"], "added": ["abc"]}).to_parquet(target, index=False)

    old = initial_datadoc_from_nudb_config(
        previous,
        version_description={"nb": "Forrige versjon", "en": "Previous version"},
        use_vardef=False,
        write=False,
    )
    assert old is not None
    old.variables_lookup["local"].comment = model.LanguageStringType.model_validate(
        [{"languageCode": "nb", "languageText": "  Reviewed comment  "}]
    )
    old.write_metadata_document()
    previous_sidecar = metadatapath_from_path(previous)
    original = previous_sidecar.read_bytes()

    config = Variable.model_validate(
        {
            "name": "local",
            "unit": "valid",
            "dtype": "STRING",
            "vardef_id": "shared-id",
            "length": [2, 3],
            "renamed_from": ["old_name"],
            "derived_uses_datasets": ["utd_hoeyeste"],
        }
    )
    monkeypatch.setattr(
        datadoc_from_config,
        "settings",
        SimpleNamespace(variables={"local": config, "added": config}),
    )
    vardef = Mock(id="shared-id", classification_reference="12", comment=None)
    vardef.name.model_dump.return_value = {"en": "Vardef name"}
    vardef.definition.model_dump.return_value = {
        "nb": "Vardef definition",
        "en": "English definition",
    }
    lookup = Mock(return_value=vardef)
    monkeypatch.setattr(Vardef, "get_variable_definition_by_id", lookup)

    meta = initial_datadoc_from_nudb_config(
        target,
        previous_metadata_path=previous_sidecar,
        version_description="Ny versjon",
    )
    assert meta is not None
    assert _texts(meta.dataset.version_description) == {"nb": "Ny versjon"}
    assert set(meta.variables_lookup) == {"local", "added"}
    variable = meta.variables_lookup["local"]
    texts = _texts(variable.comment)
    assert texts["nb"] == (
        "Reviewed comment Tidligere navn: old_name. "
        "Nudb-datasett brukt i avledningen: utd_hoeyeste."
    )
    assert texts["en"] == (
        "English definition Previous names: old_name. "
        "Datasets used in the derivation: utd_hoeyeste."
    )
    assert (
        str(variable.definition_uri) == "urn:ssb:variable-definition:vardef:shared-id"
    )
    assert str(variable.classification_uri) == "urn:ssb:classification:klass:12"
    assert variable.format == "^(?:.{2}|.{3})$"
    lookup.assert_called_once_with("shared-id")
    target_sidecar = metadatapath_from_path(target)
    assert target_sidecar.is_file()
    saved = Datadoc(metadata_document_path=target_sidecar)
    assert _texts(saved.dataset.version_description) == {"nb": "Ny versjon"}
    assert previous_sidecar.read_bytes() == original
    written = target_sidecar.read_bytes()

    repeated = initial_datadoc_from_nudb_config(target, write=False)
    assert repeated is not None
    assert not _texts(repeated.dataset.version_description)
    assert _texts(repeated.variables_lookup["local"].comment) == texts
    overwritten = initial_datadoc_from_nudb_config(
        target, overwrite_from_metadata_systems=True, write=False
    )
    assert overwritten is not None
    assert _texts(overwritten.variables_lookup["local"].comment)["nb"] == (
        "Vardef definition Tidligere navn: old_name. "
        "Nudb-datasett brukt i avledningen: utd_hoeyeste."
    )
    assert target_sidecar.read_bytes() == written


@pytest.mark.parametrize(
    "error",
    [VariableNotFoundError("not found"), RuntimeError("Dapla Lab region not detected")],
)
def test_unreachable_id_keeps_config_and_warns_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    target = tmp_path / "dept-data_p2026_v1.parquet"
    pd.DataFrame({"one": ["a"], "two": ["b"], "skip": ["c"]}).to_parquet(
        target, index=False
    )
    config = Variable.model_validate(
        {
            "name": "one",
            "unit": "valid",
            "dtype": "STRING",
            "vardef_id": "unpublished",
            "description_short": "Local description",
        }
    )
    skip = Variable.model_validate(
        {"name": "skip", "unit": "valid", "dtype": "STRING", "vardef_id": ""}
    )
    monkeypatch.setattr(
        datadoc_from_config,
        "settings",
        SimpleNamespace(variables={"one": config, "two": config, "skip": skip}),
    )
    lookup = Mock(side_effect=error)
    by_name = Mock()
    monkeypatch.setattr(Vardef, "get_variable_definition_by_id", lookup)
    monkeypatch.setattr(Vardef, "get_variable_definition_by_shortname", by_name)

    meta = initial_datadoc_from_nudb_config(target, write=False)
    assert meta is not None
    assert _texts(meta.variables_lookup["one"].comment) == {"nb": "Local description"}
    assert _texts(meta.variables_lookup["two"].comment) == {"nb": "Local description"}
    lookup.assert_called_once_with("unpublished")
    by_name.assert_not_called()
    assert caplog.text.count("we might be outside an internal service") == 1
    assert not metadatapath_from_path(target).exists()


def test_datadoc_recovers_from_invalid_source_and_warns_on_write_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    target = tmp_path / "dept-data_p2026_v1.parquet"
    pd.DataFrame({"local": ["value"]}).to_parquet(target, index=False)
    invalid_sidecar = tmp_path / "dept-data_p2025_v1__DOC.json"
    invalid_sidecar.write_text("invalid JSON", encoding="utf-8")
    meta = initial_datadoc_from_nudb_config(
        target, previous_metadata_path=invalid_sidecar, use_vardef=False
    )
    assert meta is not None
    assert set(meta.variables_lookup) == {"local"}
    assert metadatapath_from_path(target).is_file()
    assert invalid_sidecar.read_text(encoding="utf-8") == "invalid JSON"
    stdout = capsys.readouterr().out
    assert (
        stdout.count("Could not open existing metadata file")
        + stdout.count("Could not copy Datadoc metadata")
        == 1
    )

    monkeypatch.setattr(
        Datadoc,
        "write_metadata_document",
        Mock(side_effect=PermissionError("read-only")),
    )
    assert initial_datadoc_from_nudb_config(target, use_vardef=False) is not None
    assert caplog.text.count("Could not write Datadoc") == 1
