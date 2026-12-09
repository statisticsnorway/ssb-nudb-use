"""Enrich Datadoc metadata with NUDB config and Vardef."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import RLock
from typing import cast

from dapla_metadata import datadoc_model as model  # type: ignore[attr-defined]
from dapla_metadata.datasets.core import Datadoc
from dapla_metadata.datasets.utility.utils import VariableType
from dapla_metadata.variable_definitions.exceptions import VardefClientError
from dapla_metadata.variable_definitions.exceptions import VariableNotFoundError
from dapla_metadata.variable_definitions.vardef import Vardef
from dapla_metadata.variable_definitions.variable_definition import VariableDefinition
from nudb_config import settings
from nudb_config.pydantic.variables import Variable
from pydantic import AnyUrl

from nudb_use.nudb_logger import handler
from nudb_use.nudb_logger import logger
from nudb_use.paths.path_utils import metadatapath_from_path

_DATADOC_LOG_LOCK = RLock()
_LANGUAGES = ("nb", "nn", "en")
_LINEAGE_LABELS = {
    "nb": ("Tidligere navn", "Avledet fra", "Nudb-datasett brukt i avledningen"),
    "nn": ("Tidlegare namn", "Avleidd frå", "Nudb-datasett brukte i avleiinga"),
    "en": ("Previous names", "Derived from", "Datasets used in the derivation"),
}


class _Utf8MetadataPath(Path):
    def write_text(
        self,
        data: str,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
    ) -> int:
        # Datadoc reads UTF-8 but leaves the encoding implicit when writing.
        return super().write_text(data, encoding or "utf-8", errors, newline)


@contextmanager
def _datadoc_logging() -> Iterator[None]:
    with _DATADOC_LOG_LOCK:
        datadoc_logger = logging.getLogger("dapla_metadata.datasets")
        previous_handlers = datadoc_logger.handlers[:]
        previous_propagate = datadoc_logger.propagate
        datadoc_logger.handlers[:] = [handler]
        datadoc_logger.propagate = False
        try:
            yield
        finally:
            datadoc_logger.handlers[:] = previous_handlers
            datadoc_logger.propagate = previous_propagate


def _copy_datadoc(path: Path, previous: str | Path) -> Datadoc | None:
    try:
        copied = Datadoc(
            dataset_path=path,
            metadata_document_path=previous,
            errors_as_warnings=True,
        )
        # A failed copy can leave Datadoc pointing at the source sidecar.
        if copied.metadata_document and Path(
            str(copied.metadata_document)
        ) == metadatapath_from_path(path):
            return copied
    except (OSError, ValueError) as error:
        logger.warning(f"Could not copy Datadoc metadata from {previous}: {error}")
    return None


def _open_datadoc(path: Path) -> Datadoc | None:
    try:
        return Datadoc(dataset_path=path, errors_as_warnings=True)
    except (OSError, ValueError) as error:
        logger.warning(f"Could not open Datadoc for {path}: {error}")
        return None


def _lookup_vardef(name: str, vardef_id: str | None) -> VariableDefinition | None:
    try:
        if vardef_id:
            return cast(
                VariableDefinition, Vardef.get_variable_definition_by_id(vardef_id)
            )
        return cast(
            VariableDefinition, Vardef.get_variable_definition_by_shortname(name)
        )
    except (
        VardefClientError,
        VariableNotFoundError,
        OSError,
        RuntimeError,
        ValueError,
    ) as error:
        if vardef_id:
            logger.warning(
                f"Could not retrieve Vardef ID {vardef_id!r} for {name!r} "
                f"({type(error).__name__}). The definition may be unpublished, "
                "or we might be outside an internal service. Continuing with NUDB config."
            )
        elif not isinstance(error, VariableNotFoundError):
            logger.warning(
                f"Could not look up {name!r} in Vardef ({type(error).__name__}). "
                "Continuing with NUDB config."
            )
        return None


def _append_lineage_notes(
    text: str, labels: tuple[str, ...], sources: tuple[list[str] | None, ...]
) -> str:
    for label, values in zip(labels, sources, strict=True):
        if not values:
            continue
        note = f"{label}: {', '.join(values)}."
        if label.startswith("Nudb-datasett"):
            previous_label = label.removeprefix("Nudb-").capitalize()
            previous_note = previous_label + note[len(label) :]
            text = text.replace(previous_note, note)
        text = text.replace(f"\n\n{note}", f" {note}")
        if " ".join(note.split()) not in " ".join(text.split()):
            text = f"{text} {note.strip()}"
    return text


def _merge_language_text(
    existing: list[dict[str, str | None]] | None,
    additions: dict[str, str],
    *,
    overwrite_from_metadata_systems: bool,
    lineage: Variable | None = None,
) -> list[dict[str, str | None]]:
    texts = {
        entry["languageCode"]: entry.get("languageText")
        for entry in existing or []
        if entry.get("languageCode")
    }
    for lang, value in additions.items():
        if value.strip() and (
            overwrite_from_metadata_systems or not (texts.get(lang) or "").strip()
        ):
            texts[lang] = value

    if lineage is not None:
        sources = (
            lineage.renamed_from,
            lineage.derived_from,
            lineage.derived_uses_datasets,
        )
        for lang, labels in _LINEAGE_LABELS.items():
            if text := (texts.get(lang) or "").strip():
                texts[lang] = _append_lineage_notes(text, labels, sources)

    return [
        {"languageCode": lang, "languageText": text} for lang, text in texts.items()
    ]


def _vardef_text(
    vardef: VariableDefinition,
) -> tuple[dict[str, str], dict[str, str]]:
    names: dict[str, str] = {}
    comments: dict[str, str] = {}
    vardef_names = vardef.name.model_dump()
    definition = vardef.definition.model_dump()
    vardef_comments = vardef.comment.model_dump() if vardef.comment else {}
    for lang in _LANGUAGES:
        name_text = vardef_names.get(lang)
        if name_text and name_text.strip():
            names[lang] = name_text
        parts = [
            text.strip()
            for text in (definition.get(lang), vardef_comments.get(lang))
            if text and text.strip()
        ]
        if parts:
            comments[lang] = "\n\n".join(dict.fromkeys(parts))
    return names, comments


def _enrich_variable_links_and_format(
    variable: VariableType,
    config: Variable,
    vardef: VariableDefinition | None,
    *,
    overwrite_from_metadata_systems: bool,
) -> None:
    classification: int | str | None = config.klass_codelist
    if vardef is not None and (
        overwrite_from_metadata_systems or not variable.definition_uri
    ):
        variable.definition_uri = AnyUrl(
            f"urn:ssb:variable-definition:vardef:{vardef.id}"
        )

    reference = vardef.classification_reference if vardef is not None else None
    if classification != 0 and reference and reference.isdigit() and int(reference) > 0:
        classification = reference

    if (
        classification
        and str(classification).isdigit()
        and int(classification) > 0
        and (overwrite_from_metadata_systems or not variable.classification_uri)
    ):
        variable.classification_uri = AnyUrl(
            f"urn:ssb:classification:klass:{classification}"
        )

    if (
        config.length
        and variable.data_type == "STRING"
        and (overwrite_from_metadata_systems or not variable.format)
    ):
        lengths = "|".join(f".{{{length}}}" for length in sorted(set(config.length)))
        variable.format = f"^(?:{lengths})$"


def _enrich_variable(
    variable: VariableType,
    name: str,
    config: Variable,
    vardef: VariableDefinition | None,
    *,
    overwrite_from_metadata_systems: bool,
) -> None:
    names: dict[str, str] = {}
    comments = {"nb": config.description_short} if config.description_short else {}
    if vardef is not None:
        names, vardef_comments = _vardef_text(vardef)
        comments.update(vardef_comments)

    language_type = (
        type(variable.name) if variable.name is not None else model.LanguageStringType
    )
    merged_names = _merge_language_text(
        variable.name.model_dump() if variable.name is not None else None,
        names,
        overwrite_from_metadata_systems=overwrite_from_metadata_systems,
    )
    if not any(
        item["languageCode"] == "nb" and (item["languageText"] or "").strip()
        for item in merged_names
    ):
        merged_names = _merge_language_text(
            merged_names, {"nb": name}, overwrite_from_metadata_systems=False
        )
    merged_comments = _merge_language_text(
        variable.comment.model_dump() if variable.comment is not None else None,
        comments,
        overwrite_from_metadata_systems=overwrite_from_metadata_systems,
        lineage=config,
    )
    variable.name = language_type.model_validate(merged_names)
    if merged_comments:
        variable.comment = language_type.model_validate(merged_comments)

    _enrich_variable_links_and_format(
        variable,
        config,
        vardef,
        overwrite_from_metadata_systems=overwrite_from_metadata_systems,
    )


def _enrich_datadoc_variables(
    meta: Datadoc, *, use_vardef: bool, overwrite_from_metadata_systems: bool
) -> None:
    definitions: dict[tuple[str, str], VariableDefinition | None] = {}
    for name, variable in meta.variables_lookup.items():
        config = settings.variables.get(name)
        if config is None:
            continue

        vardef = None
        if use_vardef and config.vardef_id != "":
            key = ("id", config.vardef_id) if config.vardef_id else ("name", name)
            if key not in definitions:
                definitions[key] = _lookup_vardef(name, config.vardef_id)
            vardef = definitions[key]

        _enrich_variable(
            variable,
            name,
            config,
            vardef,
            overwrite_from_metadata_systems=overwrite_from_metadata_systems,
        )


def _parse_version_description(
    version_description: str | dict[str, str] | None,
) -> model.LanguageStringType | None:
    if version_description is None:
        return None

    descriptions = (
        {"nb": version_description}
        if isinstance(version_description, str)
        else version_description
    )
    unsupported = descriptions.keys() - _LANGUAGES
    if unsupported:
        raise ValueError(
            f"Unsupported version_description languages: {sorted(unsupported)}"
        )

    entries = [
        {"languageCode": language, "languageText": text}
        for language, text in descriptions.items()
        if text.strip()
    ]
    if not entries:
        return None
    if not descriptions.get("nb", "").strip():
        raise ValueError("version_description must include Bokmål (nb) text")

    return model.LanguageStringType.model_validate(entries)


def _description_texts(description: model.LanguageStringType) -> dict[str, str]:
    return {
        item.languageCode: item.languageText.strip()
        for item in description.root or []
        if item.languageCode and item.languageText and item.languageText.strip()
    }


def _warn_if_description_repeated(
    path: Path,
    previous_metadata_path: str | Path,
    description: dict[str, str],
    previous_metadata: Datadoc | None,
    *,
    copy_metadata: bool,
) -> None:
    previous_path = Path(previous_metadata_path)
    if previous_path.absolute() == metadatapath_from_path(path).absolute() or (
        path.stem.endswith("_v0") and previous_path.stem.endswith("_v0__DOC")
    ):
        return

    if not copy_metadata:
        try:
            previous_metadata = Datadoc(
                metadata_document_path=previous_path, errors_as_warnings=True
            )
        except (OSError, ValueError) as error:
            logger.warning(
                f"Could not read previous Datadoc metadata from {previous_path}: {error}"
            )
            return

    previous = (
        previous_metadata.dataset.version_description
        if previous_metadata is not None
        else None
    )
    if previous is not None and _description_texts(previous) == description:
        logger.warning(
            f"The version_description for {path} matches the previous version in "
            f"{previous_path}. Add a description for this version."
        )


def _log_version_description(
    path: Path,
    version_description: model.LanguageStringType | None,
    previous_metadata_path: str | Path | None,
    copied: Datadoc | None,
    *,
    copy_metadata: bool,
) -> None:
    if version_description is None:
        logger.warning(f"No version_description supplied for {path}")
        return

    texts = _description_texts(version_description)
    if previous_metadata_path is not None:
        _warn_if_description_repeated(
            path, previous_metadata_path, texts, copied, copy_metadata=copy_metadata
        )
    if "en" not in texts:
        logger.warning(
            f"Consider adding English (en) to version_description for {path}"
        )
    elif "nn" not in texts:
        logger.info(f"Consider adding Nynorsk (nn) to version_description for {path}")


def _write_datadoc(meta: Datadoc, path: Path) -> None:
    metadata_document = meta.metadata_document
    if metadata_document is not None:
        # The Datadoc writer only calls write_text on this local path.
        meta.metadata_document = _Utf8MetadataPath(str(metadata_document))  # type: ignore[assignment]
    try:
        meta.write_metadata_document()
    except (OSError, ValueError) as error:
        logger.warning(f"Could not write Datadoc for {path}: {error}")
    finally:
        meta.metadata_document = metadata_document


def initial_datadoc_from_nudb_config(
    path: str | Path,
    *,
    previous_metadata_path: str | Path | None = None,
    version_description: str | dict[str, str] | None = None,
    use_vardef: bool = True,
    overwrite_from_metadata_systems: bool = False,
    write: bool = True,
) -> Datadoc | None:
    """Enrich a dataset's Datadoc from NUDB config and optionally Vardef.

    Args:
        path: Location of the dataset to document.
        previous_metadata_path: Optional sidecar to use as starting metadata.
        version_description: Bokmål text or a dictionary with Bokmål (nb) and
            optional English (en) and Nynorsk (nn) entries. A translation requires
            nonblank Bokmål text. Omission clears the field. Reusing the previous
            version's description logs a warning, except between v0 files.
        use_vardef: Retrieve variable definitions from Vardef.
        overwrite_from_metadata_systems: Replace populated fields or translations when new values are available.
        write: Save the resulting sidecar to disk.

    Returns:
        Datadoc | None: The enriched object, or None if initialization failed.
            A write failure is logged and the object is still returned.

    """
    return _initialize_datadoc(
        Path(path),
        previous_metadata_path=previous_metadata_path,
        version_description=_parse_version_description(version_description),
        use_vardef=use_vardef,
        overwrite_from_metadata_systems=overwrite_from_metadata_systems,
        write=write,
    )


def _initialize_datadoc(
    path: Path,
    *,
    previous_metadata_path: str | Path | None,
    version_description: model.LanguageStringType | None,
    use_vardef: bool,
    overwrite_from_metadata_systems: bool,
    write: bool = True,
    preserve_version_description: bool = False,
    copy_metadata: bool = True,
) -> Datadoc | None:
    with _datadoc_logging():
        copied = (
            _copy_datadoc(path, previous_metadata_path)
            if copy_metadata and previous_metadata_path is not None
            else None
        )
        meta = copied if copied is not None else _open_datadoc(path)
        if meta is None:
            return None

        if preserve_version_description:
            if copied is not None:
                existing = _open_datadoc(path)
                meta.dataset.version_description = (
                    existing.dataset.version_description
                    if existing is not None
                    else None
                )
        else:
            _log_version_description(
                path,
                version_description,
                previous_metadata_path,
                copied,
                copy_metadata=copy_metadata,
            )
            meta.dataset.version_description = version_description

        _enrich_datadoc_variables(
            meta,
            use_vardef=use_vardef,
            overwrite_from_metadata_systems=overwrite_from_metadata_systems,
        )

        if write:
            _write_datadoc(meta, path)

    return meta
