"""Location utilities for discovering the latest shared NUDB datasets."""

from pathlib import Path

from dapla_metadata.datasets.core import Datadoc
from dapla_metadata.datasets.dapla_dataset_path_info import DaplaDatasetPathInfo
from fagfunksjoner.paths.versions import get_latest_fileversions
from nudb_config import settings
from nudb_config.pydantic.datasets import Dataset

from nudb_use.nudb_logger import LoggerStack
from nudb_use.nudb_logger import logger
from nudb_use.paths.path_date import _filter_paths_by_date

ENV_DAPLA = "daplalab_mounted"
ENV_BAKKE = "on_prem"

SHARED_ROOT_EXTERNAL = settings.paths[ENV_DAPLA].get(
    "shared_root_external", "/buckets/shared"
)
SHARED_UTDANNING_EXTERNAL = settings.paths[ENV_DAPLA].get(
    "shared_utdanning_external", "/buckets/shared/utd-nudb/utdanning/"
)
SHARED_UTDANNING_INTERNAL = settings.paths[ENV_DAPLA].get(
    "shared_utdanning_internal", "/buckets/delt-utdanning/nudb-data"
)

PRODUKT = settings.paths[ENV_DAPLA].get("produkt", "/buckets/produkt/nudb-data/")
NUDBUT = settings.paths[ENV_BAKKE].get(
    "shared_utdanning_external", "/ssb/stamme03/nudbut"
)

# all possible paths, might or might not exist
ALL_POSSIBLE_PATHS = [
    Path(SHARED_UTDANNING_EXTERNAL),
    Path(SHARED_UTDANNING_INTERNAL),
    Path(PRODUKT),
    Path(NUDBUT),
]

# keep only paths that exist at import
POSSIBLE_PATHS = [path for path in ALL_POSSIBLE_PATHS if path.is_dir()]


def _add_delt_path(path: str | Path) -> None:
    global POSSIBLE_PATHS

    if not isinstance(path, Path):
        path = Path(path)

    if not path.is_dir():
        raise OSError(
            f"'{path}' is not a directory!"
        )  # OSError might not be the right choice

    POSSIBLE_PATHS.append(path)


def _hide_produkt_paths() -> None:
    """Hide produkt path for utd-nudb developers."""
    global POSSIBLE_PATHS
    global PRODUKT

    produkt = Path(PRODUKT)
    if produkt in POSSIBLE_PATHS:
        logger.info(f"Removing {produkt} from searchable paths...")
        POSSIBLE_PATHS.remove(produkt)
    else:
        logger.warning(f"{produkt} is not in searchable paths, nothing to remove...")


def _reveal_produkt_paths() -> None:
    """Reveal produkt path for utd-nudb developers."""
    global POSSIBLE_PATHS
    global PRODUKT

    produkt = Path(PRODUKT)
    if produkt not in POSSIBLE_PATHS:
        logger.info(f"Adding {produkt} to searchable paths...")
        POSSIBLE_PATHS.append(produkt)
    else:
        logger.warning(f"{produkt} is already in searchable paths, nothing to add...")


def _configured_dataset_globs(
    dataset: Dataset, *, include_internal: bool = False
) -> list[tuple[Path, str]]:
    if not (dataset.team and dataset.bucket and dataset.path_glob):
        return []

    external = Path(SHARED_ROOT_EXTERNAL) / dataset.team / dataset.bucket
    globs = [(external, dataset.path_glob)]
    if include_internal:
        external_glob = external / dataset.path_glob
        education_root = Path(SHARED_UTDANNING_EXTERNAL)
        if external_glob.is_relative_to(education_root):
            relative_glob = external_glob.relative_to(education_root).as_posix()
            globs.insert(0, (Path(SHARED_UTDANNING_INTERNAL), relative_glob))
    return globs


def _glob_configured_files(globs: list[tuple[Path, str]]) -> list[Path]:
    return [
        path for root, pattern in globs for path in root.glob(pattern) if path.is_file()
    ]


def _required_dataset_files(name: str, globs: list[tuple[Path, str]]) -> list[Path]:
    files = _glob_configured_files(globs)
    if not files:
        searched = ", ".join(str(root / pattern) for root, pattern in globs)
        raise FileNotFoundError(
            f"No files found for {name}. Searched {searched or '(no configured path glob)'}. "
            "Check the dataset configuration and make sure you have access to "
            "the shared bucket and have mounted it locally."
        )
    return files


def _get_available_files(filename: str = "", filetype: str = "parquet") -> list[Path]:
    global POSSIBLE_PATHS
    datameta = settings.datasets.get(filename)
    baked_patterns = [
        str(root / pattern)
        for dataset in settings.datasets.values()
        if dataset.baked
        for root, pattern in _configured_dataset_globs(dataset, include_internal=True)
    ]
    # For custom paths we don't know if there is a klargjorte-data
    # directory, so we search in the directory directly as well
    # We could perhaps rework this logic into _add_delt_path()
    # and add the /klargjorte-data to the paths in POSSIBLE_PATHS
    filepattern = f"{filename}*" if filename else "*"

    globs = [
        f"klargjorte-data/*/{filepattern}.{filetype}",
        f"*/{filepattern}.{filetype}",
        f"{filepattern}.{filetype}",
    ]

    logger.debug(f"globs = {globs}")
    files: list[Path] = []

    for path in POSSIBLE_PATHS:
        if not path.is_dir():
            continue

        for glob in globs:
            files.extend(
                candidate
                for candidate in path.glob(glob)
                if not any(candidate.match(pattern) for pattern in baked_patterns)
            )

    if files:
        logger.info(
            f"Found relevant files locally in POSSIBLE_PATHS, not using glob from config: {files}"
        )
    elif (
        datameta is not None
        and not datameta.baked
        and datameta.team != settings.dapla_team
    ):
        # Fall back to the configured glob for external datasets.
        files = _required_dataset_files(filename, _configured_dataset_globs(datameta))

    return _filter_paths_by_date(files)


def _report_datadoc_version_description(path: Path, language: str = "nb") -> str:
    meta_path = path.parent / (path.stem + "__DOC.json")
    try:
        meta = Datadoc(metadata_document_path=meta_path)
    except ValueError as e:
        logger.warning(
            f"Cant find Datadoc file to look at version description for {path} - we expect to find this for shared files on Dapla... {e}"
        )
        return ""
    version_description = meta.dataset.version_description
    descriptions = version_description.root if version_description is not None else None
    if not descriptions:
        logger.warning(f"Found no descriptions, which is weird, for {meta_path}")
        return ""

    # Prefer the requested language, then fall back to the first available text.
    fallback = ""
    for description in descriptions:
        text = description.languageText
        if not text:
            continue
        if not fallback:
            fallback = text
        if description.languageCode == language:
            desc = text
            break
    else:
        desc = fallback

    if not desc:
        logger.warning(f"Found no descriptions, which is weird, for {meta_path}")
        return ""
    logger.info(f"\nVersion description from Datadoc: {desc} \nfor file: {path}\n")
    return desc


def get_file_short_name(p: Path) -> str:
    """Get short name of a file, from a path.

    Args:
        p: Path that potentially includes period/version information.

    Returns:
        str: File short name without period and version fragments.
    """
    p = Path(p)  # In case someone sends a str...
    short_name = DaplaDatasetPathInfo(p).dataset_short_name

    return short_name if short_name else ""


def latest_shared_path(dataset_name: str = "") -> tuple[str, Path]:
    """Return the newest shared dataset path.

    This is a convenience wrapper around `latest_shared_paths` that returns
    the most recent dataset entry (by sorted key).

    Args:
        dataset_name: Optional dataset identifier to filter available paths
            before selecting the newest entry.

    Returns:
        tuple[str, Path]: The dataset key and its latest path.

    Raises:
        FileNotFoundError: If no shared file is available within the configured date limits.
    """
    paths = latest_shared_paths(dataset_name)
    if isinstance(paths, Path):
        return dataset_name, paths

    paths_dict: dict[str, Path] = paths
    if not paths_dict:
        raise FileNotFoundError(
            f"No eligible shared file found for {dataset_name or 'any dataset'}. "
            "Check file access, bucket mounts, and any configured path date limits."
        )
    last_key = max(paths_dict.keys())
    last_path = paths_dict[last_key]
    logger.info(f"{dataset_name} name: {last_key} at: {last_path}.")

    _report_datadoc_version_description(last_path)

    return last_key, last_path


def latest_shared_paths(dataset_name: str = "") -> dict[str, Path] | Path:
    """Find the last shared version and period of each stem in the shared folder.

    Args:
        dataset_name: Optional dataset identifier. When provided only the path
            for that dataset is returned.

    Returns:
        dict[str, Path] | Path: Mapping of dataset stems to their newest paths,
        or a single `Path` when `dataset_name` is supplied.
    """
    with LoggerStack("Finding all the latest shared paths for NUDB."):
        # Filter to only the last versions of each period
        latest_parquets = sorted(
            get_latest_fileversions(_get_available_files(dataset_name))
        )
        logger.info(latest_parquets)
        # Filtering out earlier periods of the same files

        paths_dict: dict[str, Path] = {}
        for p in latest_parquets:
            paths_dict[get_file_short_name(p)] = p

        # We should probably log what we found as latest files to disk?
        if dataset_name and dataset_name in paths_dict:
            logger.info(
                f"Found {dataset_name} in the paths_dict, returning single Path."
            )
            logger.info(f"Selected path: '{paths_dict[dataset_name]}'.'")

            return paths_dict[dataset_name]

        paths_str = ",\n".join(list(paths_dict.keys()))
        logger.warning(
            f"Did not find {dataset_name} in the paths_dict, all found path keys: {paths_str} - do you have access and the file mounted?"
        )

        return paths_dict
