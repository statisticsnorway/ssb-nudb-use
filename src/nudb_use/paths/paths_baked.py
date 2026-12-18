"""Discover and allocate paths for configured baked datasets."""

from datetime import date
from pathlib import Path

from dapla_metadata.datasets.dapla_dataset_path_info import DaplaDatasetPathInfo
from fagfunksjoner.paths.versions import get_latest_fileversions
from nudb_config import settings

from nudb_use.nudb_logger import logger
from nudb_use.paths.latest import _configured_dataset_globs
from nudb_use.paths.latest import _glob_configured_files
from nudb_use.paths.path_date import _filter_paths_by_date
from nudb_use.paths.path_parse import get_periods_from_path
from nudb_use.paths.path_utils import next_path_mkdir


class _BakedDatasetNotFoundError(FileNotFoundError):
    """No eligible baked Parquet file exists for a configured dataset."""


def _period_and_version(path: Path) -> tuple[date, int] | None:
    try:
        periods = get_periods_from_path(path)
        period = periods[1] if isinstance(periods, tuple) else periods
        version = DaplaDatasetPathInfo(path).dataset_version
        if period is not None and version is not None:
            return period, int(version)
    except ValueError:
        pass
    return None


def _previous_baked_metadata(
    name: str, target: Path, *, warn_if_missing: bool = True
) -> Path | None:
    target_order = _period_and_version(target)
    if target_order is None:
        logger.warning(f"Unable to determine the period and version of {target}")
        return None

    stem = target.name.split("_p", 1)[0]
    pattern = f"{stem}_p*_v*__DOC.json"
    globs = _configured_dataset_globs(settings.datasets[name], include_internal=True)
    searches = [(target.parent, pattern)]
    searches.extend(
        (root, Path(glob).with_name(pattern).as_posix()) for root, glob in globs
    )
    searches = list(dict.fromkeys(searches))
    candidates = {}
    for sidecar in _glob_configured_files(searches):
        parquet = sidecar.with_name(
            sidecar.name.removesuffix("__DOC.json") + ".parquet"
        )
        order = _period_and_version(parquet)
        if order is not None and order < target_order:
            candidates[sidecar] = order

    if candidates:
        return max(candidates.items(), key=lambda candidate: candidate[1])[0]

    if warn_if_missing:
        searched = ", ".join(str(root / glob) for root, glob in searches)
        logger.warning(
            f"No previous Datadoc sidecar for {target}. Searched {searched}."
        )
    return None


def _get_latest_path_baked_data(name: str, *, use_v0: bool) -> Path:
    globs = _configured_dataset_globs(settings.datasets[name], include_internal=True)
    matches: dict[Path, tuple[date, int, int]] = {}
    for index, path in enumerate(_glob_configured_files(globs)):
        info = DaplaDatasetPathInfo(path)
        period = info.contains_data_until
        version = info.dataset_version
        if period is not None and version is not None:
            matches[path] = (period, int(version), -index)

    eligible = [
        path for path, (_, version, _) in matches.items() if use_v0 or version > 0
    ]
    dated = _filter_paths_by_date(eligible)
    if not dated:
        searched = ", ".join(str(root / pattern) for root, pattern in globs)
        reason = " Check access to the bucket and make sure it is mounted."
        if eligible:
            reason = " No candidate met the path date limits."
        elif matches:
            reason = (
                " Only version 0 matched and baked_data_use_v0 is disabled."
                " Set baked_data_use_v0=True to allow it."
            )
        raise _BakedDatasetNotFoundError(
            f"No eligible baked file for {name}. "
            f"Searched {searched or '(no configured path glob)'}.{reason} "
            "Set baked_data_use=False to use the derivation."
        )

    return max(get_latest_fileversions(dated), key=matches.__getitem__)


def _next_baked_path(name: str, period: date, *, v0: bool = False) -> Path:
    dataset = settings.datasets.get(name)
    if dataset is None or not dataset.baked:
        raise ValueError(f"{name} is not configured as a baked dataset")

    globs = _configured_dataset_globs(dataset, include_internal=True)
    for root, pattern in globs:
        if root.is_dir():
            filename = f"{name.replace('_', '-')}_p{period.isoformat()}_v0.parquet"
            path = root / Path(pattern).with_name(filename)
            if not v0:
                path = next_path_mkdir(path)
            if not path.relative_to(root).match(pattern):
                raise ValueError(f"Baked output {path} does not match {pattern}")
            if v0:
                path.parent.mkdir(parents=True, exist_ok=True)
            return path

    expected = ", ".join(str(root / pattern) for root, pattern in globs)
    raise FileNotFoundError(
        f"No mounted destination for baked dataset {name}: {expected}"
    )
