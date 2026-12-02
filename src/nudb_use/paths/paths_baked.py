"""Discover and allocate paths for configured baked datasets."""

from datetime import date
from pathlib import Path

from dapla_metadata.datasets.dapla_dataset_path_info import DaplaDatasetPathInfo
from fagfunksjoner.paths.versions import get_latest_fileversions
from nudb_config import settings

from nudb_use.paths.latest import _configured_dataset_globs
from nudb_use.paths.latest import _glob_configured_files
from nudb_use.paths.path_utils import next_path_mkdir


class _BakedDatasetNotFoundError(FileNotFoundError):
    """No eligible baked Parquet file exists for a configured dataset."""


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

    if not eligible:
        searched = ", ".join(str(root / pattern) for root, pattern in globs)
        reason = (
            " Only version 0 matched and baked_data_use_v0 is disabled."
            " Set baked_data_use_v0=True to allow it."
            if matches
            else ""
        )
        raise _BakedDatasetNotFoundError(
            f"No eligible baked file for {name}. "
            f"Searched {searched or '(no configured path glob)'}.{reason} "
            "Set baked_data_use=False to use the derivation."
        )

    return max(get_latest_fileversions(eligible), key=matches.__getitem__)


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
