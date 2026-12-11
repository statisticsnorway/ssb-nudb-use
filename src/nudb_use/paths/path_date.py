"""Filter input files by their data period and creation time."""

import os
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC
from datetime import date
from datetime import datetime
from functools import cache
from pathlib import Path
from pathlib import PurePosixPath

from google.cloud import storage  # type: ignore[import-untyped]
from nudb_config import settings

from nudb_use.nudb_logger import logger
from nudb_use.paths.path_parse import get_periods_from_path


def _mounted_gcs_object(path: Path) -> tuple[str, str] | None:
    mount_root = PurePosixPath("/buckets")
    mounted = PurePosixPath(path.as_posix())
    if not mounted.is_relative_to(mount_root):
        mounted = PurePosixPath(path.resolve().as_posix())
        if not mounted.is_relative_to(mount_root):
            return None

    environment = os.environ.get("DAPLA_ENVIRONMENT", "prod").lower()
    match mounted.relative_to(mount_root).parts:
        case ("shared", team, dataset, *name) if name:
            bucket = f"ssb-{team}-data-delt-{dataset}-{environment}"
        case ("delt-utdanning" | "produkt" as mount, *name) if name:
            bucket = f"ssb-{settings.dapla_team}-data-{mount}-{environment}"
        case _:
            raise ValueError(f"Cannot identify the GCS object mounted at {path}")
    return bucket, "/".join(name)


def _local_creation_date(path: Path) -> datetime | None:
    birthtime = getattr(path.stat(), "st_birthtime", None)
    if birthtime is not None:
        return datetime.fromtimestamp(birthtime, UTC)
    if sys.platform == "linux":
        # Python's stat result on Linux does not expose the filesystem birth time.
        result = subprocess.run(
            ["stat", "--printf=%w", "--", str(path.resolve())],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0 and result.stdout != "-":
            timestamp, offset = result.stdout.rsplit(" ", 1)
            return datetime.fromisoformat(timestamp + offset)
    return None


def _matches_period_cutoff(path: Path, max_period: date) -> bool:
    try:
        period = get_periods_from_path(path)
    except ValueError:
        period = None
    if isinstance(period, tuple):
        period = period[1] or period[0]
    if period is None:
        logger.warning(f"Could not determine the data period for {path}")
        return False
    return period <= max_period


def _matches_creation_cutoff(
    path: Path, max_created: datetime, get_client: Callable[[], storage.Client]
) -> bool:
    try:
        gcs_object = _mounted_gcs_object(path)
    except ValueError as error:
        logger.warning(str(error))
        return False

    if gcs_object is None:
        try:
            created = _local_creation_date(path)
        except FileNotFoundError:
            created = None
    else:
        bucket, name = gcs_object
        blob = get_client().bucket(bucket).get_blob(name)
        created = blob.time_created if blob is not None else None

    if created is None:
        logger.warning(f"Could not determine the creation time for {path}")
        return False
    return created <= max_created


def _filter_paths_by_date(paths: list[Path]) -> list[Path]:
    period_cutoff = settings.options.paths_max_period_date
    max_period = period_cutoff.date() if period_cutoff is not None else None
    max_created = settings.options.paths_max_creation_date
    if max_period is None and max_created is None:
        return paths
    # Interpret an unzoned creation cutoff as UTC.
    if max_created is not None and max_created.utcoffset() is None:
        max_created = max_created.replace(tzinfo=UTC)

    get_client = cache(storage.Client)
    return [
        path
        for path in dict.fromkeys(paths)
        if (max_period is None or _matches_period_cutoff(path, max_period))
        and (
            max_created is None
            or _matches_creation_cutoff(path, max_created, get_client)
        )
    ]
