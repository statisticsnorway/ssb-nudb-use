import subprocess
import sys
from datetime import UTC
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from nudb_config import settings

from nudb_use.paths import latest
from nudb_use.paths import path_date


def test_shared_selection_applies_both_cutoffs_before_version_ranking(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    older = tmp_path / "sample_p2021-01-01_v1.parquet"
    new_version = tmp_path / "sample_p2021-01-01_v2.parquet"
    later_period = tmp_path / "sample_p2021-01-01_p2022-01-01_v1.parquet"
    undated = tmp_path / "sample_v3.parquet"
    for path in (older, new_version, later_period, undated):
        path.touch()

    monkeypatch.setattr(latest, "POSSIBLE_PATHS", [tmp_path])
    monkeypatch.setattr(settings.options, "paths_max_period_date", datetime(2021, 1, 1))
    monkeypatch.setattr(
        settings.options, "paths_max_creation_date", datetime(2021, 2, 1)
    )
    dates = {
        older: datetime(2021, 2, 1, tzinfo=UTC),
        new_version: datetime(2021, 2, 2, tzinfo=UTC),
    }
    monkeypatch.setattr(path_date, "_local_creation_date", dates.__getitem__)

    assert latest.latest_shared_paths("sample") == older


def test_birthtime_is_used_for_local_files(monkeypatch: pytest.MonkeyPatch) -> None:
    stat = SimpleNamespace(st_birthtime=1, st_ctime=2, st_mtime=3)
    monkeypatch.setattr(Path, "stat", Mock(return_value=stat))

    assert path_date._local_creation_date(
        Path("file.parquet")
    ) == datetime.fromtimestamp(1, UTC)


def test_linux_reads_filesystem_birth_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(Path, "stat", Mock(return_value=SimpleNamespace(st_ctime=1)))
    monkeypatch.setattr(
        subprocess,
        "run",
        Mock(
            return_value=SimpleNamespace(
                returncode=0, stdout="2025-01-01 01:00:00.123456789 +0100"
            )
        ),
    )

    assert path_date._local_creation_date(Path("file.parquet")) == datetime(
        2025, 1, 1, 0, 0, 0, 123456, tzinfo=UTC
    )


def test_mounted_paths_use_only_gcs_creation_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = [
        Path("/buckets/delt-utdanning/input/local.parquet"),
        Path("/buckets/shared/another-team/dataset/input/shared.parquet"),
        Path("/buckets/produkt/input/product.parquet"),
        Path("/buckets/unknown/input/unresolved.parquet"),
    ]
    cutoff = datetime(2025, 1, 1, tzinfo=UTC)
    client = Mock()
    client.bucket.return_value.get_blob.side_effect = [
        SimpleNamespace(time_created=cutoff, updated=datetime(2026, 1, 1, tzinfo=UTC)),
        SimpleNamespace(time_created=datetime(2025, 1, 2, tzinfo=UTC)),
        None,
    ]
    client_factory = Mock(return_value=client)
    local_date = Mock(side_effect=AssertionError("Used local timestamps on a mount"))
    monkeypatch.setattr("google.cloud.storage.Client", client_factory)
    monkeypatch.setattr(path_date, "_local_creation_date", local_date)
    monkeypatch.setenv("DAPLA_ENVIRONMENT", "PROD")
    monkeypatch.setattr(settings.options, "paths_max_creation_date", cutoff)

    assert path_date._filter_paths_by_date(paths) == paths[:1]
    assert [call.args[0] for call in client.bucket.call_args_list] == [
        "ssb-utd-nudb-data-delt-utdanning-prod",
        "ssb-another-team-data-delt-dataset-prod",
        "ssb-utd-nudb-data-produkt-prod",
    ]
    get_blob = client.bucket.return_value.get_blob
    assert [call.args[0] for call in get_blob.call_args_list] == [
        "input/local.parquet",
        "input/shared.parquet",
        "input/product.parquet",
    ]
    client_factory.assert_called_once()
    local_date.assert_not_called()
