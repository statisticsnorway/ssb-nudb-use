from pathlib import Path
from typing import Any

import pandas as pd
import pytest

import nudb_use
from nudb_use.datasets import NudbData
from nudb_use.datasets import reset_nudb_database


def patch_nudb_database_standalone(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    """Helper to reset the DB, write mock files for standalone datasets, and patch paths."""
    reset_nudb_database()

    basepath = tmp_path / "local" / "nudb-data"
    nudbpath = basepath / "klargjorte-data"
    nudbpath.mkdir(parents=True)

    datasets = [
        "gr_karakterer",
        "gr_nasjprov",
        "vg_karakterer",
        "vg_vitnemaal",
        "vg_vitnemaal_karakterer",
    ]

    # Create a small dummy parquet file for each dataset
    for name in datasets:
        df = pd.DataFrame({"snr": ["12345678901"], "test_column": [42]})
        df.to_parquet(nudbpath / f"{name}_p2026_v1.parquet")

    # Patch potential paths so latest_shared_path looks in our temp directory
    monkeypatch.setattr(nudb_use.paths.latest, "POSSIBLE_PATHS", [basepath])
    monkeypatch.setattr(nudb_use.settings.options, "baked_data_use", False)


def test_standalone_datasets_end_to_end(tmp_path: Path, monkeypatch: Any) -> None:
    """Test that all standalone datasets resolve properly and return expected data."""
    patch_nudb_database_standalone(tmp_path, monkeypatch)

    datasets = [
        "gr_karakterer",
        "gr_nasjprov",
        "vg_karakterer",
        "vg_vitnemaal",
        "vg_vitnemaal_karakterer",
    ]

    for name in datasets:
        # 1. Instantiate the dataset via the lazy loader NudbData
        data = NudbData(name)

        # 2. Fetch as a pandas DataFrame
        df = data.df()

        # 3. Assert correct structure and contents
        assert not df.empty
        assert "test_column" in df.columns
        assert df["test_column"].iloc[0] == 42

        # Verify that the correct dataset tag is appended
        assert df["nudb_dataset_id"].iloc[0] == name
