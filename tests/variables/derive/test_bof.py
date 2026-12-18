from pathlib import Path

import pandas as pd
import pytest

from nudb_use.datasets import NudbData
from nudb_use.datasets import nudb_database as database_module
from nudb_use.datasets.nudb_database import _NudbDatabase
from nudb_use.variables.derive import bof as bof_module


def test_bof_eierforhold_resets_index_and_falls_back_on_orgnrbed(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    tmp_path: Path,
) -> None:
    catalogue = pd.DataFrame(
        {
            "orgnr_foretak": ["111", "999", "111", "999", "333", "333", "111"],
            "orgnrbed": ["bed-a", "bed-c", "bed-a", "bed-c", "bed-d", "bed-d", "bed-b"],
            "bof_eierforhold": ["1", "5", "4", "4", None, "1", "4"],
            "bof_period_date": pd.to_datetime(
                ["2025", "2025", "2020", "2020", "2025", "2020", "2025"]
            ),
        }
    )
    database = _NudbDatabase()
    monkeypatch.setattr(database_module, "nudb_database", database)
    monkeypatch.setattr("nudb_use.datasets.nudb_data.nudb_database", database)
    path = tmp_path / "ownership.parquet"
    catalogue.to_parquet(path)
    NudbData.from_parquet(path, name="_bof_eierforhold", force=True)

    df = pd.DataFrame(
        {
            "orgnr_foretak": ["111", "222", "333", "111"],
            "orgnrbed": ["bed-c", "bed-c", "bed-missing", "bed-a"],
        },
        index=[10, 20, 30, 40],
    )

    result = bof_module.bof_eierforhold(df.copy())

    assert result.index.tolist() == [0, 1, 2, 3]
    pd.testing.assert_series_equal(
        result["bof_eierforhold"],
        pd.Series(["1", "5", pd.NA, "1"], index=[0, 1, 2, 3], name="bof_eierforhold"),
        check_dtype=False,
    )

    caplog.clear()
    empty = bof_module.bof_eierforhold(df.iloc[:0])
    assert empty.empty
    assert "bof_eierforhold" in empty
    assert "because the left dataset in the derive is empty" in caplog.text
