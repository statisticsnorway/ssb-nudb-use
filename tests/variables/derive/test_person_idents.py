import duckdb
import pandas as pd

from nudb_use.datasets.macros import _DUCKDB_MACROS
from nudb_use.variables.derive.person_idents import snr_mrk


def test_snr_mrk() -> None:
    df = pd.DataFrame(
        {"snr": ["1234567", "123", pd.NA, " 1234567", "1234567 ", "123 567"]}
    )

    result = snr_mrk(df)

    assert result["snr_mrk"].tolist() == [True, False, False, False, False, False]
    assert str(result["snr_mrk"].dtype) == "bool[pyarrow]"


def test_snr_mrk_macro_matches_derive() -> None:
    data = pd.DataFrame(
        {
            "snr": [
                "1234567",
                "Ab12cD3",
                " Ab12cD3 ",
                "\tAb12cD3\n",
                "\x1cAb12cD3\u00a0",
                None,
                "",
                " \t",
                "Ab1234",
                "Ab123456",
                "Ab12-34",
                "Ab12 34",
                "Æb12345",
                "\N{FULLWIDTH DIGIT ONE}234567",
                "Ab12cD3\u200b",
                "123e4567-e89b-42d3-a456-426614174000",
            ]
        }
    )
    expected = snr_mrk(data)["snr_mrk"].tolist()

    with duckdb.connect() as connection:
        connection.execute(_DUCKDB_MACROS)
        connection.register("identifiers", data.assign(row_id=data.index))
        result = connection.execute(
            "SELECT SNR_MRK(snr) FROM identifiers ORDER BY row_id"
        ).fetchall()

    assert result == [(value,) for value in expected]
