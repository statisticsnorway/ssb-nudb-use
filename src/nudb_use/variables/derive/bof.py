import pandas as pd
from nudb_config import settings

from nudb_use.datasets import NudbData
from nudb_use.datasets import nudb_database as database_module
from nudb_use.nudb_logger import logger
from nudb_use.variables.derive.all_data_helpers import _warn_if_empty_left
from nudb_use.variables.derive.derive_decorator import wrap_derive

__all__ = [
    "bof_eierforhold",
    "bof_naering1_sn2025",
    "bof_naering2_sn2025",
    "bof_naering3_sn2025",
]


def _percent_notna(s: pd.Series) -> float:
    return 0.0 if not len(s) else float(round(s.notna().sum() / len(s) * 100, 2))


def bof_naeringer_s2025(df: pd.DataFrame, num: int) -> pd.DataFrame:
    bof: pd.DataFrame = (
        NudbData("bof_situttak")
        .select(f"orgnrbed, sn2025_{num} as bof_naering{num}_sn2025")
        .where(f"sn2025_{num} is DISTINCT FROM NULL AND orgnrbed is DISTINCT FROM NULL")
        .df()
    )
    # vi kobler bare på orgnrbed?
    _warn_if_empty_left(f"bof_naering{num}_sn2025", df)
    return df.merge(bof, on="orgnrbed", how="left")


@wrap_derive
def bof_naering1_sn2025(  # noqa:DOC201
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Derive bof_naering1_sn2025."""
    return bof_naeringer_s2025(df, 1)


@wrap_derive
def bof_naering2_sn2025(  # noqa:DOC201
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Derive bof_naering2_sn2025."""
    return bof_naeringer_s2025(df, 2)


@wrap_derive
def bof_naering3_sn2025(  # noqa:DOC201
    df: pd.DataFrame,
) -> pd.DataFrame:
    """Derive bof_naering3_sn2025."""
    return bof_naeringer_s2025(df, 3)


@wrap_derive
def bof_eierforhold(df: pd.DataFrame) -> pd.Series:
    """Derive bof_eierforhold."""
    metadata = settings.variables["bof_eierforhold"]
    datasets = metadata.derived_uses_datasets

    if datasets is None or len(datasets) != 1:
        raise ValueError(f"Expected a single dataset name, got: {datasets}.")
    else:
        dataset: str = datasets[0]

    catalogue = NudbData(dataset)
    _warn_if_empty_left("bof_eierforhold", df)
    if len(df) == 0:
        return pd.Series(
            index=df.index, dtype="string[pyarrow]", name="bof_eierforhold"
        )

    # DuckDB scans this local dataframe directly. Keep duplicate input rows and
    # restore their order after the joins, independently of snapshot ordering.
    bof_input = df[["orgnr_foretak"]].copy()
    bof_input["orgnrbed"] = df.get("orgnrbed", None)
    bof_input["row_id"] = range(len(df))

    # A single-snapshot Parquet override may have no period column.
    period = (
        "bof_period_date"
        if "bof_period_date" in catalogue.get_available_cols()
        else "NULL::DATE"
    )
    connection = database_module.nudb_database.get_connection()
    # Take the latest snapshot even when its value is missing, so the fallback
    # uses orgnrbed. For ties, use the lowest non-null code for stable results.
    result: pd.DataFrame = connection.sql(f"""
        WITH inputs AS (
            SELECT row_id,
                NULLIF(CAST(orgnr_foretak AS VARCHAR), '000000000') AS orgnr_foretak,
                NULLIF(CAST(orgnrbed AS VARCHAR), '000000000') AS orgnrbed
            FROM bof_input
        ),
        snapshots AS (
            SELECT orgnr_foretak, orgnrbed, bof_eierforhold, {period} AS period_date
            FROM {catalogue.alias}
            WHERE orgnr_foretak IN (SELECT orgnr_foretak FROM inputs)
               OR orgnrbed IN (SELECT orgnrbed FROM inputs)
        ),
        foretak AS (
            SELECT orgnr_foretak,
                first(bof_eierforhold ORDER BY period_date DESC NULLS LAST,
                      bof_eierforhold ASC NULLS LAST) AS ownership
            FROM snapshots
            GROUP BY orgnr_foretak
        ),
        bedrift AS (
            SELECT orgnrbed,
                first(bof_eierforhold ORDER BY period_date DESC NULLS LAST,
                      bof_eierforhold ASC NULLS LAST) AS ownership
            FROM snapshots
            GROUP BY orgnrbed
        )
        SELECT f.ownership AS foretak_ownership,
               coalesce(f.ownership, b.ownership) AS bof_eierforhold
        FROM inputs i
        LEFT JOIN foretak f ON i.orgnr_foretak = f.orgnr_foretak
        LEFT JOIN bedrift b ON i.orgnrbed = b.orgnrbed
        ORDER BY i.row_id
    """).df()

    logger.info(
        f"Joining `bof_eierforhold` first on orgnr_foretak (preferred by UH). "
        f"Filled on {_percent_notna(result['foretak_ownership'])}%"
    )
    eierf = result["bof_eierforhold"].astype("string[pyarrow]").set_axis(df.index)
    if "orgnrbed" in df.columns:
        logger.info(
            f"After fallback to orgnrbed, bof_eierforhold filled on {_percent_notna(eierf)}%"
        )
    return eierf
