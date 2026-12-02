import duckdb as db

from nudb_use.nudb_logger import logger


def _generate_utd_hoeyeste_last_view(
    alias: str,
    connection: db.DuckDBPyConnection,
) -> None:
    from nudb_use.datasets import NudbData  # Avoids circular import

    utd_hoyeste_view = NudbData("utd_hoeyeste")
    logger.info("Deriving `utd_hoyeste_last` as view - latest, highest education.")
    query = f"""
    CREATE VIEW {alias} AS
    SELECT
        * EXCLUDE (nudb_dataset_id) REPLACE (
            CAST(CAST(utd_foerste_aar AS INTEGER) AS VARCHAR) AS utd_foerste_aar,
            CAST(CAST(utd_hoeyeste_aar AS INTEGER) AS VARCHAR) AS utd_hoeyeste_aar,
            CAST(last_utd_hoeyeste_aar AS VARCHAR) AS last_utd_hoeyeste_aar
        ),
        nudb_dataset_id || '>utd_hoeyeste_last' AS nudb_dataset_id
    FROM (
        SELECT
            *,
            MAX(CAST(utd_hoeyeste_aar AS INTEGER)) OVER (PARTITION BY SNR) AS last_utd_hoeyeste_aar
        FROM
            {utd_hoyeste_view.alias}
        WHERE
            LENGTH(snr) = 7
    )

    WHERE
        last_utd_hoeyeste_aar = CAST(utd_hoeyeste_aar AS INTEGER);
    """
    connection.execute(query)


def _generate_utd_hoeyeste_view(
    alias: str,
    connection: db.DuckDBPyConnection,
    *,
    max_utd_skoleaar_start: int | None = None,
) -> None:
    from nudb_use.datasets import NudbData  # Avoids circular import

    eksamen_avslutta_hoeyeste = NudbData("eksamen_avslutta_hoeyeste")
    school_year_filter = ""
    if max_utd_skoleaar_start is not None:
        school_year_filter = f"WHERE COALESCE(TRY_CAST(utd_skoleaar_start AS INTEGER) <= {max_utd_skoleaar_start}, TRUE)"
    logger.info(
        "Deriving `utd_hoeyeste` with max_utd_skoleaar_start=%s.",
        max_utd_skoleaar_start,
    )

    query = f"""
        CREATE OR REPLACE VIEW {alias} AS

        WITH T0 AS (
            SELECT
                snr,
                PREP_NUS2000(nus2000) AS nus2000,
                COALESCE(utd_aktivitet_slutt, uh_eksamen_dato) AS utd_hoeyeste_dato,
                UTD_HOEYESTE_RANGERING(
                    nus2000,
                    uh_eksamen_dato,
                    uh_eksamen_studpoeng,
                    uh_gruppering_nus,
                    utd_aktivitet_slutt,
                    utd_klassetrinn,
                    utd_skoleaar_start,
                    utd_rectype,
                    utd_studieland,
                    utd_datakilde
                ) AS utd_hoeyeste_rangering,
                PREP_UTD_DATAKILDE(utd_datakilde) AS utd_datakilde,
                PREP_UTD_KLASSETRINN(utd_klassetrinn) AS utd_klassetrinn,
                utd_studieland,
                UTD_HOEYESTE_AAR(utd_hoeyeste_dato) AS utd_hoeyeste_aar,
                utd_hendelse_id,
                nudb_dataset_id
            FROM
                {eksamen_avslutta_hoeyeste.alias}
            {school_year_filter}
        ),

        T1 AS (
            SELECT
                T0.*,
                /* Combine ranking with identifier to make it unique */
                CONCAT(utd_hoeyeste_rangering, UTD_HENDELSE_ID_2STR(utd_hendelse_id)) AS uid_rangering,
                MAX(uid_rangering) OVER (
                    PARTITION BY snr
                    ORDER BY utd_hoeyeste_aar
                    RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                ) AS cummax_between_max_within_uid_rangering
            FROM T0
        )

        SELECT DISTINCT
            /*=== PERSON ====================================================================================*/
            snr,

            /*=== RECORD INFO================================================================================*/
            utd_datakilde,
            utd_klassetrinn,
            utd_studieland,

            /* First year we a have registered value. Relevant for utd_foreldres_utdnivaa_16aar */
            CAST(MIN(utd_hoeyeste_aar) OVER (PARTITION BY snr) AS VARCHAR) AS utd_foerste_aar,

            utd_hoeyeste_dato,
            CAST(utd_hoeyeste_aar AS VARCHAR) AS utd_hoeyeste_aar,
            utd_hoeyeste_rangering,
            utd_hendelse_id,
            nudb_dataset_id || '>utd_hoeyeste' AS nudb_dataset_id,

            /*=== NUS2000 ===================================================================================*/
            nus2000                                                         AS utd_hoeyeste_nus2000_ujustert,
            DOWNGRADE_UTD_HOEYESTE_NUS2000(nus2000, utd_hoeyeste_rangering) AS utd_hoeyeste_nus2000 /* 3 -> 2 */
        FROM
            T1
        WHERE
            uid_rangering==cummax_between_max_within_uid_rangering;
    """

    connection.execute(query)
