import duckdb as db
from nudb_config import settings

VSENSUR = settings.constants.venstresensur
VSENSUR_P1 = (
    int(VSENSUR) + 1
)  # +1 since records in the fall belong to the next school year


def _generate_utd_person_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    def _select(priority: int) -> str:
        return f"DISTINCT snr, pers_foedselsdato, pers_kjoenn, nudb_dataset_id, {priority} AS nudb_dataset_priority"

    igang = NudbData("igang").select(_select(1))
    avslutta = NudbData("avslutta").select(_select(2))
    eksamen = NudbData("eksamen").select(_select(3))
    snr2fodt = NudbData("freg_situttak").select(
        "DISTINCT snr, foedselsdato AS pers_foedselsdato, kjoenn AS pers_kjoenn"
    )
    slekt_snr = NudbData("slekt_snr")

    query = f"""
        CREATE VIEW
            {alias} AS
        SELECT DISTINCT
            T1.snr AS snr,
            -- Keep information from freg, if it's available
            CASE
                WHEN T2.pers_foedselsdato IS NOT NULL THEN T2.pers_foedselsdato
                ELSE                                       T1.pers_foedselsdato
            END AS pers_foedselsdato,
            CASE
                WHEN T2.pers_kjoenn IS NOT NULL THEN T2.pers_kjoenn
                ELSE                                 T1.pers_kjoenn
            END AS pers_kjoenn,

            T3.far_snr AS far_snr,
            T3.mor_snr AS mor_snr,

            CONCAT(T1.nudb_dataset_id, '>utd_person') AS nudb_dataset_id

        FROM (
            SELECT DISTINCT -- Should be DISTINCT by design, but add the clause just in case
                snr,
                FIRST(pers_foedselsdato     ORDER BY nudb_dataset_priority ASC NULLS LAST) AS pers_foedselsdato,
                FIRST(pers_kjoenn           ORDER BY nudb_dataset_priority ASC NULLS LAST) AS pers_kjoenn,
                FIRST(nudb_dataset_id       ORDER BY nudb_dataset_priority ASC NULLS LAST) AS nudb_dataset_id,
                FIRST(nudb_dataset_priority ORDER BY nudb_dataset_priority ASC NULLS LAST) AS nudb_dataset_priority

            FROM (

                SELECT DISTINCT -- Should be DISTINCT by design, but add the clause just in case
                    snr,
                    FIRST(pers_foedselsdato ORDER BY pers_foedselsdato DESC NULLS LAST) AS pers_foedselsdato,
                    FIRST(pers_kjoenn       ORDER BY pers_foedselsdato DESC NULLS LAST) AS pers_kjoenn,
                    nudb_dataset_id,
                    FIRST(nudb_dataset_priority) AS nudb_dataset_priority

                FROM (
                    {igang._get_query()}
                    UNION
                    {avslutta._get_query()}
                    UNION
                    {eksamen._get_query()}
                )

                GROUP BY
                    snr, nudb_dataset_id
            )

            GROUP BY
                snr
        ) AS T1

        LEFT JOIN
            ({snr2fodt._get_query()}) AS T2
        ON
            T1.snr = T2.snr

        LEFT JOIN
            {slekt_snr.alias} AS T3
        ON
            T1.snr = T3.snr;
    """

    connection.sql(query)


def _generate_slekt_snr_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    slekt = NudbData("slekt")
    fnr2snr = NudbData("_snrkat_fnr2snr")

    query = f"""
        CREATE VIEW
            {alias} AS
        SELECT
            T2.snr AS snr,
            T3.snr AS far_snr,
            T4.snr AS mor_snr,
            CONCAT(T1.nudb_dataset_id, '>slekt_snr') AS nudb_dataset_id
        FROM
            {slekt.alias} AS T1

        -- fnr -> snr
        LEFT JOIN
            {fnr2snr.alias} AS T2
        ON
            T1.fnr = T2.fnr

        -- far_fnr -> far_snr
        LEFT JOIN
            {fnr2snr.alias} AS T3
        ON
            T1.far_fnr = T3.fnr

        -- mor_fnr -> mor_snr
        LEFT JOIN
            {fnr2snr.alias} AS T4
        ON
            T1.mor_fnr = T4.fnr

        -- Keep the parents and provenance together on one relationship record.
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY T2.snr
            ORDER BY (T3.snr IS NOT NULL)::INT + (T4.snr IS NOT NULL)::INT DESC,
                     (NULLIF(TRIM(T1.far_fnr), '') IS NOT NULL)::INT +
                     (NULLIF(TRIM(T1.mor_fnr), '') IS NOT NULL)::INT DESC,
                     T3.snr, T4.snr, T1.nudb_dataset_id
        ) = 1
    """

    connection.sql(query)


def _generate_snr2alder16_view(alias: str, connection: db.DuckDBPyConnection) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    utd_hoeyeste = NudbData("utd_hoeyeste")
    freg = NudbData("freg_situttak")

    max_year = (
        utd_hoeyeste.select("MAX(CAST(utd_hoeyeste_aar AS INTEGER))")
        .sql()
        .fetchall()[0][0]
    )
    last_year = "NULL" if max_year is None else str(int(max_year))

    query = f"""
        CREATE VIEW
            {alias} AS
        SELECT DISTINCT
            snr,
            CAST(foedselsdato AS TIMESTAMP_S) AS pers_foedselsdato,
            CAST(birth_year AS VARCHAR) AS pers_foedselsaar,
            CAST(CASE
                WHEN {last_year} IS NULL THEN NULL
                WHEN birth_year + 16 >  {last_year}  THEN {last_year}
                WHEN birth_year + 16 <  {VSENSUR_P1} THEN {VSENSUR_P1} /* Venstrejustering */
                WHEN birth_year + 16 <= {last_year}  THEN birth_year + 16
            END AS VARCHAR) AS pers_aar_16,
            nudb_dataset_id || '>_snr2alder16' AS nudb_dataset_id
        FROM
            (SELECT snr, foedselsdato, nudb_dataset_id,
                    EXTRACT(YEAR FROM foedselsdato) AS birth_year
             FROM {freg.alias});
    """

    connection.sql(query)


def _generate_bokommune_16aar_snr(
    alias: str, connection: db.DuckDBPyConnection
) -> None:
    from nudb_use.datasets.nudb_data import NudbData

    bokomm = NudbData("bokommune_16aar_fnr").select(
        "fnr, komm_nr, innflyttingsdato, alderu_ved_innflytting, nudb_dataset_id"
    )
    fnr2snr = NudbData("_snrkat_fnr2snr")

    # Deduplicate to one row per person (snr) by keeping the row with the most
    # recent innflyttingsdato, then using higher alderu_ved_innflytting and
    # komm_nr as tie-breakers. We prioritize higher komm_nr because newer
    # kommune standards tend to have higher values.
    # Later we might want to swap some of this logic with actually checking
    # Klass to see if the kommune-codes are valid at the innflyttingsdate,
    # preferring the valid dates over the invalid ones...
    query = f"""
        CREATE VIEW
            {alias} AS
        WITH joined AS (
            SELECT
                s.snr,
                b.komm_nr,
                b.innflyttingsdato,
                b.alderu_ved_innflytting,
                b.nudb_dataset_id
            FROM
                {bokomm.alias} AS b
            LEFT JOIN
                {fnr2snr.alias} AS s
            ON
                b.fnr = s.fnr
            WHERE
                s.snr IS NOT NULL
        ),
        dedup_snr AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY snr
                    ORDER BY
                        innflyttingsdato DESC NULLS LAST,
                        alderu_ved_innflytting DESC NULLS LAST,
                        komm_nr DESC NULLS LAST
                ) AS snr_rank
            FROM
                joined
        )
        SELECT
            snr,
            komm_nr,
            innflyttingsdato,
            nudb_dataset_id || '>bokommune_16aar_snr' AS nudb_dataset_id
        FROM
            dedup_snr
        WHERE
            snr_rank = 1;
    """

    connection.sql(query)
