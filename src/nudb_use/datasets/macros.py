from nudb_config import settings

VIDEREUTDANNING_UHGRUPPE = tuple(settings.constants.videreutd_uhgrupper)
VENSTRESENSUR = settings.constants.venstresensur
FULLF_GRUNNSKOLE_NUS2000 = "201199"
_MACRO = "CREATE OR REPLACE MACRO"
_UHNUS = ["6", "7", "8"]
_DATE_WIDTH = 8
_MAX_DATE = "9" * _DATE_WIDTH
_MIN_DATE = "0" * _DATE_WIDTH
# Match the whitespace removed by Python's str.strip() in the snr_mrk derive.
_SNR_WHITESPACE = (
    "\t\n\v\f\r\x1c\x1d\x1e\x1f \x85\xa0\u1680"
    "\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)

# hope we always only have one (allowed) width/length per variable
_WIDTH_UH_INSTITUSJON_ID = settings.variables.uh_institusjon_id.length[0]  # type: ignore
_WIDTH_UTD_UTDANNINGSTYPE = settings.variables.utd_utdanningstype.length[0]  # type: ignore
_WIDTH_UTD_HENDELSE_ID = 17  # defined here to avoid circular import

_DUCKDB_MACROS = f"""

{_MACRO} SNR_MRK(snr) AS
    COALESCE(REGEXP_FULL_MATCH(TRIM(snr, '{_SNR_WHITESPACE}'), '[A-Za-z0-9]{{7}}'), FALSE);


{_MACRO} PREP_NUS2000(nus2000) AS
    COALESCE(nus2000, '999999');


{_MACRO} PREP_UTD_KLASSETRINN(utd_klassetrinn) AS
    LPAD(COALESCE(CAST(utd_klassetrinn AS VARCHAR), '00'), 2, '0');


{_MACRO} PREP_UHGRUPPE(uh_gruppering_nus) AS
    LPAD(COALESCE(CAST(uh_gruppering_nus AS VARCHAR), '00'), 2, '0');


{_MACRO} PREP_UTD_DATAKILDE(uh_gruppering_nus) AS
    LPAD(COALESCE(CAST(uh_gruppering_nus AS VARCHAR), '00'), 2, '0');


{_MACRO} PREP_UTD_SKOLEAAR_START(utd_skoleaar_start) AS
    COALESCE(CAST(utd_skoleaar_start AS VARCHAR), '{VENSTRESENSUR}');


{_MACRO} PREP_AND_INVERT_UTD_STUDIELAND(utd_studieland) AS /* Use substr to avoid underflow in 999 - .... */
    LPAD(CAST(999 - CAST(SUBSTR(COALESCE(utd_studieland, '999'), 1, 3) AS INTEGER) AS VARCHAR), 3, '0');


{_MACRO} YEAR_PLUS_ONE(utd_skoleaar_start) AS
    CAST(utd_skoleaar_start AS INTEGER) + 1;


{_MACRO} STOP_DATE_FROM_SCHOOL_YEAR(utd_skoleaar_start) AS
    make_date(YEAR_PLUS_ONE(utd_skoleaar_start), 1, 1);


{_MACRO} PREP_UTD_AKTIVITET_SLUTT(
    utd_aktivitet_slutt,
    uh_eksamen_dato,
    utd_skoleaar_start
) AS
    COALESCE(utd_aktivitet_slutt, uh_eksamen_dato, STOP_DATE_FROM_SCHOOL_YEAR(utd_skoleaar_start));


{_MACRO} PREP_UH_EKSAMEN_STUDPOENG(uh_eksamen_studpoeng) AS
    COALESCE(uh_eksamen_studpoeng, 0);


{_MACRO} IS_EKSAMENER_120_STUDP(uh_eksamen_dato, uh_eksamen_studpoeng, uh_gruppering_nus, utd_rectype) AS
    utd_rectype = '3' AND
    uh_eksamen_dato IS NOT NULL AND
    uh_eksamen_studpoeng IS NOT NULL AND
    uh_eksamen_studpoeng > 0 AND
    uh_gruppering_nus NOT IN {VIDEREUTDANNING_UHGRUPPE};


{_MACRO} IS_EKSAMENER_60_STUDP_VIDEREUTDANNING(uh_eksamen_dato, uh_eksamen_studpoeng, uh_gruppering_nus, utd_rectype) AS
    utd_rectype = '3' AND
    uh_eksamen_dato IS NOT NULL AND
    uh_eksamen_studpoeng IS NOT NULL AND
    uh_eksamen_studpoeng > 0 AND
    uh_gruppering_nus IN {VIDEREUTDANNING_UHGRUPPE};


{_MACRO} TRINN_PLASSERING(
   nus2000,
   nivaa2000,
   uh_eksamen_dato,
   uh_eksamen_studpoeng,
   utd_aktivitet_slutt,
   is_eksamener_60_studp_videreutdanning,
   is_eksamener_120_studp,
   utd_klassetrinn,
   utd_rectype
) AS
    CASE
        WHEN nivaa2000 IN {_UHNUS} AND utd_rectype == '4'                                                                 THEN '4'
        WHEN nivaa2000 IN {_UHNUS} AND is_eksamener_60_studp_videreutdanning                                               THEN '4'
        WHEN nivaa2000 IN {_UHNUS} AND utd_rectype == '3'               AND is_eksamener_120_studp                        THEN '3'
        WHEN nivaa2000 == '3'      AND utd_klassetrinn IN ['10', '11']  AND utd_aktivitet_slutt >= make_date(1975, 10, 1) THEN '1'
        WHEN nivaa2000 == '3'                                           AND utd_aktivitet_slutt >= make_date(1995, 10, 1) THEN '1'
        WHEN   nus2000 == '999999'                                                                                        THEN '0'
                                                                                                                          ELSE '2'
    END;


{_MACRO} DATE2STR(x) AS
    strftime(x, '%Y%m%d');


{_MACRO} INVERT_DATE(x) AS
    LPAD(CAST({_MAX_DATE} - CAST(DATE2STR(x) AS INTEGER) AS VARCHAR), {_DATE_WIDTH}, '0');


{_MACRO} UTD_HOEYESTE_AAR(utd_hoeyeste_dato) AS
    CASE
        WHEN MONTH(utd_hoeyeste_dato) <= 9 THEN YEAR(utd_hoeyeste_dato)
                                           ELSE YEAR(utd_hoeyeste_dato) + 1
    END;


{_MACRO} TRINN3_DATE_TIEBREAK(utd_aktivitet_slutt) AS
    CONCAT(
        LPAD(CAST(9999 - UTD_HOEYESTE_AAR(utd_aktivitet_slutt) AS VARCHAR), 4, '0'),
        LPAD(CAST(
            CASE WHEN MONTH(utd_aktivitet_slutt) >= 10 THEN MONTH(utd_aktivitet_slutt) - 9
                                                        ELSE MONTH(utd_aktivitet_slutt) + 3
            END AS VARCHAR
        ), 2, '0'),
        strftime(utd_aktivitet_slutt, '%d')
    );


{_MACRO} UTD_HOEYESTE_RANGERING(
    _nus2000,
    _uh_eksamen_dato,
    _uh_eksamen_studpoeng,
    _uh_gruppering_nus,
    _utd_aktivitet_slutt,
    _utd_klassetrinn,
    _utd_skoleaar_start,
    _utd_rectype,
    _utd_studieland,
    _utd_datakilde
) AS (
    /* ======================================================================================================================= */
    /* === Step 0: Handle Missing Values                                                                                   === */
    /* ======================================================================================================================= */

    WITH T0 AS (
        SELECT
            PREP_NUS2000(_nus2000) AS nus2000,
            _uh_eksamen_dato AS uh_eksamen_dato,
            PREP_UH_EKSAMEN_STUDPOENG(_uh_eksamen_studpoeng) AS uh_eksamen_studpoeng,
            PREP_UHGRUPPE(_uh_gruppering_nus) AS uh_gruppering_nus,
            PREP_UTD_AKTIVITET_SLUTT(_utd_aktivitet_slutt, _uh_eksamen_dato, _utd_skoleaar_start) AS utd_aktivitet_slutt,
            PREP_UTD_KLASSETRINN(_utd_klassetrinn) AS utd_klassetrinn,
            PREP_UTD_SKOLEAAR_START(_utd_skoleaar_start) AS utd_skoleaar_start,
            PREP_UTD_DATAKILDE(_utd_datakilde) AS utd_datakilde,
            PREP_AND_INVERT_UTD_STUDIELAND(_utd_studieland) AS utd_inverse_studieland,
            _utd_rectype AS utd_rectype
    ),

    /* ======================================================================================================================= */
    /* === Step 1: Identify Exam Rows Crossing Studiepoeng Thresholds and NUS Nivaa                                       === */
    /* ======================================================================================================================= */

    T1 AS (
        SELECT
            *,
            IS_EKSAMENER_120_STUDP(
                uh_eksamen_dato,
                uh_eksamen_studpoeng,
                uh_gruppering_nus,
                utd_rectype
            ) AS is_eksamener_120_studp,
            IS_EKSAMENER_60_STUDP_VIDEREUTDANNING(
                uh_eksamen_dato,
                uh_eksamen_studpoeng,
                uh_gruppering_nus,
                utd_rectype
            ) AS is_eksamener_60_studp_videreutdanning,
            SUBSTR(nus2000, 1, 1) AS nivaa2000
        FROM
            T0
    ),


    /* ======================================================================================================================= */
    /* === Step 2: Classify Type of Record                                                                                 === */
    /* ======================================================================================================================= */
    /*     4 = Degree (Grad) From UH (Univseritet og Høgskoler)                                                                */
    /*     3 = Combined Exam Records from UH                                                                                   */
    /*     2 = Other Completed Educations                                                                                      */
    /*     1 = Lower Level Completions From VGS (VG1 and VG2). Prioritized Lower than Grunnskole                               */
    /*     0 = Missing nus2000 code, or nus2000 == '999999'                                                                    */
    /* ======================================================================================================================= */

    T2 AS (
        SELECT
            *,
            TRINN_PLASSERING(
                nus2000,
                nivaa2000,
                uh_eksamen_dato,
                uh_eksamen_studpoeng,
                utd_aktivitet_slutt,
                is_eksamener_60_studp_videreutdanning,
                is_eksamener_120_studp,
                utd_klassetrinn,
                utd_rectype
            ) AS trinn_plassering
        FROM
            T1
    ),

    /* ======================================================================================================================= */
    /* === Step 3: Date Tie Breakers, NUS nivaa, Allmenne Fag and PPU/Forberedende Prøver                                  === */
    /* ======================================================================================================================= */
    /*     For record types 2 and 4 we don't consider the date (yet).                                                          */
    /*     For record type 3 we prioritize the first valid education year, then the newest record within that education year.   */
    /*     For record type 0 and 1 we prioritize the latest/newest records.                                                    */
    /*     We overflow nivaa2000 such that 9 gets mapped to 0, as 9 should be prioritized last.                                */
    /*     We identify and down prioritize allmenne fag                                                                        */
    /* ======================================================================================================================= */

    T3 AS (
        SELECT
            *,
            CASE
                WHEN SUBSTR(trinn_plassering, 1, 1) == '3'        THEN TRINN3_DATE_TIEBREAK(utd_aktivitet_slutt)
                WHEN SUBSTR(trinn_plassering, 1, 1) IN ('2', '4') THEN '{_MIN_DATE}'
                                                                  ELSE DATE2STR(utd_aktivitet_slutt)
            END AS first_date_tiebreak,
            DATE2STR(utd_aktivitet_slutt) AS last_date_tiebreak,
            RIGHT(CAST(CAST(nivaa2000 AS INTEGER) + 1 AS VARCHAR), 1) AS nivaa2000_overflowed,
            CASE WHEN SUBSTR(nus2000, 2, 1) == '0' THEN '0'
                                                   ELSE '1'
            END AS allmenne_fag,
            CASE WHEN uh_gruppering_nus == '01' THEN '0'
                 WHEN uh_gruppering_nus == '23' THEN '1'
                                                ELSE '9'
            END AS ppu_forberedende_proever
        FROM
            T2
    )


    /* ======================================================================================================================= */
    /* === Step 4: Create Ranking Number                                                                                   === */
    /* ======================================================================================================================= */
    /*    Kjell (01/06/26): Added utd_datakilde to the end of the ranking number. The main idea here, is that we use the last  */
    /*    8 digits as tiebreakers, ensuring that we don't get duplicates. They are not 'faglig' sound, but they are            */
    /*    deterministic. I.e., they don't really decide what record is the best, but they stop us from getting duplicates.     */
    /* ======================================================================================================================= */

    SELECT CONCAT(
        trinn_plassering,           /* [   00] [1] Record Type.                                                                */
        first_date_tiebreak,        /* [01-09] [8] Trinn 3: Inverted education year, shifted month/day.                        */
        nivaa2000_overflowed,       /* [   10] [1] Nivaa nus2000 overflowed such that 9 is mapped to 0.                        */
        utd_klassetrinn,            /* [11-12] [2] Klassetrinn (Higher = better).                                              */
        allmenne_fag,               /* [   13] [1] Allmenne Fag (Allmenne fag = 0, other = 1).                                 */
        ppu_forberedende_proever,   /* [   14] [1] Forberedene Prøver is Worst (0) PPU is better (1) Other is best (9).        */
        last_date_tiebreak,         /* [15-22] [8] Last Date Tiebreak. Newer is Better.                                        */
        nus2000,                    /* [23-28] [6] NUS2000 Tiebreak. Higher NUS2000 is "Better".                               */
        utd_inverse_studieland,     /* [29-31] [3] Studieland Tiebreak. Lower Studieland is "Better" (Norway is "Best")        */
        utd_datakilde               /* [32-33] [2] Kilde Tiebreak. Higher Kilde is "Better."                                   */
    ) FROM T3

);


{_MACRO} DOWNGRADE_UTD_HOEYESTE_NUS2000(utd_hoeyeste_nus2000, utd_hoeyeste_nus2000_rangering) AS
    /* This code is volatile! It depends on how the ranking number is created! */
    CASE
        WHEN SUBSTR(utd_hoeyeste_nus2000_rangering, 1, 1) == '1' THEN '{FULLF_GRUNNSKOLE_NUS2000}'
        ELSE utd_hoeyeste_nus2000
    END;


{_MACRO} VJUST_UTD_HOEYESTE_AAR(utd_hoeyeste_aar, utd_foerste_aar) AS
    /* utd_hoeyeste_aar is the current year of the BU/UTD_HOEYESTE record, and utd_foreste_aar is the year           */
    /* in which a person got their first BU/UTD_HOEYESTE record. When deriving SOSBAK/UTD_FORELDRES_UTDNIVAA         */
    /* We keep the first valid BU record of the parent, if there are no records before the child has turned 16       */
    /* We achieve this by VJUSTING the first record, to the first possible value of utd_hoeyeste_aar (VENSTRESENSUR) */
    CASE WHEN CAST(utd_hoeyeste_aar AS INTEGER) <= CAST(utd_foerste_aar AS INTEGER)
         THEN {VENSTRESENSUR} ELSE CAST(utd_hoeyeste_aar AS INTEGER) END;


{_MACRO} BOOL2DUMMY(x) AS
    COALESCE(CAST(CAST(x AS BOOLEAN) AS INTEGER), 0);


{_MACRO} UTD_HOVEDAKTIVITET_PRIO(uh_erhovedaktivitet, fa_erhovedaktivitet, vg_erhovedaktivitet) AS
    /* Higher is better, if you have missing/False in all you get 0, otherwise we have 1 for vg */
    /* 2 for fagskole, and 3 for uh                                                             */
    GREATEST(
        3 * BOOL2DUMMY(uh_erhovedaktivitet),
        2 * BOOL2DUMMY(fa_erhovedaktivitet),
        1 * BOOL2DUMMY(vg_erhovedaktivitet)
    );


{_MACRO} PREP_UH_INSTITUSJON_ID(uh_institusjon_id) AS
    LPAD(COALESCE(CAST(uh_institusjon_id AS VARCHAR), '0'), {_WIDTH_UH_INSTITUSJON_ID}, '0');


{_MACRO} PREP_UTD_UTDANNINGSTYPE(utd_utdanningstype) AS
    LPAD(COALESCE(CAST(utd_utdanningstype AS VARCHAR), '00'), {_WIDTH_UTD_UTDANNINGSTYPE}, '0');


{_MACRO} UTD_KURS_ID(snr, nus2000, uh_institusjon_id, utd_utdanningstype) AS
    CONCAT(
        snr,
        PREP_NUS2000(nus2000),
        PREP_UH_INSTITUSJON_ID(uh_institusjon_id),
        PREP_UTD_UTDANNINGSTYPE(utd_utdanningstype)
    );

{_MACRO} UTD_HENDELSE_ID_2STR(utd_hendelse_id) AS
    LPAD(CAST(utd_hendelse_id AS VARCHAR), {_WIDTH_UTD_HENDELSE_ID}, '0');
"""
