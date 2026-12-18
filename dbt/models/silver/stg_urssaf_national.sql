-- =============================================================================
-- Couche Silver : URSSAF National (France entière x 88 divisions NA88)
-- =============================================================================

WITH raw_urssaf AS (
    SELECT *
    FROM {{ source('bronze', 'urssaf_national_na88') }}
),

latest_snapshot AS (
    SELECT *
    FROM raw_urssaf
    WHERE date = (SELECT MAX(date) FROM raw_urssaf)
)

SELECT
    SPLIT_PART(TRIM(CAST(secteur_na88i AS VARCHAR)), ' ', 1)
        || '_' || LEFT(CAST(annee AS VARCHAR), 4)
        || 'Q' || CAST(CAST(trimestre AS INTEGER) AS VARCHAR) AS urssaf_nat_id,
    SPLIT_PART(TRIM(CAST(grand_secteur_d_activite AS VARCHAR)), ' ', 1) AS code_grand_secteur,
    TRIM(CAST(grand_secteur_d_activite AS VARCHAR)) AS libelle_grand_secteur,
    SPLIT_PART(TRIM(CAST(secteur_na38i AS VARCHAR)), ' ', 1) AS code_na38i,
    TRIM(CAST(secteur_na38i AS VARCHAR)) AS libelle_na38i,
    SPLIT_PART(TRIM(CAST(secteur_na88i AS VARCHAR)), ' ', 1) AS code_na88i,
    TRIM(CAST(secteur_na88i AS VARCHAR)) AS libelle_na88i,
    CAST(LEFT(CAST(annee AS VARCHAR), 4) AS INTEGER) AS annee,
    CAST(trimestre AS INTEGER) AS trimestre,
    LEFT(CAST(annee AS VARCHAR), 4) || '-Q' || CAST(CAST(trimestre AS INTEGER) AS VARCHAR) AS annee_trimestre,
    TRY_CAST(dernier_jour_du_trimestre AS DATE) AS dernier_jour_du_trimestre,
    CAST(effectifs_salaries_brut AS DOUBLE) AS effectifs_salaries_brut,
    CAST(effectifs_salaries_cvs AS DOUBLE) AS effectifs_salaries_cvs,
    CAST(masse_salariale_brut AS DOUBLE) AS masse_salariale_brut,
    CAST(masse_salariale_cvs AS DOUBLE) AS masse_salariale_cvs,
    CAST(_ingested_at AS VARCHAR) AS _ingested_at
FROM latest_snapshot
WHERE secteur_na88i IS NOT NULL
  AND annee IS NOT NULL
  AND trimestre IS NOT NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY
        SPLIT_PART(TRIM(CAST(secteur_na88i AS VARCHAR)), ' ', 1),
        CAST(LEFT(CAST(annee AS VARCHAR), 4) AS INTEGER),
        CAST(trimestre AS INTEGER)
    ORDER BY _ingested_at DESC
) = 1