-- =============================================================================
-- Couche Silver : URSSAF Régional (NA38 / NA28i)
-- Corrections appliquées (cf. Chapitre 6) :
--   1. Sélection de la dernière partition Bronze (évite de sommer 2 snapshots).
--   2. Typage strict (`annee`, `trimestre`, `code_region` sur 2 caractères).
--   3. Découpage `code_na28i` / `libelle_na28i` et `code_grand_secteur`.
--   4. Agrégation des `ancienne_region` -> 1 seule ligne par Région x NA28i x Trimestre.
-- =============================================================================

WITH raw_urssaf AS (
    SELECT *
    FROM {{ source('bronze', 'urssaf_regional_na38') }}
),

latest_snapshot AS (
    SELECT *
    FROM raw_urssaf
    WHERE date = (SELECT MAX(date) FROM raw_urssaf)
),

cleaned AS (
    SELECT
        LPAD(TRIM(CAST(code_region AS VARCHAR)), 2, '0') AS code_region,
        TRIM(CAST(region AS VARCHAR)) AS nom_region_urssaf,
        SPLIT_PART(TRIM(CAST(grand_secteur_d_activite AS VARCHAR)), ' ', 1) AS code_grand_secteur,
        TRIM(CAST(grand_secteur_d_activite AS VARCHAR)) AS libelle_grand_secteur,
        SPLIT_PART(TRIM(CAST(secteur_na28i AS VARCHAR)), ' ', 1) AS code_na28i,
        TRIM(CAST(secteur_na28i AS VARCHAR)) AS libelle_na28i,
        CAST(LEFT(CAST(annee AS VARCHAR), 4) AS INTEGER) AS annee,
        CAST(trimestre AS INTEGER) AS trimestre,
        TRY_CAST(dernier_jour_du_trimestre AS DATE) AS dernier_jour_du_trimestre,
        CAST(effectifs_salaries_brut AS DOUBLE) AS effectifs_salaries_brut,
        CAST(effectifs_salaries_cvs AS DOUBLE) AS effectifs_salaries_cvs,
        CAST(masse_salariale_brut AS DOUBLE) AS masse_salariale_brut,
        CAST(masse_salariale_cvs AS DOUBLE) AS masse_salariale_cvs,
        CAST(_ingested_at AS VARCHAR) AS _ingested_at
    FROM latest_snapshot
    WHERE code_region IS NOT NULL
      AND secteur_na28i IS NOT NULL
      AND annee IS NOT NULL
      AND trimestre IS NOT NULL
)

SELECT
    -- Clé technique composite unique (vérifiée par `dbt test`)
    code_region || '_' || code_na28i || '_' || CAST(annee AS VARCHAR) || 'Q' || CAST(trimestre AS VARCHAR) AS urssaf_reg_id,
    code_region,
    ANY_VALUE(nom_region_urssaf) AS nom_region_urssaf,
    ANY_VALUE(code_grand_secteur) AS code_grand_secteur,
    ANY_VALUE(libelle_grand_secteur) AS libelle_grand_secteur,
    code_na28i,
    ANY_VALUE(libelle_na28i) AS libelle_na28i,
    annee,
    trimestre,
    CAST(annee AS VARCHAR) || '-Q' || CAST(trimestre AS VARCHAR) AS annee_trimestre,
    MAX(dernier_jour_du_trimestre) AS dernier_jour_du_trimestre,
    -- Somme des anciennes régions fusionnées -> métrique réelle de la région actuelle
    ROUND(SUM(effectifs_salaries_brut), 2) AS effectifs_salaries_brut,
    ROUND(SUM(effectifs_salaries_cvs), 2) AS effectifs_salaries_cvs,
    ROUND(SUM(masse_salariale_brut), 2) AS masse_salariale_brut,
    ROUND(SUM(masse_salariale_cvs), 2) AS masse_salariale_cvs,
    COUNT(*) AS nb_anciennes_regions_agregees,
    MAX(_ingested_at) AS _ingested_at
FROM cleaned
GROUP BY
    code_region,
    code_na28i,
    annee,
    trimestre
