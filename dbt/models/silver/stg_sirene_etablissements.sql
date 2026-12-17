-- =============================================================================
-- Couche Silver : Démographie des Établissements Actifs INSEE SIRENE
-- Agrège les ~16,9 M d'établissements actifs de Bronze au grain pivot :
--   1 ligne = 1 Département x 1 Division NAF (2 chiffres)
-- =============================================================================

WITH raw_sirene AS (
    SELECT *
    FROM {{ source('bronze', 'sirene_etablissements') }}
),

latest_snapshot AS (
    SELECT *
    FROM raw_sirene
    WHERE date = (SELECT MAX(date) FROM raw_sirene)
),

normalized AS (
    SELECT
        CASE
            WHEN LEFT(TRIM(CAST(codeCommuneEtablissement AS VARCHAR)), 2) IN ('97', '98')
                THEN LEFT(TRIM(CAST(codeCommuneEtablissement AS VARCHAR)), 3)
            WHEN LENGTH(TRIM(CAST(codeCommuneEtablissement AS VARCHAR))) >= 2
                THEN UPPER(LEFT(TRIM(CAST(codeCommuneEtablissement AS VARCHAR)), 2))
            ELSE NULL
        END AS code_departement,
        LEFT(REPLACE(UPPER(TRIM(CAST(activitePrincipaleEtablissement AS VARCHAR))), '.', ''), 2) AS code_naf_division,
        TRY_CAST(dateCreationEtablissement AS DATE) AS date_creation_etab,
        TRIM(CAST(caractereEmployeurEtablissement AS VARCHAR)) AS caractere_employeur,
        CAST(_ingested_at AS VARCHAR) AS _ingested_at
    FROM latest_snapshot
    WHERE codeCommuneEtablissement IS NOT NULL
      AND activitePrincipaleEtablissement IS NOT NULL
)

SELECT
    code_departement || '_' || code_naf_division AS sirene_dep_naf_id,
    code_departement,
    code_naf_division,
    COUNT(*)::BIGINT AS nb_etablissements_actifs,
    COUNT(*) FILTER (WHERE caractere_employeur = 'O')::BIGINT AS nb_etablissements_employeurs,
    COUNT(*) FILTER (WHERE date_creation_etab >= DATE '2025-01-01')::BIGINT AS nb_creations_recentes_2025_plus,
    MAX(_ingested_at) AS _ingested_at
FROM normalized
WHERE code_departement IS NOT NULL
  AND REGEXP_MATCHES(code_naf_division, '^[0-9]{2}$')
GROUP BY
    code_departement,
    code_naf_division
