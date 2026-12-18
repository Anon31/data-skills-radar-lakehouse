-- =============================================================================
-- Couche Gold (Data Mart 1) : Synthèse Régionale pour la Carte de France SVG
-- Grain exact : 13 lignes (1 par région métropolitaine au dernier trimestre complet)
-- Consommé en Zero-ETL par NestJS (GET /api/analytics/france-map)
-- =============================================================================

WITH regions_metro AS (
    SELECT DISTINCT
        code_region,
        nom_region
    FROM {{ ref('dim_territoire') }}
    WHERE est_metropole = TRUE
),

-- Sélection automatique du dernier trimestre contenant bien les 13 régions métropolitaines
latest_complete_quarter AS (
    SELECT
        annee,
        trimestre,
        annee_trimestre
    FROM {{ ref('fact_urssaf_regional') }}
    WHERE est_metropole = TRUE
      AND effectifs_salaries_cvs IS NOT NULL
    GROUP BY annee, trimestre, annee_trimestre
    HAVING COUNT(DISTINCT code_region) = 13
    ORDER BY annee DESC, trimestre DESC
    LIMIT 1
),

-- CTE 1 : Agrégat URSSAF au grain Région (sommes pondérées -> anti-Paradoxe de Simpson)
urssaf_reg AS (
    SELECT
        u.code_region,
        u.annee,
        u.trimestre,
        u.annee_trimestre,
        ROUND(SUM(u.effectifs_salaries_cvs), 0)::BIGINT AS effectifs_salaries_cvs,
        ROUND(SUM(u.masse_salariale_cvs), 2) AS masse_salariale_cvs,
        ROUND(SUM(u.effectifs_salaries_cvs_n1), 0)::BIGINT AS effectifs_salaries_cvs_n1,
        CASE
            WHEN SUM(u.effectifs_salaries_cvs) > 0
                THEN ROUND(SUM(u.masse_salariale_cvs) / SUM(u.effectifs_salaries_cvs), 2)
            ELSE NULL
        END AS smpt_trimestriel_cvs,
        CASE
            WHEN SUM(u.effectifs_salaries_cvs_n1) > 0
                THEN ROUND(
                    ((SUM(u.effectifs_salaries_cvs) - SUM(u.effectifs_salaries_cvs_n1))
                        / SUM(u.effectifs_salaries_cvs_n1)) * 100.0,
                    2
                )
            ELSE NULL
        END AS delta_effectifs_yoy_pct
    FROM {{ ref('fact_urssaf_regional') }} AS u
    INNER JOIN latest_complete_quarter AS q
        ON u.annee = q.annee AND u.trimestre = q.trimestre
    WHERE u.est_metropole = TRUE
    GROUP BY u.code_region, u.annee, u.trimestre, u.annee_trimestre
),

-- CTE 2 : Agrégat France Travail au grain Région
ft_reg AS (
    SELECT
        code_region,
        COUNT(*)::BIGINT AS nb_offres_ft,
        COUNT(*) FILTER (WHERE NOT is_interim)::BIGINT AS nb_offres_hors_interim,
        ROUND(AVG(sdss_api_brut), 4) AS sdss_api_moyen
    FROM {{ ref('fact_offres_emploi') }}
    WHERE est_metropole = TRUE
    GROUP BY code_region
),

-- CTE 3 : Agrégat INSEE SIRENE au grain Région
sirene_reg AS (
    SELECT
        t.code_region,
        SUM(s.nb_etablissements_actifs)::BIGINT AS nb_etablissements_actifs,
        SUM(s.nb_etablissements_employeurs)::BIGINT AS nb_etablissements_employeurs,
        SUM(s.nb_creations_recentes_2025_plus)::BIGINT AS nb_creations_recentes_2025_plus
    FROM {{ ref('stg_sirene_etablissements') }} AS s
    INNER JOIN {{ ref('dim_territoire') }} AS t
        ON s.code_departement = t.code_departement
    WHERE t.est_metropole = TRUE
    GROUP BY t.code_region
)

SELECT
    r.code_region,
    r.nom_region,
    u.annee AS dernier_urssaf_annee,
    u.trimestre AS dernier_urssaf_trimestre,
    u.annee_trimestre AS dernier_trimestre_urssaf,
    u.effectifs_salaries_cvs,
    u.masse_salariale_cvs,
    u.smpt_trimestriel_cvs,
    u.delta_effectifs_yoy_pct,
    COALESCE(f.nb_offres_ft, 0)::BIGINT AS nb_offres_ft,
    COALESCE(f.nb_offres_hors_interim, 0)::BIGINT AS nb_offres_hors_interim,
    COALESCE(f.sdss_api_moyen, 0.0) AS sdss_api_moyen,
    COALESCE(s.nb_etablissements_actifs, 0)::BIGINT AS nb_etablissements_actifs,
    COALESCE(s.nb_etablissements_employeurs, 0)::BIGINT AS nb_etablissements_employeurs,
    COALESCE(s.nb_creations_recentes_2025_plus, 0)::BIGINT AS nb_creations_recentes_2025_plus
FROM regions_metro AS r
LEFT JOIN urssaf_reg AS u ON r.code_region = u.code_region
LEFT JOIN ft_reg AS f ON r.code_region = f.code_region
LEFT JOIN sirene_reg AS s ON r.code_region = s.code_region
ORDER BY r.code_region