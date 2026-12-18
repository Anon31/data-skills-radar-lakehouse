-- =============================================================================
-- Couche Gold (Data Mart 2) : Matrice Croisée Région x Secteur NA28i
-- Grain exact : 1 ligne = 1 Région métropolitaine x 1 Secteur NA28i (dernier trimestre)
-- Consommé par le Dashboard sectoriel & enrichi par NLP + OCDE + SciPy au Chapitre 8
-- =============================================================================

WITH latest_complete_quarter AS (
    SELECT
        annee,
        trimestre
    FROM {{ ref('fact_urssaf_regional') }}
    WHERE est_metropole = TRUE
      AND effectifs_salaries_cvs IS NOT NULL
    GROUP BY annee, trimestre
    HAVING COUNT(DISTINCT code_region) = 13
    ORDER BY annee DESC, trimestre DESC
    LIMIT 1
),

-- CTE 1 : Réalité économique URSSAF (Variable Dépendante Y)
urssaf_sector AS (
    SELECT
        u.code_region,
        u.nom_region,
        u.code_grand_secteur,
        u.libelle_grand_secteur,
        u.code_na28i,
        u.libelle_na28i,
        u.annee_trimestre,
        u.effectifs_salaries_cvs,
        u.masse_salariale_cvs,
        u.smpt_trimestriel_cvs,
        u.delta_effectifs_yoy_pct,
        u.delta_smpt_yoy_pct
    FROM {{ ref('fact_urssaf_regional') }} AS u
    INNER JOIN latest_complete_quarter AS q
        ON u.annee = q.annee AND u.trimestre = q.trimestre
    WHERE u.est_metropole = TRUE
),

-- CTE 2 : Offres France Travail (hors biais intérim NAF 78) au grain Région x NA28i
ft_sector AS (
    SELECT
        code_region,
        code_na28i,
        COUNT(*)::BIGINT AS nb_offres_ft,
        ROUND(AVG(sdss_api_brut), 4) AS sdss_api_moyen
    FROM {{ ref('fact_offres_emploi') }}
    WHERE est_metropole = TRUE
      AND NOT is_interim
      AND code_na28i IS NOT NULL
    GROUP BY code_region, code_na28i
),

-- CTE 3 : Tissu d'entreprises INSEE SIRENE au grain Région x NA28i
sirene_sector AS (
    SELECT
        t.code_region,
        n.code_na28i,
        SUM(s.nb_etablissements_actifs)::BIGINT AS nb_etablissements_actifs,
        SUM(s.nb_etablissements_employeurs)::BIGINT AS nb_etablissements_employeurs,
        SUM(s.nb_creations_recentes_2025_plus)::BIGINT AS nb_creations_recentes_2025_plus
    FROM {{ ref('stg_sirene_etablissements') }} AS s
    INNER JOIN {{ ref('dim_territoire') }} AS t
        ON s.code_departement = t.code_departement
    INNER JOIN {{ ref('dim_secteur_naf') }} AS n
        ON s.code_naf_division = n.code_naf_division
    WHERE t.est_metropole = TRUE
    GROUP BY t.code_region, n.code_na28i
)

SELECT
    u.code_region || '_' || u.code_na28i AS region_na28i_id,
    u.code_region,
    u.nom_region,
    u.code_grand_secteur,
    u.libelle_grand_secteur,
    u.code_na28i,
    u.libelle_na28i,
    u.annee_trimestre AS dernier_trimestre_urssaf,
    u.effectifs_salaries_cvs,
    u.masse_salariale_cvs,
    u.smpt_trimestriel_cvs,
    u.delta_effectifs_yoy_pct,
    u.delta_smpt_yoy_pct,
    COALESCE(f.nb_offres_ft, 0)::BIGINT AS nb_offres_ft,
    COALESCE(f.sdss_api_moyen, 0.0) AS sdss_api_moyen,
    COALESCE(s.nb_etablissements_actifs, 0)::BIGINT AS nb_etablissements_actifs,
    COALESCE(s.nb_etablissements_employeurs, 0)::BIGINT AS nb_etablissements_employeurs,
    COALESCE(s.nb_creations_recentes_2025_plus, 0)::BIGINT AS nb_creations_recentes_2025_plus
FROM urssaf_sector AS u
LEFT JOIN ft_sector AS f
    ON u.code_region = f.code_region AND u.code_na28i = f.code_na28i
LEFT JOIN sirene_sector AS s
    ON u.code_region = s.code_region AND u.code_na28i = s.code_na28i