-- =============================================================================
-- Couche Gold (Table de Faits) : Emploi & Masse Salariale URSSAF Régional
-- Grain : 1 ligne = 1 Région x 1 Secteur NA28i x 1 Trimestre
-- =============================================================================

WITH regions_ref AS (
    SELECT DISTINCT
        code_region,
        nom_region,
        est_metropole
    FROM {{ ref('dim_territoire') }}
),

base AS (
    SELECT
        u.urssaf_reg_id,
        u.code_region,
        COALESCE(r.nom_region, u.nom_region_urssaf) AS nom_region,
        COALESCE(r.est_metropole, FALSE) AS est_metropole,
        u.code_grand_secteur,
        u.libelle_grand_secteur,
        u.code_na28i,
        u.libelle_na28i,
        u.annee,
        u.trimestre,
        u.annee_trimestre,
        u.dernier_jour_du_trimestre,
        u.effectifs_salaries_brut,
        u.effectifs_salaries_cvs,
        u.masse_salariale_brut,
        u.masse_salariale_cvs,
        -- Salaire Moyen Par Tête trimestriel (CVS)
        CASE
            WHEN u.effectifs_salaries_cvs > 0
                THEN ROUND(u.masse_salariale_cvs / u.effectifs_salaries_cvs, 2)
            ELSE NULL
        END AS smpt_trimestriel_cvs
    FROM {{ ref('stg_urssaf_regional') }} AS u
    LEFT JOIN regions_ref AS r
        ON u.code_region = r.code_region
)

SELECT
    curr.urssaf_reg_id,
    curr.code_region,
    curr.nom_region,
    curr.est_metropole,
    curr.code_grand_secteur,
    curr.libelle_grand_secteur,
    curr.code_na28i,
    curr.libelle_na28i,
    curr.annee,
    curr.trimestre,
    curr.annee_trimestre,
    curr.dernier_jour_du_trimestre,
    curr.effectifs_salaries_brut,
    curr.effectifs_salaries_cvs,
    curr.masse_salariale_brut,
    curr.masse_salariale_cvs,
    curr.smpt_trimestriel_cvs,
    prev.effectifs_salaries_cvs AS effectifs_salaries_cvs_n1,
    prev.smpt_trimestriel_cvs AS smpt_trimestriel_cvs_n1,
    -- Glissement annuel YoY sur 4 trimestres (neutralise la saisonnalité T4 / 13e mois)
    CASE
        WHEN prev.effectifs_salaries_cvs > 0
            THEN ROUND(
                ((curr.effectifs_salaries_cvs - prev.effectifs_salaries_cvs) / prev.effectifs_salaries_cvs) * 100.0,
                2
            )
        ELSE NULL
    END AS delta_effectifs_yoy_pct,
    CASE
        WHEN prev.smpt_trimestriel_cvs > 0
            THEN ROUND(
                ((curr.smpt_trimestriel_cvs - prev.smpt_trimestriel_cvs) / prev.smpt_trimestriel_cvs) * 100.0,
                2
            )
        ELSE NULL
    END AS delta_smpt_yoy_pct
FROM base AS curr
LEFT JOIN base AS prev
    ON curr.code_region = prev.code_region
   AND curr.code_na28i = prev.code_na28i
   AND curr.annee = prev.annee + 1
   AND curr.trimestre = prev.trimestre