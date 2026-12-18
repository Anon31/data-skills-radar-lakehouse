-- =============================================================================
-- Couche Gold (Table de Faits) : Offres d'emploi France Travail enrichies
-- Grain : 1 ligne = 1 Offre unique conforme RGPD, reliée aux dimensions conformes
-- =============================================================================

SELECT
    o.offre_id,
    o.intitule,
    o.date_publication,
    o.annee_publication,
    o.trimestre_publication,
    o.code_rome,
    o.grand_domaine,
    r.libelle_grand_domaine,
    o.libelle_rome,
    o.code_naf_division,
    n.code_na28i,
    n.libelle_na28i,
    o.is_interim,
    o.code_departement,
    t.nom_departement,
    t.code_region,
    t.nom_region,
    COALESCE(t.est_metropole, FALSE) AS est_metropole,
    o.type_contrat,
    o.experience_exige,
    o.nb_hard_skills_api,
    o.nb_soft_skills_api,
    o.sdss_api_brut,
    o.date_ingestion_partition,
    o._ingested_at
FROM {{ ref('stg_ft_offres') }} AS o
LEFT JOIN {{ ref('dim_territoire') }} AS t
    ON o.code_departement = t.code_departement
LEFT JOIN {{ ref('ref_rome_grands_domaines') }} AS r
    ON o.grand_domaine = r.grand_domaine
LEFT JOIN {{ ref('dim_secteur_naf') }} AS n
    ON o.code_naf_division = n.code_naf_division