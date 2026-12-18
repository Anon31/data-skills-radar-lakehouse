-- =============================================================================
-- Couche Gold (Dimension) : Référentiel Géographique Officiel COG INSEE
-- Grain : 1 ligne = 1 Département (101 départements -> 13 régions métropole + 5 DOM)
-- =============================================================================

SELECT
    code_departement,
    nom_departement,
    code_region,
    nom_region,
    est_metropole
FROM {{ ref('ref_departements_regions') }}