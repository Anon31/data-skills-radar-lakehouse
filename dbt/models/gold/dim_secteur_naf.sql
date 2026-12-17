-- =============================================================================
-- Couche Gold (Dimension) : Nomenclature Sectorielle NAF Rev. 2 <-> URSSAF NA28i
-- Grain : 1 ligne = 1 Division NAF (2 chiffres, ex: '62' -> 'JA-JB-JC')
-- =============================================================================

WITH urssaf_labels AS (
    SELECT
        code_na28i,
        ANY_VALUE(libelle_na28i) AS libelle_na28i,
        ANY_VALUE(code_grand_secteur) AS code_grand_secteur,
        ANY_VALUE(libelle_grand_secteur) AS libelle_grand_secteur
    FROM {{ ref('stg_urssaf_regional') }}
    GROUP BY code_na28i
)

SELECT
    n.code_naf_division,
    n.libelle_division_naf,
    n.code_section_naf,
    n.code_na28i,
    u.libelle_na28i,
    u.code_grand_secteur,
    u.libelle_grand_secteur
FROM {{ ref('ref_naf_na28i') }} AS n
LEFT JOIN urssaf_labels AS u
    ON n.code_na28i = u.code_na28i