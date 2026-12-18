-- Bloque le build si un effectif salarié URSSAF est négatif
SELECT urssaf_reg_id, effectifs_salaries_cvs
FROM {{ ref('fact_urssaf_regional') }}
WHERE effectifs_salaries_cvs < 0