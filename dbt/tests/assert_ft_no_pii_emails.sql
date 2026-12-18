-- Preuve automatisée RGPD (BC05) : aucune adresse email ne doit subsister dans `description_rgpd`
SELECT offre_id
FROM {{ ref('stg_ft_offres') }}
WHERE REGEXP_MATCHES(description_rgpd, '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}')