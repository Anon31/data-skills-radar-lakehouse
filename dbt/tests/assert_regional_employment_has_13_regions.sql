-- Bloque le build si la Carte de France SVG ne contient pas exactement 13 régions métropolitaines
SELECT COUNT(*) AS nb_regions
FROM {{ ref('regional_employment') }}
HAVING COUNT(*) != 13