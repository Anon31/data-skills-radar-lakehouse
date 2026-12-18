-- =============================================================================
-- Couche Gold (Data Mart 3) : Synthèse Globale & Compteurs Page d'Accueil
-- Grain exact : 1 seule ligne ('GLOBAL') lue en Zero-ETL par NestJS -> Angular
-- =============================================================================

WITH ft_stats AS (
    SELECT
        COUNT(*)::BIGINT AS offres_streamees_total,
        COUNT(*) FILTER (
            WHERE date_ingestion_partition = (SELECT MAX(date_ingestion_partition) FROM {{ ref('fact_offres_emploi') }})
        )::BIGINT AS offres_streamees_dernier_jour,
        COUNT(DISTINCT grand_domaine)::INTEGER AS nb_domaines_rome_couverts,
        MAX(date_ingestion_partition) AS derniere_date_collecte_ft
    FROM {{ ref('fact_offres_emploi') }}
),

dlq_stats AS (
    SELECT COUNT(*)::BIGINT AS nb_anomalies_dlq
    FROM {{ ref('errors_dlq') }}
),

sirene_stats AS (
    SELECT
        SUM(nb_etablissements_actifs)::BIGINT AS etablissements_actifs_sirene,
        SUM(nb_etablissements_employeurs)::BIGINT AS etablissements_employeurs_sirene,
        SUM(nb_creations_recentes_2025_plus)::BIGINT AS creations_etablissements_2025_plus
    FROM {{ ref('stg_sirene_etablissements') }}
),

urssaf_stats AS (
    SELECT
        MAX(dernier_trimestre_urssaf) AS dernier_trimestre_urssaf,
        SUM(effectifs_salaries_cvs)::BIGINT AS effectifs_salaries_prives_metro,
        ROUND(SUM(masse_salariale_cvs) / NULLIF(SUM(effectifs_salaries_cvs), 0), 2) AS smpt_moyen_metro_cvs,
        ROUND(
            SUM(delta_effectifs_yoy_pct * effectifs_salaries_cvs)
                / NULLIF(SUM(effectifs_salaries_cvs), 0),
            2
        ) AS delta_effectifs_metro_yoy_pct
    FROM {{ ref('regional_employment') }}
)

SELECT
    'GLOBAL' AS kpi_id,
    ft.offres_streamees_total,
    ft.offres_streamees_dernier_jour,
    ft.nb_domaines_rome_couverts,
    ft.derniere_date_collecte_ft,
    sr.etablissements_actifs_sirene,
    sr.etablissements_employeurs_sirene,
    sr.creations_etablissements_2025_plus,
    ur.dernier_trimestre_urssaf,
    ur.effectifs_salaries_prives_metro,
    ur.smpt_moyen_metro_cvs,
    ur.delta_effectifs_metro_yoy_pct,
    dlq.nb_anomalies_dlq,
    ROUND(
        100.0 * ft.offres_streamees_total
            / GREATEST(1, ft.offres_streamees_total + dlq.nb_anomalies_dlq),
        2
    ) AS taux_qualite_donnees_pct,
    CURRENT_TIMESTAMP AS last_updated_utc
FROM ft_stats AS ft
CROSS JOIN dlq_stats AS dlq
CROSS JOIN sirene_stats AS sr
CROSS JOIN urssaf_stats AS ur