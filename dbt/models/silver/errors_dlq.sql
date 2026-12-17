-- =============================================================================
-- Couche Silver : Dead-Letter Queue (Quarantaine des offres brutes malformées)
-- Note RGPD : aucun champ `contact` n'est conservé, même en quarantaine.
-- =============================================================================

SELECT
    CAST(id AS VARCHAR) AS raw_offre_id,
    CAST(romeCode AS VARCHAR) AS raw_code_rome,
    CAST(dateCreation AS VARCHAR) AS raw_date_creation,
    CASE
        WHEN id IS NULL OR TRIM(CAST(id AS VARCHAR)) = '' THEN 'MISSING_OFFER_ID'
        WHEN romeCode IS NULL OR TRIM(CAST(romeCode AS VARCHAR)) = '' THEN 'MISSING_ROME_CODE'
        WHEN TRY_CAST(dateCreation AS DATE) IS NULL THEN 'INVALID_DATE_CREATION'
        ELSE 'UNKNOWN_ERROR'
    END AS dlq_reason,
    CAST(date AS DATE) AS date_ingestion_partition,
    CAST(_ingested_at AS VARCHAR) AS _ingested_at
FROM {{ source('bronze', 'france_travail_offres') }}
WHERE id IS NULL
   OR TRIM(CAST(id AS VARCHAR)) = ''
   OR romeCode IS NULL
   OR TRIM(CAST(romeCode AS VARCHAR)) = ''
   OR TRY_CAST(dateCreation AS DATE) IS NULL
