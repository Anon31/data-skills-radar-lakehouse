-- =============================================================================
-- Couche Silver : Offres d'emploi France Travail (Nettoyage, RGPD & Dédoublonnage)
-- Conformité RGPD (Privacy by Design) :
--   - L'objet `contact` (nom/email/téléphone du recruteur) est EXCLU dès ce SELECT.
--   - Les emails & numéros de téléphone dans `description` sont pseudonymisés par Regex.
-- =============================================================================

WITH raw_offers AS (
    SELECT *
    FROM {{ source('bronze', 'france_travail_offres') }}
    -- Les offres malformées sont isolées dans `errors_dlq.sql`
    WHERE id IS NOT NULL
      AND TRIM(CAST(id AS VARCHAR)) != ''
      AND romeCode IS NOT NULL
      AND TRIM(CAST(romeCode AS VARCHAR)) != ''
),

deduplicated AS (
    SELECT *
    FROM raw_offers
    -- Dédoublonnage par identifiant officiel France Travail (conserve la capture la plus fraîche)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY TRIM(CAST(id AS VARCHAR))
        ORDER BY CAST(_ingested_at AS VARCHAR) DESC
    ) = 1
),

normalized AS (
    SELECT
        TRIM(CAST(id AS VARCHAR)) AS offre_id,
        TRIM(CAST(intitule AS VARCHAR)) AS intitule,

        -- Pseudonymisation RGPD des emails et numéros français éventuellement présents dans la description
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                COALESCE(CAST(description AS VARCHAR), ''),
                '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}',
                '[EMAIL_MASQUE]',
                'g'
            ),
            '(?:(?:\+|00)33[\s.-]?|0)[1-9](?:[\s.-]?\d{2}){4}',
            '[TEL_MASQUE]',
            'g'
        ) AS description_rgpd,

        TRY_CAST(dateCreation AS TIMESTAMPTZ) AS date_creation_utc,
        TRY_CAST(dateCreation AS DATE) AS date_publication,
        EXTRACT(YEAR FROM TRY_CAST(dateCreation AS DATE))::INTEGER AS annee_publication,
        EXTRACT(QUARTER FROM TRY_CAST(dateCreation AS DATE))::INTEGER AS trimestre_publication,

        -- Métier ROME 4.0 & Grand Domaine (1ère lettre de `romeCode` : A..N)
        UPPER(TRIM(CAST(romeCode AS VARCHAR))) AS code_rome,
        LEFT(UPPER(TRIM(CAST(romeCode AS VARCHAR))), 1) AS grand_domaine,
        TRIM(CAST(romeLibelle AS VARCHAR)) AS libelle_rome,

        -- Secteur NAF & détection du biais des agences d'intérim (NAF 78.xx)
        UPPER(TRIM(CAST(codeNAF AS VARCHAR))) AS code_naf_brut,
        CASE
            WHEN codeNAF IS NOT NULL AND LENGTH(REPLACE(TRIM(CAST(codeNAF AS VARCHAR)), '.', '')) >= 2
                THEN LEFT(REPLACE(TRIM(CAST(codeNAF AS VARCHAR)), '.', ''), 2)
            ELSE NULL
        END AS code_naf_division,
        CASE
            WHEN codeNAF IS NOT NULL AND LEFT(REPLACE(TRIM(CAST(codeNAF AS VARCHAR)), '.', ''), 2) = '78'
                THEN TRUE
            ELSE FALSE
        END AS is_interim,
        TRIM(CAST(secteurActiviteLibelle AS VARCHAR)) AS libelle_secteur_ft,

        -- Localisation basée STRICTEMENT sur le lieu de travail réel (jamais le siège social)
        TRIM(CAST(lieuTravail.commune AS VARCHAR)) AS code_commune,
        TRIM(CAST(lieuTravail.codePostal AS VARCHAR)) AS code_postal,
        TRIM(CAST(lieuTravail.libelle AS VARCHAR)) AS lieu_libelle,
        CASE
            WHEN lieuTravail.commune IS NOT NULL AND LEFT(TRIM(CAST(lieuTravail.commune AS VARCHAR)), 2) IN ('97', '98')
                THEN LEFT(TRIM(CAST(lieuTravail.commune AS VARCHAR)), 3)
            WHEN lieuTravail.commune IS NOT NULL AND LENGTH(TRIM(CAST(lieuTravail.commune AS VARCHAR))) >= 2
                THEN UPPER(LEFT(TRIM(CAST(lieuTravail.commune AS VARCHAR)), 2))
            WHEN lieuTravail.codePostal IS NOT NULL AND LEFT(TRIM(CAST(lieuTravail.codePostal AS VARCHAR)), 2) IN ('97', '98')
                THEN LEFT(TRIM(CAST(lieuTravail.codePostal AS VARCHAR)), 3)
            WHEN lieuTravail.codePostal IS NOT NULL AND LEFT(TRIM(CAST(lieuTravail.codePostal AS VARCHAR)), 2) = '20'
                THEN CASE WHEN TRIM(CAST(lieuTravail.codePostal AS VARCHAR)) < '20200' THEN '2A' ELSE '2B' END
            WHEN lieuTravail.codePostal IS NOT NULL AND LENGTH(TRIM(CAST(lieuTravail.codePostal AS VARCHAR))) >= 2
                THEN LEFT(TRIM(CAST(lieuTravail.codePostal AS VARCHAR)), 2)
            ELSE NULL
        END AS code_departement,

        -- Contrat, expérience & taille établissement
        TRIM(CAST(typeContrat AS VARCHAR)) AS type_contrat,
        TRIM(CAST(experienceExige AS VARCHAR)) AS experience_exige,
        TRIM(CAST(trancheEffectifEtab AS VARCHAR)) AS tranche_effectif_etab,

        -- Comptage des compétences structurées natives (souvent 0 -> complété par NLP au Chapitre 8)
        COALESCE(LEN(competences), 0)::INTEGER AS nb_hard_skills_api,
        COALESCE(LEN(qualitesProfessionnelles), 0)::INTEGER AS nb_soft_skills_api,

        -- Empreinte SHA-256 pour repérer d'éventuelles offres identiques republiées sous un nouvel ID
        SHA256(
            LOWER(TRIM(COALESCE(CAST(intitule AS VARCHAR), '')))
            || '|' || UPPER(TRIM(CAST(romeCode AS VARCHAR)))
            || '|' || COALESCE(TRIM(CAST(lieuTravail.commune AS VARCHAR)), '')
        ) AS offer_content_hash,

        CAST(date AS DATE) AS date_ingestion_partition,
        CAST(_ingested_at AS VARCHAR) AS _ingested_at
    FROM deduplicated
)

SELECT
    *,
    -- Ratio SDSS issu des champs structurés API (sera enrichi par l'extraction NLP au Chapitre 8)
    ROUND(nb_soft_skills_api::DOUBLE / GREATEST(1, nb_hard_skills_api)::DOUBLE, 4) AS sdss_api_brut
FROM normalized
