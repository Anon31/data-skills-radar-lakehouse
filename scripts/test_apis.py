"""Diagnostic & inspection des 3 sources externes : France Travail, URSSAF, INSEE SIRENE.

Objectif de ce script :
Avant d'écrire nos pipelines d'ingestion et nos modèles SQL `dbt`, nous vérifions :
  1. Que nos identifiants API (OAuth2) et endpoints dans `.env` répondent bien en HTTP 200.
  2. Les noms EXACTS des colonnes/clés retournées par chaque source (contrôle de schéma).
  3. Que le Stock Parquet SIRENE (~2 Go / ~39M de lignes) se lit instantanément sans saturer la RAM
     grâce au Footer Parquet (PyArrow) et au Column Pruning / Predicate Pushdown (DuckDB).
"""

from __future__ import annotations

import duckdb
import pyarrow.parquet as pq
import requests

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import PROJECT_ROOT, settings

logger = get_logger("test_apis")

# Délai maximum d'attente pour chaque appel HTTP (évite qu'un script reste bloqué indéfiniment)
HTTP_TIMEOUT_SECONDS = 15


# ==============================================================================
# 1. FRANCE TRAVAIL — API Offres d'emploi v2 (OAuth2 client_credentials)
# ==============================================================================
def test_france_travail() -> None:
    """Valide l'authentification OAuth2 France Travail et inspecte 3 offres réelles."""
    logger.info("🔵 [1/3] Test France Travail (OAuth2 + 3 offres)...")

    # Étape A : Demande d'un jeton Bearer OAuth2 (flux Machine-to-Machine 'client_credentials')
    # `data=...` envoie automatiquement le bon header 'application/x-www-form-urlencoded'
    token_resp = requests.post(
        settings.ft_auth_url,
        data={
            "grant_type": "client_credentials",
            "client_id": settings.ft_client_id,
            "client_secret": settings.ft_client_secret,
            "scope": settings.ft_scope,
        },
        timeout=HTTP_TIMEOUT_SECONDS,
    )
    # Lève immédiatement une exception détaillée si l'API renvoie 400 / 401 / 403 / 500
    token_resp.raise_for_status()
    token_data = token_resp.json()
    access_token = token_data["access_token"]
    logger.info("   Token OAuth2 obtenu (expire dans %ss).", token_data.get("expires_in"))

    # Étape B : Requête sur l'API Offres v2 avec pagination minimale (`range=0-2` => 3 offres)
    # Cela nous permet d'inspecter la structure JSON sans consommer notre quota (10 req/s max).
    offers_resp = requests.get(
        settings.ft_api_url,
        headers={"Authorization": f"Bearer {access_token}"},
        params={"motsCles": "data", "range": "0-2"},
        timeout=HTTP_TIMEOUT_SECONDS,
    )
    offers_resp.raise_for_status()

    # L'en-tête HTTP 'Content-Range' indique le volume total d'offres correspondant à la recherche
    content_range = offers_resp.headers.get("Content-Range", "inconnu")
    offers = offers_resp.json().get("resultats", [])

    logger.info("   Offres reçues : %d (Content-Range API : %s)", len(offers), content_range)
    if offers:
        sample = offers[0]
        # Affiche toutes les clés racine pour préparer notre futur modèle SQL Silver
        logger.info("   Clés racine d'une offre : %s", sorted(sample.keys()))
        logger.info(
            "   Aperçu offre #1 : id=%s | rome=%s | titre='%s' | lieu=%s",
            sample.get("id"),
            sample.get("romeCode"),
            sample.get("intitule"),
            sample.get("lieuTravail", {}).get("libelle"),
        )
        # Vérifie la présence des compétences techniques (Hard) vs qualités pro (Soft -> SDSS)
        # et du nom d'entreprise (rappel Piège n°2 : ~40-50 % des offres sont anonymisées !)
        logger.info(
            "   Compétences (Hard)=%d | Qualités pro (Soft)=%d | Entreprise=%s",
            len(sample.get("competences", [])),
            len(sample.get("qualitesProfessionnelles", [])),
            sample.get("entreprise", {}).get("nom", "ANONYMISÉE"),
        )


# ==============================================================================
# 2. URSSAF OPEN DATA — Opendatasoft Explore API v2.1 (100 % public)
# ==============================================================================
def test_urssaf() -> None:
    """Interroge les datasets NA38 (régional) et NA88 (national) pour inspecter leur schéma."""
    logger.info("🟠 [2/3] Test URSSAF Open Data (NA38 régional + NA88 national)...")

    # Nos 2 datasets cibles documentés au Chapitre 04 Docsify (Variable Dépendante Y)
    datasets = {
        "Régional NA38": settings.urssaf_dataset_regional_na38,
        "National NA88": settings.urssaf_dataset_national_na88,
    }

    for label, dataset_id in datasets.items():
        # Endpoint standard Opendatasoft v2.1 (aucune clé API requise)
        url = f"{settings.urssaf_api_base_url}/catalog/datasets/{dataset_id}/records"

        # ⚠️ Subtilité Opendatasoft v2.1 : `exclude=...` filtre des VALEURS (ex: field:val).
        # Pour exclure une colonne (comme `geom`), la syntaxe ODSQL est `select=exclude(geom)`.
        # Pour ce diagnostic sur 2 lignes, on lit le schéma brut afin de détecter toutes les colonnes.
        resp = requests.get(
            url,
            params={"limit": 2},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        resp.raise_for_status()
        payload = resp.json()

        total = payload.get("total_count", 0)
        records = payload.get("results", [])

        logger.info("   %s : %d lignes disponibles dans l'API.", label, total)
        if records:
            cols = sorted(records[0].keys())
            logger.info("   Colonnes (%s) : %s", label, cols)

            # On masque un éventuel polygone GeoJSON uniquement à l'affichage console
            preview = {
                k: ("<GeoJSON masqué>" if k in {"geom", "geo_shape"} else v)
                for k, v in records[0].items()
            }
            logger.info("   Exemple (%s)  : %s", label, preview)


# ==============================================================================
# 3. INSEE SIRENE V4 — Stock Parquet local (anti-OOM) + API distante
# ==============================================================================
def test_insee_sirene() -> None:
    """Inspecte le Stock Parquet local sans saturer la RAM, puis teste l'API INSEE."""
    logger.info("🟢 [3/3] Test INSEE SIRENE (Stock Parquet local + API)...")

    # --- 3a. Inspection du Stock Parquet local (Parade Piège n°8 : Anti-OOM) ---
    sirene_dir = PROJECT_ROOT / "data" / "raw" / "sirene"
    parquet_files = sorted(sirene_dir.glob("*.parquet"))

    if not parquet_files:
        logger.warning("   Aucun fichier .parquet trouvé dans %s.", sirene_dir)
    else:
        stock_path = parquet_files[0]

        # `pq.read_metadata()` ne lit QUE les quelques kilo-octets du pied de page (Footer) :
        # temps d'exécution ~0,01 s et consommation RAM quasi nulle, même sur 39 millions de lignes !
        meta = pq.read_metadata(stock_path)
        size_mb = stock_path.stat().st_size / (1024 * 1024)
        logger.info(
            "   Stock local : %s (%.1f Mo | %s lignes | %d colonnes | %d row groups)",
            stock_path.name,
            size_mb,
            f"{meta.num_rows:,}".replace(",", " "),
            meta.num_columns,
            meta.num_row_groups,
        )

        # Lecture ultra-rapide via DuckDB :
        # - Column Pruning : DuckDB ne lit que 4 colonnes sur ~50.
        # - Predicate Pushdown : filtre directement sur les établissements actifs ('A').
        con = duckdb.connect(":memory:")
        sample_rows = con.execute(
            """
            SELECT
                siret,
                activitePrincipaleEtablissement AS code_naf,
                trancheEffectifsEtablissement AS tranche_effectif,
                codeCommuneEtablissement AS code_commune
            FROM read_parquet(?)
            WHERE etatAdministratifEtablissement = 'A'
              AND activitePrincipaleEtablissement IS NOT NULL
            LIMIT 3
            """,
            [str(stock_path)],
        ).fetchall()
        con.close()
        logger.info("   Échantillon DuckDB (3 établissements actifs) : %s", sample_rows)

    # --- 3b. Test de connectivité API INSEE SIRENE (endpoint léger /informations) ---
    # Enveloppé dans un try/except : même si le portail INSEE répond 401/403/503,
    # le diagnostic continue proprement (notre Stock Parquet local reste 100 % exploitable).
    try:
        token_resp = requests.post(
            settings.insee_auth_url,
            auth=(settings.insee_client_id, settings.insee_client_secret),
            data={"grant_type": "client_credentials"},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        token_resp.raise_for_status()
        access_token = token_resp.json()["access_token"]

        info_resp = requests.get(
            f"{settings.insee_sirene_api_url}/informations",
            headers={"Authorization": f"Bearer {access_token}"},
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        info_resp.raise_for_status()
        info = info_resp.json()
        logger.info(
            "   API INSEE SIRENE OK : etatService=%s | version=%s",
            info.get("etatService"),
            info.get("versionService"),
        )
    except requests.RequestException as exc:
        logger.warning(
            "   API INSEE SIRENE indisponible ou à migrer (le Stock Parquet local reste 100 %% exploitable) : %s",
            exc,
        )


if __name__ == "__main__":
    test_france_travail()
    test_urssaf()
    test_insee_sirene()
    logger.info("DIAGNOSTIC DES 3 SOURCES EXTERNES TERMINÉ !")