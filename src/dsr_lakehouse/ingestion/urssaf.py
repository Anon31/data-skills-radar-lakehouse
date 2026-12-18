"""Pipeline d'ingestion Batch (Couche Bronze) — URSSAF Open Data (NA38 & NA88).

Ce script extrait les séries historiques trimestrielles d'effectifs salariés et de masse salariale
du secteur privé (Variable Dépendante Y de notre étude) depuis l'API publique Opendatasoft v2.1
de l'URSSAF, puis les archive telles quelles (immuables) au format JSONL sur OVHcloud S3 :

  - s3://<S3_BUCKET>/bronze/urssaf/regional_na38/date=YYYY-MM-DD/urssaf_regional_na38.jsonl
  - s3://<S3_BUCKET>/bronze/urssaf/national_na88/date=YYYY-MM-DD/urssaf_national_na88.jsonl

Exécution :
    python -m dsr_lakehouse.ingestion.urssaf --min-year 2018
"""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from typing import Any

import requests

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.s3_client import S3Client
from dsr_lakehouse.core.settings import get_settings

logger = get_logger(__name__)

# Timeout généreux pour le téléchargement complet en streaming (~81 500 lignes pour NA38)
HTTP_TIMEOUT_SECONDS = 60


def fetch_urssaf_dataset(
    dataset_id: str,
    min_year: int,
    ingested_at_iso: str,
) -> list[dict[str, Any]]:
    """Télécharge un dataset URSSAF en streaming via `/exports/jsonl` et filtre à partir de `min_year`.

    Pourquoi `/exports/jsonl` plutôt que `/records` ?
    L'endpoint `/records` d'Opendatasoft v2.1 bloque la pagination au-delà de 10 000 lignes.
    L'endpoint `/exports/jsonl` est conçu pour l'extraction complète (81 536 lignes en 1 flux).

    Args:
        dataset_id: Identifiant officiel du dataset URSSAF (issu du .env).
        min_year: Année minimale conservée (ex: 2018 pour analyser la période pré/post-IA).
        ingested_at_iso: Horodatage UTC unique du lot d'ingestion (traçabilité Bronze).

    Returns:
        Liste des enregistrements bruts enrichis uniquement des métadonnées techniques `_`.
    """
    settings = get_settings()
    export_url = f"{settings.urssaf_api_base_url}/catalog/datasets/{dataset_id}/exports/jsonl"

    logger.info("Téléchargement en streaming <- %s (filtre annee >= %d)...", dataset_id, min_year)

    records: list[dict[str, Any]] = []
    total_scanned = 0

    # `stream=True` évite de charger toute la réponse HTTP brute en mémoire d'un seul coup
    with requests.get(export_url, stream=True, timeout=HTTP_TIMEOUT_SECONDS) as response:
        response.raise_for_status()

        # On lit et décode chaque ligne JSONL au fil de l'eau (UTF-8)
        for raw_line in response.iter_lines(decode_unicode=True):
            if not raw_line:
                continue

            total_scanned += 1
            row: dict[str, Any] = json.loads(raw_line)

            # Au Chapitre 4, nous avons observé que `annee` arrive en texte (ex: "2018").
            # On la convertit prudemment en entier juste pour le filtre temporel, SANS modifier
            # le champ brut dans `row` (règle Bronze : on ne transforme jamais la donnée métier !).
            raw_year = row.get("annee")
            try:
                year_int = int(str(raw_year)[:4])
            except (TypeError, ValueError):
                # Si une ligne a une année atypique, on la garde quand même en Bronze
                # (elle sera traitée ou isolée en quarantaine DLQ par la couche Silver).
                year_int = min_year

            if year_int < min_year:
                continue

            # Ajout des métadonnées techniques d'ingestion (préfixées par `_`)
            row["_source"] = "urssaf_opendata"
            row["_dataset"] = dataset_id
            row["_ingested_at"] = ingested_at_iso
            records.append(row)

    logger.info(
        "Extraction terminée pour '%s' : %d lignes conservées / %d lues.",
        dataset_id,
        len(records),
        total_scanned,
    )
    return records


def run_urssaf_ingestion(min_year: int = 2018) -> dict[str, str]:
    """Exécute l'ingestion complète des 2 datasets URSSAF (NA38 régional + NA88 national) vers S3.

    Args:
        min_year: Année de début de l'historique conservé (2018 par défaut).

    Returns:
        Dictionnaire associant chaque nom logique de dataset à son URI S3 créée.
    """
    settings = get_settings()
    s3 = S3Client()

    # Date de partitionnement Hive-style (`date=YYYY-MM-DD`) et horodatage UTC unique du run
    now_utc = datetime.now(UTC)
    partition_date = now_utc.strftime("%Y-%m-%d")
    ingested_at_iso = now_utc.isoformat()

    logger.info(
        "🟠 Démarrage ingestion Bronze URSSAF (env=%s | bucket=%s | partition=date=%s | min_year=%d)",
        settings.env,
        s3.bucket,
        partition_date,
        min_year,
    )

    datasets = {
        "regional_na38": settings.urssaf_dataset_regional_na38,
        "national_na88": settings.urssaf_dataset_national_na88,
    }

    uploaded_uris: dict[str, str] = {}
    for short_name, dataset_id in datasets.items():
        records = fetch_urssaf_dataset(
            dataset_id=dataset_id,
            min_year=min_year,
            ingested_at_iso=ingested_at_iso,
        )

        # Garde-fou : on refuse d'écrire un fichier vide en Bronze si l'API n'a rien renvoyé
        if not records:
            raise RuntimeError(
                f"Aucune donnée récupérée pour '{dataset_id}' (min_year={min_year}). "
                f"Upload S3 annulé pour éviter d'écrire un fichier vide."
            )

        # Chemin S3 normalisé : bronze/urssaf/<dataset>/date=YYYY-MM-DD/urssaf_<dataset>.jsonl
        s3_key = f"bronze/urssaf/{short_name}/date={partition_date}/urssaf_{short_name}.jsonl"
        uploaded_uris[short_name] = s3.upload_jsonl(s3_key, records)

    logger.info("✅ Ingestion Bronze URSSAF terminée avec succès (%d fichiers écrits).", len(uploaded_uris))
    return uploaded_uris


def parse_args() -> argparse.Namespace:
    """Parse les arguments CLI pour permettre de lancer le script manuellement ou via Makefile/CI."""
    parser = argparse.ArgumentParser(
        description="Ingestion Batch URSSAF Open Data (NA38 & NA88) vers OVH S3 Bronze."
    )
    parser.add_argument(
        "--min-year",
        type=int,
        default=2018,
        help="Année minimale d'historique à conserver (défaut : 2018).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_urssaf_ingestion(min_year=args.min_year)