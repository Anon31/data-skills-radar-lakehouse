"""Inspecte les vrais JSON retournés par nos APIs et affiche leur schéma SQL DuckDB.

À quoi sert ce script ?
Avant d'écrire nos modèles SQL `silver/` (Chapitre 6), il permet de :
  1. Sauvegarder des échantillons JSON formatés (indent=2) dans `data/samples/`
     pour les ouvrir et les explorer visuellement dans PyCharm (dossier ignoré par Git).
  2. Demander à DuckDB (`DESCRIBE`) d'inférer automatiquement le type exact de chaque
     colonne (VARCHAR, BIGINT, STRUCT imbriqué, LIST...) pour nos futures requêtes dbt.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import duckdb
import requests

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import PROJECT_ROOT, get_settings

logger = get_logger("inspect_schemas")

HTTP_TIMEOUT_SECONDS = 15

# Dossier local ignoré par Git (.gitignore bloque tout le dossier data/)
SAMPLES_DIR = PROJECT_ROOT / "data" / "samples"


def save_pretty_json(filename: str, data: Any) -> Path:
    """Enregistre un objet Python en JSON lisible (indenté, accents conservés)."""
    SAMPLES_DIR.mkdir(parents=True, exist_ok=True)
    output_path = SAMPLES_DIR / filename
    output_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    logger.info("💾 Échantillon sauvegardé -> %s", output_path.relative_to(PROJECT_ROOT))
    return output_path


def print_duckdb_schema(file_path: Path, is_parquet: bool = False) -> None:
    """Affiche le schéma SQL (colonnes + types) détecté automatiquement par DuckDB."""
    # DuckDB préfère les slashs '/' même sous Windows
    safe_path = str(file_path).replace("\\", "/").replace("'", "''")
    reader = "read_parquet" if is_parquet else "read_json_auto"

    con = duckdb.connect(":memory:")
    rows = con.execute(f"DESCRIBE SELECT * FROM {reader}('{safe_path}')").fetchall()
    con.close()

    logger.info("📋 Schéma DuckDB pour '%s' (%d colonnes) :", file_path.name, len(rows))
    for col_name, col_type, *_ in rows:
        # On tronque légèrement l'affichage des très gros STRUCT pour garder la console lisible
        display_type = col_type if len(col_type) <= 90 else f"{col_type[:87]}..."
        logger.info("   - %-35s : %s", col_name, display_type)


def dump_france_travail_sample() -> Path:
    """Récupère 5 offres France Travail et sauvegarde la liste `resultats` en JSON."""
    settings = get_settings()
    logger.info("🔵 Récupération de 5 offres France Travail...")

    # 1. Authentification OAuth2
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
    token_resp.raise_for_status()
    access_token = token_resp.json()["access_token"]

    # 2. Extraction de 5 offres (range=0-4)
    offers_resp = requests.get(
        settings.ft_api_url,
        headers={"Authorization": f"Bearer {access_token}"},
        params={"motsCles": "data", "range": "0-4"},
        timeout=HTTP_TIMEOUT_SECONDS,
    )
    offers_resp.raise_for_status()

    # On sauvegarde directement le tableau `resultats` pour que DuckDB voie 1 offre = 1 ligne
    offers = offers_resp.json().get("resultats", [])
    return save_pretty_json("france_travail_sample.json", offers)


def dump_urssaf_samples() -> list[Path]:
    """Récupère 5 lignes de chaque dataset URSSAF (NA38 régional & NA88 national)."""
    settings = get_settings()
    datasets = {
        "urssaf_na38_sample.json": settings.urssaf_dataset_regional_na38,
        "urssaf_na88_sample.json": settings.urssaf_dataset_national_na88,
    }

    paths: list[Path] = []
    for filename, dataset_id in datasets.items():
        logger.info("🟠 Récupération de 5 lignes URSSAF (%s)...", dataset_id)
        url = f"{settings.urssaf_api_base_url}/catalog/datasets/{dataset_id}/records"
        resp = requests.get(url, params={"limit": 5}, timeout=HTTP_TIMEOUT_SECONDS)
        resp.raise_for_status()

        # On sauvegarde le tableau `results` pour que DuckDB voie 1 enregistrement = 1 ligne
        records = resp.json().get("results", [])
        paths.append(save_pretty_json(filename, records))

    return paths


def main() -> None:
    """Lance l'extraction des échantillons et affiche leurs schémas DuckDB."""
    # 1. France Travail
    ft_path = dump_france_travail_sample()
    print_duckdb_schema(ft_path)

    # 2. URSSAF (NA38 & NA88)
    for urssaf_path in dump_urssaf_samples():
        print_duckdb_schema(urssaf_path)

    # 3. Stock Parquet SIRENE (lecture du schéma uniquement, zéro RAM consommée)
    sirene_files = sorted((PROJECT_ROOT / "data" / "raw" / "sirene").glob("*.parquet"))
    if sirene_files:
        print_duckdb_schema(sirene_files[0], is_parquet=True)

    logger.info(
        "✅ Terminé ! Ouvre les fichiers dans 'data/samples/' dans PyCharm pour explorer les JSON."
    )


if __name__ == "__main__":
    main()