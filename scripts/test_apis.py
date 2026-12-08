"""
================================================================================
🧪 ÉTAPE 1 — Qualification du « Quintuor Stratégique » (France Travail, INSEE, URSSAF)
================================================================================
Projet : Data Skills Radar (Master ESN81 - Bloc BC05)
Dépôt  : data-skills-radar-lakehouse

Objectif de ce script :
1. 🔵 Tester en direct le flux OAuth2 (`client_credentials`) de l'API France Travail v2
   pour mon application accréditée `DataSkillsRadar` (avec respect du throttling).
2. 🟢 Inspecter sans saturer la RAM mon fichier Parquet Stock SIRENE de l'INSEE
   dans `data/raw/sirene/` (via `pyarrow.parquet.read_metadata`) et vérifier
   la configuration de mes clés API INSEE Sirene V4.
3. 🟠 Interroger en direct l'API Open Data de l'URSSAF sur mes deux jeux de données
   cibles : Régional (`na38`) et National hyper-granulaire (`na88`), avec `exclude=geom`.

Exécution dans PyCharm :
- Clic droit sur ce fichier -> "Run 'test_apis'" (ou clic sur la flèche verte ▶️)
- Ou dans le terminal PyCharm : python scripts/test_apis.py
================================================================================
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import requests
from dotenv import load_dotenv

# 1. Je charge mes variables d'environnement depuis le fichier .env
load_dotenv()

# 2. Je définis mes chemins vers la couche Bronze et le dossier Stock SIRENE
PROJECT_ROOT = Path(__file__).resolve().parents[1]
BRONZE_DIR = PROJECT_ROOT / "data" / "bronze"
SIRENE_RAW_DIR = PROJECT_ROOT / "data" / "raw" / "sirene"
BRONZE_DIR.mkdir(parents=True, exist_ok=True)


# ==============================================================================
# 🔵 PILIER 1 : ÉCOSYSTÈME FRANCE TRAVAIL V2 (OAuth2 client_credentials)
# ==============================================================================
def test_francetravail_api() -> dict[str, Any]:
    """
    Teste l'authentification OAuth2 et la récupération des offres d'emploi
    depuis l'API France Travail v2 pour mon application `DataSkillsRadar`.
    """
    print("\n" + "=" * 80)
    print("🔵 1. TEST DE L'ÉCOSYSTÈME FRANCE TRAVAIL V2 — Application DataSkillsRadar")
    print("=" * 80)

    client_id = os.getenv("FRANCETRAVAIL_CLIENT_ID", "").strip()
    client_secret = os.getenv("FRANCETRAVAIL_CLIENT_SECRET", "").strip()
    auth_url = os.getenv(
        "FRANCETRAVAIL_AUTH_URL",
        "https://entreprise.francetravail.fr/connexion/oauth2/access_token?realm=%2Fpartenaire",
    )
    api_url = os.getenv(
        "FRANCETRAVAIL_API_URL",
        "https://api.francetravail.io/partenaire/offresdemploi/v2/offres/search",
    )
    scope = os.getenv("FRANCETRAVAIL_SCOPE", "o2dsoffre api_offresdemploiv2")
    rate_limit_rps = float(os.getenv("FRANCETRAVAIL_RATE_LIMIT_RPS", "1.5"))

    if not client_id or not client_secret:
        print("⚠️  Clés FRANCETRAVAIL_CLIENT_ID / FRANCETRAVAIL_CLIENT_SECRET absentes de .env.")
        return {}

    try:
        print(f"➡️  Étape A : Demande de jeton OAuth2 (scope='{scope}')...")
        token_response = requests.post(
            auth_url,
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
                "scope": scope,
            },
            timeout=15,
        )
        token_response.raise_for_status()
        token_json = token_response.json()
        access_token = token_json["access_token"]
        expires_in = token_json.get("expires_in", 1499)
        print(f"✅ Jeton Bearer OAuth2 obtenu avec succès (valide {expires_in} secondes / ~25 min) !")

        # Respect du Throttling (limiteur de débit)
        sleep_delay = 1.0 / max(0.5, rate_limit_rps)
        time.sleep(sleep_delay)

        print(f"➡️  Étape B : Appel GET /offres/search (throttling appliqué : {sleep_delay:.2f}s)...")
        offers_response = requests.get(
            api_url,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Accept": "application/json",
            },
            params={"range": "0-4"},
            timeout=15,
        )
        offers_response.raise_for_status()

        content_range = offers_response.headers.get("Content-Range", "offres 0-4/?")
        offers_json = offers_response.json()
        offers = offers_json.get("resultats", [])
        print(f"✅ Réponse HTTP {offers_response.status_code} — Volume national temps réel : {content_range}")

        for offer in offers[:3]:
            intitule = offer.get("intitule", "Sans intitulé")
            lieu = offer.get("lieuTravail", {}).get("libelle", "Lieu inconnu")
            naf = offer.get("secteurActiviteLibelle") or offer.get("secteurActivite", "N/A")
            rome = offer.get("romeCode", "N/A")
            nb_hard = len(offer.get("competences", []))
            nb_soft = len(offer.get("qualitesProfessionnelles", []))
            print(f"   • Offre [{offer.get('id')}] : {intitule} ({lieu})")
            print(f"     Code ROME : {rome} | NAF : {naf} | Hard Skills : {nb_hard} | Soft Skills : {nb_soft}")

        bronze_payload = {
            "source": "FRANCE_TRAVAIL_API_V2_LIVE",
            "application": "DataSkillsRadar",
            "extracted_at": datetime.now(timezone.utc).isoformat(),
            "content_range": content_range,
            "offers_count": len(offers),
            "resultats": offers,
        }
        output_file = BRONZE_DIR / "francetravail_sample.json"
        output_file.write_text(json.dumps(bronze_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"💾 Échantillon Bronze sauvegardé : {output_file}")
        return bronze_payload

    except requests.RequestException as exc:
        print(f"❌ Erreur lors de l'appel à l'API France Travail : {exc}")
        if getattr(exc, "response", None) is not None:
            print(f"   Détail serveur : {exc.response.text}")
        return {}


# ==============================================================================
# 🟢 PILIER 2 : ÉCOSYSTÈME INSEE — BASE SIRENE V4 (Stock Parquet + Flux API)
# ==============================================================================
def test_insee_sirene() -> None:
    """
    1. Inspecte les métadonnées colonnaires du fichier Parquet Stock SIRENE
       présent dans `data/raw/sirene/` sans charger les ~2 Go en mémoire vive.
    2. Vérifie la présence des clés OAuth2 INSEE pour le flux incrémental.
    """
    print("\n" + "=" * 80)
    print("🟢 2. TEST DE L'ÉCOSYSTÈME INSEE — BASE SIRENE V4 (Stock Parquet + Flux API)")
    print("=" * 80)

    # A. Inspection du Stock Parquet local (data/raw/sirene/)
    if SIRENE_RAW_DIR.exists():
        parquet_files = list(SIRENE_RAW_DIR.glob("*.parquet"))
        if parquet_files:
            for pq_file in parquet_files:
                size_mb = pq_file.stat().st_size / (1024 * 1024)
                metadata = pq.read_metadata(pq_file)
                schema = pq.read_schema(pq_file)
                print(f"✅ Fichier Stock SIRENE détecté : {pq_file.name} ({size_mb:.1f} Mo)")
                print(f"   • Nombre total d'établissements (lignes) : {metadata.num_rows:,}".replace(",", " "))
                print(f"   • Nombre de Row Groups Parquet          : {metadata.num_row_groups}")
                print(f"   • Nombre de colonnes                    : {metadata.num_columns}")
                print(f"   • Aperçu des colonnes SIRENE            : {schema.names[:10]}")
        else:
            print(f"ℹ️  Aucun fichier .parquet trouvé dans {SIRENE_RAW_DIR}")
    else:
        print(f"ℹ️  Le dossier {SIRENE_RAW_DIR} n'existe pas encore.")

    # B. Vérification des identifiants API INSEE (Flux incrémental — Quota 30 req/min)
    insee_client_id = os.getenv("INSEE_CLIENT_ID", "").strip()
    insee_client_secret = os.getenv("INSEE_CLIENT_SECRET", "").strip()
    insee_rpm = os.getenv("INSEE_RATE_LIMIT_RPM", "30")

    if insee_client_id and insee_client_secret:
        print(
            f"✅ Clés API INSEE configurées dans .env (Client ID: {insee_client_id[:8]}... | "
            f"Quota respecté : {insee_rpm} req/min soit 1 req / 2s)."
        )
    else:
        print("⚠️  Clés INSEE_CLIENT_ID / INSEE_CLIENT_SECRET non renseignées dans .env.")


# ==============================================================================
# 🟠 PILIER 3 : ÉCOSYSTÈME URSSAF OPEN DATA (Régional NA38 & National NA88)
# ==============================================================================
def test_urssaf_api() -> dict[str, Any]:
    """
    Interroge l'API publique Opendatasoft v2.1 de l'URSSAF (open.urssaf.fr)
    sur nos deux jeux de données complémentaires :
    1. Niveau Régional trimestriel (`na38`)
    2. Niveau France entière hyper-granulaire (`na88`)
    en excluant systématiquement la colonne géométrique `geom`.
    """
    print("\n" + "=" * 80)
    print("🟠 3. TEST DE L'ÉCOSYSTÈME URSSAF OPEN DATA (Régional NA38 & National NA88)")
    print("=" * 80)

    base_url = os.getenv("URSSAF_API_BASE_URL", "https://open.urssaf.fr/api/explore/v2.1")
    datasets = {
        "REGIONAL_NA38": os.getenv(
            "URSSAF_DATASET_REGIONAL_NA38",
            "effectifs-salaries-et-masse-salariale-du-secteur-prive-par-region-x-na38",
        ),
        "NATIONAL_NA88": os.getenv(
            "URSSAF_DATASET_NATIONAL_NA88",
            "effectifs-salaries-et-masse-salariale-du-secteur-prive-france-entiere-x-na88",
        ),
    }

    bronze_summary: dict[str, Any] = {
        "source": "URSSAF_OPEN_DATA_V2.1",
        "extracted_at": datetime.now(timezone.utc).isoformat(),
        "datasets": {},
    }

    for label, dataset_id in datasets.items():
        records_url = f"{base_url}/catalog/datasets/{dataset_id}/records"
        print(f"\n➡️  [{label}] Appel GET (exclude=geom) : {dataset_id}")
        try:
            response = requests.get(records_url, params={"exclude": "geom", "limit": 3}, timeout=15)
            response.raise_for_status()
            payload = response.json()
            total_count = payload.get("total_count", 0)
            records = payload.get("results", [])
            print(f"✅ HTTP {response.status_code} OK — {total_count:,} lignes disponibles !".replace(",", " "))
            if records:
                print(f"   Colonnes : {list(records[0].keys())[:8]}")
            bronze_summary["datasets"][label] = {
                "dataset_id": dataset_id,
                "total_count": total_count,
                "sample": records,
            }
        except requests.RequestException as exc:
            print(f"⚠️  Erreur sur {dataset_id} : {exc}")

    output_file = BRONZE_DIR / "urssaf_sample.json"
    output_file.write_text(json.dumps(bronze_summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\n💾 Échantillon Bronze URSSAF sauvegardé : {output_file}")
    return bronze_summary


if __name__ == "__main__":
    print("🚀 Qualification du « Quintuor Stratégique » — Data Skills Radar Lakehouse...")
    test_francetravail_api()
    test_insee_sirene()
    test_urssaf_api()
    print("\n🎉 Qualification terminée ! Tous les échantillons sont disponibles dans `data/bronze/`.")
