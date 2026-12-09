"""Configuration centralisée du Data Lakehouse (chargement & validation du .env)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv

# Remonte jusqu'à la racine du dépôt (src/dsr_lakehouse/core/settings.py -> racine)
PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")


def _require_env(key: str) -> str:
    """Récupère une variable d'environnement obligatoire ou lève une erreur explicite."""
    value = os.getenv(key)
    if not value:
        raise OSError(
            f"Variable d'environnement manquante : '{key}'. "
            f"Vérifie ton fichier .env (modèle : .env.example)."
        )
    return value


@dataclass(frozen=True)
class Settings:
    """Paramètres immuables de l'application Lakehouse."""

    # Environnement
    env: str

    # France Travail
    ft_client_id: str
    ft_client_secret: str
    ft_auth_url: str
    ft_api_url: str
    ft_scope: str
    ft_rate_limit_rps: float

    # INSEE SIRENE (Stock Parquet local + API optionnelle v3.11)
    insee_api_key: str | None
    insee_sirene_api_url: str
    insee_rate_limit_rpm: int

    # URSSAF Open Data
    urssaf_api_base_url: str
    urssaf_dataset_regional_na38: str
    urssaf_dataset_national_na88: str

    # OVHcloud Object Storage S3
    aws_access_key_id: str
    aws_secret_access_key: str
    s3_endpoint: str
    s3_endpoint_host: str
    s3_region: str
    s3_bucket: str
    s3_bucket_staging: str
    s3_bucket_prod: str

    # Redpanda (Streaming)
    redpanda_brokers: str
    redpanda_topic_offers: str

    @property
    def is_prod(self) -> bool:
        return self.env.lower() in {"prod", "production"}

    def s3_uri(self, path: str) -> str:
        """Construit une URI S3 propre : s3://<bucket>/<path>."""
        return f"s3://{self.s3_bucket}/{path.lstrip('/')}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Instancie, valide et met en cache la configuration (appel paresseux compatible pytest/CI)."""
    env = os.getenv("DSR_ENV", "dev")
    is_prod = env.lower() in {"prod", "production"}
    s3_bucket = _require_env("S3_BUCKET")
    s3_bucket_prod = os.getenv("S3_BUCKET_PROD", "dsr-prod-s3")

    # Garde-fou anti-accident : bloque l'écriture sur le bucket prod hors environnement 'prod'
    # (protège donc à la fois DSR_ENV=dev et DSR_ENV=staging)
    if not is_prod and s3_bucket == s3_bucket_prod:
        raise ValueError(
            f"Sécurité : DSR_ENV='{env}' ne peut pas cibler le bucket de production '{s3_bucket_prod}'."
        )

    return Settings(
        env=env,
        ft_client_id=_require_env("FRANCETRAVAIL_CLIENT_ID"),
        ft_client_secret=_require_env("FRANCETRAVAIL_CLIENT_SECRET"),
        ft_auth_url=_require_env("FRANCETRAVAIL_AUTH_URL"),
        ft_api_url=_require_env("FRANCETRAVAIL_API_URL"),
        ft_scope=_require_env("FRANCETRAVAIL_SCOPE"),
        ft_rate_limit_rps=float(os.getenv("FRANCETRAVAIL_RATE_LIMIT_RPS", "1.5")),
        # Clé API optionnelle du nouveau portail portail-api.insee.fr (header X-INSEE-Api-Key-Integration)
        insee_api_key=os.getenv("INSEE_API_KEY"),
        insee_sirene_api_url=os.getenv(
            "INSEE_SIRENE_API_URL",
            "https://api.insee.fr/api-sirene/3.11",
        ),
        insee_rate_limit_rpm=int(os.getenv("INSEE_RATE_LIMIT_RPM", "30")),
        urssaf_api_base_url=_require_env("URSSAF_API_BASE_URL"),
        urssaf_dataset_regional_na38=_require_env("URSSAF_DATASET_REGIONAL_NA38"),
        urssaf_dataset_national_na88=_require_env("URSSAF_DATASET_NATIONAL_NA88"),
        aws_access_key_id=_require_env("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=_require_env("AWS_SECRET_ACCESS_KEY"),
        s3_endpoint=_require_env("S3_ENDPOINT"),
        s3_endpoint_host=_require_env("S3_ENDPOINT_HOST"),
        s3_region=os.getenv("S3_REGION", "gra"),
        s3_bucket=s3_bucket,
        s3_bucket_staging=os.getenv("S3_BUCKET_STAGING", "dsr-staging-s3"),
        s3_bucket_prod=s3_bucket_prod,
        redpanda_brokers=os.getenv("REDPANDA_BROKERS", "localhost:19092"),
        redpanda_topic_offers=os.getenv("REDPANDA_TOPIC_OFFERS", "raw.job.offers"),
    )