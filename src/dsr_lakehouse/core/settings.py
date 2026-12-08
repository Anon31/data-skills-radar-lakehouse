"""Chargement et validation centralisée de la configuration (`.env`).

Centralise les identifiants API (France Travail, INSEE SIRENE, URSSAF),
la configuration Redpanda et les paramètres OVH Object Storage S3 :
- ``dsr-staging-s3`` : développement local (``dev``) et ``staging`` (sans MinIO)
- ``dsr-prod-s3`` : environnement de production uniquement
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Settings:
    """Conteneur immuable des paramètres d'exécution du Lakehouse."""

    project_root: Path
    dbt_target: str = "dev"
    s3_endpoint: str = "https://s3.gra.io.cloud.ovh.net"
    s3_region: str = "gra"
    s3_bucket_staging: str = "dsr-staging-s3"
    s3_bucket_prod: str = "dsr-prod-s3"
    redpanda_bootstrap_servers: str = "localhost:19092"

    @property
    def active_s3_bucket(self) -> str:
        """Retourne le bucket OVH S3 correspondant à ``dbt_target``."""
        return self.s3_bucket_prod if self.dbt_target == "prod" else self.s3_bucket_staging


def load_settings(env_path: Path | None = None) -> Settings:
    """Charge et valide les variables d'environnement depuis `.env`.

    Args:
        env_path: Chemin optionnel vers un fichier `.env` spécifique.

    Raises:
        NotImplementedError: Squelette à implémenter dans le module Socle Technique.
    """
    _ = env_path
    raise NotImplementedError(
        "Chargement et validation Pydantic/dotenv des settings à implémenter."
    )
