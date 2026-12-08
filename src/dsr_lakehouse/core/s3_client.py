"""Client réutilisable pour OVH Object Storage S3 (Gravelines 1-AZ · SSE-OMK).

Encapsule ``boto3`` pour lire et écrire des objets dans les préfixes Medallion
(``bronze/``, ``silver/``, ``gold/``) des buckets ``dsr-staging-s3`` et
``dsr-prod-s3``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from dsr_lakehouse.core.settings import Settings


class OvhS3Client:
    """Client S3 compatible OVHcloud Object Storage."""

    def __init__(self, settings: Settings) -> None:
        """Initialise le client S3 à partir de la configuration centralisée."""
        self.settings = settings

    def upload_file(self, local_path: Path, s3_key: str, bucket: str | None = None) -> str:
        """Envoie un fichier local vers OVH S3 et retourne son URI ``s3://``."""
        _ = (local_path, s3_key, bucket)
        raise NotImplementedError("Upload S3 OVH à implémenter avec boto3.")

    def put_json(self, payload: dict[str, Any] | list[Any], s3_key: str, bucket: str | None = None) -> str:
        """Sérialise un payload JSON et le dépose dans le préfixe cible (ex. ``bronze/``)."""
        _ = (payload, s3_key, bucket)
        raise NotImplementedError("Écriture JSON sur OVH S3 à implémenter.")

    def read_bytes(self, s3_key: str, bucket: str | None = None) -> bytes:
        """Lit le contenu binaire d'un objet stocké sur OVH S3."""
        _ = (s3_key, bucket)
        raise NotImplementedError("Lecture d'objet depuis OVH S3 à implémenter.")
