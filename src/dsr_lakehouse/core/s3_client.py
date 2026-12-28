"""Client OVHcloud Object Storage S3 réutilisable (basé sur le SDK boto3).

Pourquoi une classe dédiée ?
- Centralise la configuration OVH S3 (endpoint https://, région 'gra', clés issues de .env).
- Simplifie l'écriture et la lecture JSON pour tous nos scripts d'ingestion `bronze/`.
- Garantit que l'on écrit toujours sur le bon bucket d'environnement (`dsr-staging-s3` en dev).
"""

from __future__ import annotations

import json
from typing import Any

import boto3

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import get_settings

# Crée un logger nommé "dsr_lakehouse.core.s3_client"
logger = get_logger(__name__)


class S3Client:
    """Encapsule les opérations courantes sur notre bucket OVHcloud S3 actif."""

    def __init__(self, bucket: str | None = None) -> None:
        settings = get_settings()
        # Si aucun bucket n'est imposé, on prend celui défini dans .env (dsr-staging-s3 en local)
        self.bucket = bucket or settings.s3_bucket

        # Initialisation du client S3 compatible AWS/OVHcloud via boto3
        # ⚠️ Subtilité OVH S3 : boto3 exige l'URL complète AVEC 'https://' (settings.s3_endpoint)
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            region_name=settings.s3_region,
            aws_access_key_id=settings.aws_access_key_id,
            aws_secret_access_key=settings.aws_secret_access_key,
        )

    def upload_json(self, key: str, payload: Any) -> str:
        """Sérialise un objet Python (dict/list) en JSON UTF-8 et l'envoie sur OVH S3.

        Args:
            key: Chemin cible dans le bucket (ex: "bronze/_healthcheck/ping.json").
            payload: Données Python sérialisables en JSON.

        Returns:
            L'URI S3 complète de l'objet créé (ex: "s3://dsr-staging-s3/bronze/...").
        """
        # Supprime un éventuel '/' en début de chemin (S3 n'aime pas les clés commençant par '/')
        clean_key = key.lstrip("/")

        # ensure_ascii=False conserve proprement les accents français (é, è, à, ç) dans le JSON
        body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")

        # Envoi HTTP PUT vers OVHcloud Object Storage (chiffré automatiquement SSE-OMK côté serveur)
        self._client.put_object(
            Bucket=self.bucket,
            Key=clean_key,
            Body=body,
            ContentType="application/json; charset=utf-8",
        )

        uri = f"s3://{self.bucket}/{clean_key}"
        logger.info("Upload JSON réussi -> %s (%d octets)", uri, len(body))
        return uri

    def upload_jsonl(self, key: str, records: list[dict[str, Any]]) -> str:
        """Sérialise une liste de dictionnaires au format JSON Lines (.jsonl) et l'envoie sur OVH S3.

        Format JSONL (NDJSON) : 1 objet JSON compact par ligne, séparé par '\\n'.
        C'est le format idéal pour la couche Bronze car DuckDB le lit en streaming et en parallèle.

        Args:
            key: Chemin cible dans le bucket (ex: "bronze/urssaf/regional_na38/date=2026-12-15/data.jsonl").
            records: Liste des enregistrements Python (dictionnaires) à archiver.

        Returns:
            L'URI S3 complète de l'objet créé.
        """
        clean_key = key.lstrip("/")

        # Chaque dictionnaire est converti sur une seule ligne (sans indentation) pour respecter JSONL
        lines = [json.dumps(enregistrement, ensure_ascii=False) for enregistrement in records]
        body = ("\n".join(lines) + "\n").encode("utf-8")

        self._client.put_object(
            Bucket=self.bucket,
            Key=clean_key,
            Body=body,
            ContentType="application/x-ndjson; charset=utf-8",
        )

        uri = f"s3://{self.bucket}/{clean_key}"
        size_mb = len(body) / (1024 * 1024)
        logger.info(
            "Upload JSONL réussi -> %s (%d lignes | %.2f Mo)",
            uri,
            len(records),
            size_mb,
        )
        return uri

    def read_json(self, key: str) -> Any:
        """Télécharge un fichier JSON depuis le bucket S3 et le reconvertit en objet Python."""
        clean_key = key.lstrip("/")
        response = self._client.get_object(Bucket=self.bucket, Key=clean_key)

        # response["Body"] est un flux réseau (StreamingBody) : .read() récupère les octets bruts
        raw_bytes = response["Body"].read()
        return json.loads(raw_bytes.decode("utf-8"))

    def list_keys(self, prefix: str = "", max_keys: int = 20) -> list[str]:
        """Liste les clés (chemins) présentes sous un préfixe S3 donné (ex: 'bronze/')."""
        response = self._client.list_objects_v2(
            Bucket=self.bucket,
            Prefix=prefix.lstrip("/"),
            MaxKeys=max_keys,
        )
        # Si le préfixe est vide, la clé "Contents" n'existe pas dans la réponse : on renvoie []
        return [objet_s3["Key"] for objet_s3 in response.get("Contents", [])]