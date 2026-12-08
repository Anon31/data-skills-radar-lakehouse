"""Socle technique partagé par l'ensemble des pipelines `dsr_lakehouse`.

Expose la configuration centralisée (`.env`), le client OVH Object Storage S3
et la configuration standardisée des logs.
"""

from __future__ import annotations

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.s3_client import OvhS3Client
from dsr_lakehouse.core.settings import Settings, load_settings

__all__ = [
    "OvhS3Client",
    "Settings",
    "get_logger",
    "load_settings",
]
