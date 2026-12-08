"""Extracteurs Open Data (OAuth2, pagination et gestion des quotas) vers Bronze."""

from __future__ import annotations

from dsr_lakehouse.ingestion.france_travail import FranceTravailExtractor
from dsr_lakehouse.ingestion.insee_sirene import InseeSireneExtractor
from dsr_lakehouse.ingestion.urssaf import UrssafExtractor

__all__ = [
    "FranceTravailExtractor",
    "InseeSireneExtractor",
    "UrssafExtractor",
]
