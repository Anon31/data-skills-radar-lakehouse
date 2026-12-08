"""Extracteur INSEE SIRENE — Stock Parquet et API SIRENE v3.11.

Combine la lecture sélective du stock mensuel Parquet (établissements actifs)
et l'enrichissement incrémental via l'API SIRENE v3.11 (``X-INSEE-Api-Key-Integration``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any


class InseeSireneExtractor:
    """Connecteur hybride stock Parquet + API REST INSEE SIRENE v3.11."""

    def fetch_by_siret(self, siret: str) -> dict[str, Any]:
        """Récupère la fiche établissement d'un SIRET via l'API SIRENE v3.11."""
        _ = siret
        raise NotImplementedError("Appel API INSEE SIRENE v3.11 à implémenter.")

    def export_stock_subset(self, parquet_path: Path, naf_prefixes: list[str]) -> Path:
        """Extrait un sous-ensemble ciblé du stock SIRENE Parquet avant dépôt Bronze."""
        _ = (parquet_path, naf_prefixes)
        raise NotImplementedError("Filtrage du stock Parquet SIRENE à implémenter.")
