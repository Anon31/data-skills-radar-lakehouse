"""Extracteur API URSSAF — Open Data Opendatasoft v2.1 (séries NA38 / NA88).

Permet d'ingérer les dynamiques sectorielles d'emploi et de masse salariale
pour les croiser avec les offres d'emploi dans les modèles Gold.
"""

from __future__ import annotations

from typing import Any


class UrssafExtractor:
    """Connecteur d'ingestion brute pour les jeux de données URSSAF."""

    def fetch_dataset(self, dataset_id: str, limit: int = 100) -> list[dict[str, Any]]:
        """Interroge l'API Opendatasoft v2.1 et retourne les enregistrements bruts."""
        _ = (dataset_id, limit)
        raise NotImplementedError("Extraction API URSSAF Opendatasoft v2.1 à implémenter.")
