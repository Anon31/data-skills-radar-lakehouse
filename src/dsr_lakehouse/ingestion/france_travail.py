"""Extracteur API France Travail — Offres d'emploi v2.

Gère l'authentification OAuth2 (``client_credentials``), le découpage de fenêtres
temporelles pour contourner la limite de pagination API et le chargement brut
dans ``bronze/francetravail/``.
"""

from __future__ import annotations

from typing import Any


class FranceTravailExtractor:
    """Connecteur d'ingestion brute pour l'API Offres d'emploi v2."""

    def authenticate(self) -> str:
        """Obtient un jeton OAuth2 Bearer auprès de France Travail."""
        raise NotImplementedError("Authentification OAuth2 France Travail à implémenter.")

    def fetch_offers(self, rome_codes: list[str] | None = None) -> list[dict[str, Any]]:
        """Récupère les offres d'emploi filtrées (métiers de la Data) avec pagination."""
        _ = rome_codes
        raise NotImplementedError("Extraction paginée des offres France Travail à implémenter.")
