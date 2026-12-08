"""Producer Redpanda pour la publication événementielle des offres d'emploi."""

from __future__ import annotations

from typing import Any


class JobOfferProducer:
    """Publie les événements d'offres brutes dans un topic Redpanda."""

    def __init__(self, bootstrap_servers: str, topic: str = "dsr.offers.raw") -> None:
        """Configure le producer Redpanda cible."""
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic

    def publish(self, key: str, payload: dict[str, Any]) -> None:
        """Sérialise et publie un événement JSON dans Redpanda."""
        _ = (key, payload)
        raise NotImplementedError("Publication vers Redpanda à implémenter.")
