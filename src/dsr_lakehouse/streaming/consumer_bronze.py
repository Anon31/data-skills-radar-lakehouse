"""Consumer Redpanda archivant les événements en JSON brut dans ``bronze/`` sur OVH S3."""

from __future__ import annotations


class BronzeS3Consumer:
    """Consomme un topic Redpanda et écrit les lots bruts dans OVH S3 ``bronze/``."""

    def __init__(self, bootstrap_servers: str, topic: str = "dsr.offers.raw", group_id: str = "dsr-bronze-archiver") -> None:
        """Configure le consumer group Redpanda pour l'archivage Bronze."""
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id

    def run(self, batch_size: int = 100) -> None:
        """Consomme les messages par micro-lots et déclenche le dépôt S3 Bronze."""
        _ = batch_size
        raise NotImplementedError("Consommation Redpanda -> OVH S3 Bronze à implémenter.")
