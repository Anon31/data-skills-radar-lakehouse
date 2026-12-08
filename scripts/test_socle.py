"""Script de validation du socle technique (settings, logger, S3 OVH).

Vérifie que les variables d'environnement requises sont chargées et que
la connexion au bucket OVH S3 (`dsr-staging-s3`) fonctionne correctement.

Exécution :
    python scripts/test_socle.py
"""

from __future__ import annotations

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import load_settings


def main() -> None:
    """Point d'entrée du diagnostic du socle technique."""
    logger = get_logger("dsr.scripts.test_socle")
    logger.info("Démarrage de la validation du socle technique...")
    _ = load_settings
    raise NotImplementedError(
        "Validation du socle à implémenter lors de la phase Socle Technique."
    )


if __name__ == "__main__":
    main()
