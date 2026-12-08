"""Journalisation centralisée pour tous les pipelines du Data Lakehouse.

Pourquoi ce module ?
- Évite d'éparpiller des `print()` non horodatés dans nos scripts.
- Offre un format de log uniforme (Date | Niveau | Module | Message),
  directement exploitable dans les logs Docker / Cron sur le VPS.
"""

from __future__ import annotations

import logging
import sys


def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Retourne un logger prêt à l'emploi pour le module demandé.

    Args:
        name: Nom du module appelant (en général `__name__` ou le nom du script).
        level: Niveau minimal affiché (`INFO` par défaut, `DEBUG` pour plus de détails).
    """
    # Récupère (ou crée) l'instance de logger associée à ce nom dans Python
    logger = logging.getLogger(name)

    # Garde-fou important : si ce logger a déjà un handler attaché,
    # on ne lui en rajoute pas un second (sinon chaque ligne s'affiche en double !).
    if not logger.handlers:
        # StreamHandler(sys.stdout) écrit sur la sortie standard (lisible dans le terminal & Docker)
        handler = logging.StreamHandler(sys.stdout)

        # Modèle de mise en forme : "2026-12-08 18:10:00 | INFO     | test_socle | ..."
        # `%-8s` réserve 8 caractères alignés à gauche pour aligner proprement INFO/WARNING/ERROR
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

        # Empêche le message de remonter vers le logger racine Python (évite aussi les doublons)
        logger.propagate = False

    logger.setLevel(level)
    return logger