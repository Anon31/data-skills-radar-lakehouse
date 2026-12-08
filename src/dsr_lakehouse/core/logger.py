"""Journalisation structurée et horodatée pour les pipelines Data Skills Radar."""

from __future__ import annotations

import logging
import sys


def get_logger(name: str = "dsr_lakehouse", level: int = logging.INFO) -> logging.Logger:
    """Retourne un logger configuré avec format horodaté sur la sortie standard.

    Args:
        name: Nom hiérarchique du logger (ex. ``dsr_lakehouse.ingestion``).
        level: Niveau de log minimal (par défaut ``logging.INFO``).

    Returns:
        Instance ``logging.Logger`` prête à l'emploi sans duplication de handlers.
    """
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)
    logger.setLevel(level)
    logger.propagate = False
    return logger
