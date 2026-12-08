"""Protocole de tests statistiques inférentiels (Shapiro-Wilk, Spearman, Mann-Whitney)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence


@dataclass(frozen=True)
class StatTestResult:
    """Résultat normalisé d'un test d'hypothèse statistique."""

    test_name: str
    statistic: float
    p_value: float
    alpha: float = 0.05

    @property
    def is_significant(self) -> bool:
        """Indique si la p-value est strictement inférieure au seuil ``alpha``."""
        return self.p_value < self.alpha


class StatsProtocol:
    """Encapsule les tests paramétriques et non-paramétriques via SciPy."""

    def check_normality(self, sample: Sequence[float]) -> StatTestResult:
        """Évalue la normalité d'une distribution (test de Shapiro-Wilk)."""
        _ = sample
        raise NotImplementedError("Test de normalité Shapiro-Wilk à implémenter.")

    def spearman_correlation(self, x: Sequence[float], y: Sequence[float]) -> StatTestResult:
        """Calcule la corrélation de rangs de Spearman entre deux variables."""
        _ = (x, y)
        raise NotImplementedError("Corrélation de Spearman à implémenter.")

    def mann_whitney_u(self, group_a: Sequence[float], group_b: Sequence[float]) -> StatTestResult:
        """Compare deux échantillons indépendants (test U de Mann-Whitney)."""
        _ = (group_a, group_b)
        raise NotImplementedError("Test de Mann-Whitney U à implémenter.")
