"""Extraction NLP des Hard Skills, Soft Skills et signaux IA dans les offres."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ExtractedSkills:
    """Résultat structuré de l'analyse textuelle d'une offre d'emploi."""

    hard_skills: tuple[str, ...]
    soft_skills: tuple[str, ...]
    ai_signals: tuple[str, ...]


class SkillExtractor:
    """Pipeline NLP d'identification de compétences sur les descriptions d'offres."""

    def extract(self, text: str) -> ExtractedSkills:
        """Extrait les hard skills, soft skills et signaux IA depuis un texte brut."""
        _ = text
        raise NotImplementedError("Extraction NLP des compétences à implémenter.")
