"""Pipeline NLP Frugal — Extraction des Compétences (Hard / Soft / IA) & Calcul du SDSS Réel.

Lit `silver/stg_ft_offres.parquet` (descriptions nettoyées RGPD) + `gold/fact_offres_emploi.parquet`
+ `silver/ref_ilo_rome_exposure.parquet` (scores OIT 2025 réels), puis écrit directement sur OVH S3 :
  1. `s3://<S3_BUCKET>/silver/nlp_offres_skills.parquet` (1 ligne par offre enrichie : SDSS & SVI réels)
  2. `s3://<S3_BUCKET>/gold/mart_top_competences.parquet` (4e Data Mart Gold pour le Data Lab Angular)

Exécution :
    python -m dsr_lakehouse.analytics.nlp_skills
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from collections import Counter

import pandas as pd

from dsr_lakehouse.core.duckdb_client import (
    create_s3_duckdb_connection,
    write_dataframe_to_s3_parquet,
)
from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import get_settings

logger = get_logger(__name__)

# Facteur d'amortissement du "Bouclier Humain" (alpha = 0.5 : max -50 % de vulnérabilité)
ALPHA_SOFT_SHIELD = 0.5

# ==============================================================================
# Dictionnaire lexical structuré (Normalisé sans accents, basé sur ROME 4.0)
# Durci par frontières de mots (\b) et locutions exactes pour éliminer les faux
# positifs (ex: "sage" dans "apprentissage"/"usage", "organis*" dans "organisme").
# ==============================================================================
SOFT_SKILLS_LEXICON: dict[str, tuple[str, ...]] = {
    "Travail en équipe": (r"travail en equipe", r"esprit d equipe", r"\bcollaborat\w+", r"cohesion d equipe"),
    "Communication & Écoute": (r"\bcommunic\w+", r"ecoute active", r"aisance relationnelle", r"bon relationnel"),
    "Autonomie": (r"\bautonom\w+",),
    "Rigueur & Précision": (r"\brigueur\b", r"\brigoureu\w+", r"\bminutieu\w+", r"sens du detail"),
    "Adaptabilité & Polyvalence": (r"\badaptabilit\w+", r"\bpolyvalen\w+", r"\bflexibilit\w+", r"\bagilit\w+"),
    "Sens du service & Relation client": (r"sens du service", r"relation client", r"accueil client", r"satisfaction client", r"orientation client"),
    "Organisation & Gestion des priorités": (r"sens de l organisation", r"\borganise[es]?\b", r"gestion des priorites", r"\bplanification\b"),
    "Leadership & Management": (r"\bleadership\b", r"\bmanagement\b", r"\bencadrement\b", r"\bfederer\b", r"animer une equipe"),
    "Négociation & Persuasion": (r"\bnegoci\w+", r"force de proposition", r"\bpersuasion\b"),
    "Empathie & Bienveillance": (r"\bempathi\w+", r"\bbienveillan\w+", r"accompagnement humain", r"\baltruis\w+"),
    "Pédagogie & Transmission": (r"\bpedagog\w+", r"\btutorat\b", r"former les equipes", r"transmission des savoirs"),
    "Esprit d'analyse & Critique": (r"esprit d analyse", r"esprit critique", r"capacite d analyse", r"esprit de synthese"),
    "Créativité & Innovation": (r"\bcreativ\w+", r"force d innovation", r"curiosite intellectuelle"),
    "Gestion du stress & Réactivité": (r"gestion du stress", r"\breactivit\w+", r"sang froid", r"resistance au stress"),
    "Prise d'initiative & Décision": (r"prise d initiative", r"\bproactif\b", r"\bproactiv\w+", r"prise de decision"),
    "Dynamisme & Implication": (r"\bdynamism\w+", r"\benthousiasm\w+", r"\bimplication\b", r"\bperseveran\w+"),
}

HARD_SKILLS_LEXICON: dict[str, tuple[str, ...]] = {
    # Tech, Data & Bureautique
    "Python": (r"\bpython\b",),
    "SQL & Bases de données": (r"\bsql\b", r"\bpostgresql\b", r"\bmysql\b", r"\boracle\b", r"base de donnees"),
    "Excel & Bureautique": (r"\bexcel\b", r"pack office", r"\bbureautique\b", r"\bword\b", r"\bpowerpoint\b"),
    "BI & Data Visualisation": (r"power\s?bi", r"\btableau\b", r"\blooker\b", r"\breporting\b", r"\bkpi\b"),
    "Cloud & DevOps": (r"\baws\b", r"\bazure\b", r"\bgcp\b", r"\bdocker\b", r"\bkubernetes\b", r"ci/cd"),
    "Développement Web & Logiciel": (r"\bjavascript\b", r"\btypescript\b", r"\bjava\b", r"\bangular\b", r"\breact\b", r"\bphp\b", r"c\+\+", r"\bapi\b"),
    "ERP / SAP / CRM": (r"\bsap\b", r"\berp\b", r"\bcrm\b", r"\bsalesforce\b", r"\bsage\s?(?:100|x3|paie|compta|cegid)\b"),
    # Finance, RH, Juridique & Commerce
    "Comptabilité & Finance": (r"\bcomptabilit\w+", r"bilan comptable", r"\bfacturation\b", r"\btresorerie\b", r"controle de gestion", r"\baudit\w*"),
    "Paie & Administration RH": (r"gestion de la paie", r"bulletin\w* de paie", r"droit social", r"\bsilae\b"),
    "Droit & Conformité": (r"\bjuridique\b", r"\bconformite\b", r"\brgpd\b", r"\breglementation\b", r"droit des contrats", r"redaction de contrats"),
    "Vente & Prospection": (r"\bprospection\b", r"\bfidelisation\b", r"chiffre d affaires", r"tenue de caisse", r"\bencaissement\b", r"\bmerchandising\b"),
    # Terrain, Industrie, BTP, Santé, Hôtellerie, Logistique (couverture multi-secteurs !)
    "Hygiène & Sécurité (HACCP / HSE)": (r"\bhaccp\b", r"hygiene alimentaire", r"regles d hygiene", r"normes de securite", r"\bhse\b"),
    "Cuisine & Service en salle": (r"\bcuisine\b", r"preparation des plats", r"service en salle", r"\bplongeur\b", r"\bbarman\b", r"\bsommelier\b"),
    "Maintenance & Électrotechnique": (r"\bmaintenance\b", r"\bdepannage\b", r"\belectrotechnique\b", r"\bautomatisme\b", r"habilitations? electriques?"),
    "BTP & Chantier": (r"\bchantier\b", r"\bmaconnerie\b", r"\bplomberie\b", r"\bmenuiserie\b", r"electricite batiment", r"lecture de plans?"),
    "Logistique & Conduite (CACES / Permis)": (r"\bcaces\b", r"\bcariste\b", r"preparation de commandes?", r"permis\s?(?:c|ce|ec|poids lourd)\b", r"\bmanutention\b", r"\blivraison\b"),
    "Soins & Paramédical": (r"soins infirmiers", r"prise en charge des patients", r"aide soignant", r"\bsterilisation\b", r"dossier patient", r"\bpharmac\w+"),
    "Production industrielle & Qualité": (r"\businage\b", r"\bsoudure\b", r"controle qualite", r"conduite de ligne", r"iso\s?9001", r"\blean\b"),
    "Langues étrangères (Anglais)": (r"\banglais\b", r"\bbilingue\b"),
}

AI_SIGNALS_LEXICON: dict[str, tuple[str, ...]] = {
    "IA Générative & LLM": (r"ia generative", r"intelligence artificielle", r"\bllm\b", r"\bchatgpt\b", r"\bcopilot\b", r"\bprompt(?:s|ing)?\b", r"\bgenai\b"),
    "Machine Learning & Data Science": (r"machine learning", r"deep learning", r"data scien\w+", r"\bnlp\b", r"computer vision", r"\bscikit\b", r"\bpytorch\b", r"\btensorflow\b"),
    "Automatisation & RPA": (r"\bautomatisation\b", r"\brpa\b", r"\buipath\b", r"power automate", r"\bn8n\b"),
}


def normalize_french_text(text: str | None) -> str:
    """Met en minuscules, supprime les accents et simplifie la ponctuation pour le matching NLP."""
    if not text:
        return ""
    decomposed = unicodedata.normalize("NFKD", str(text).lower())
    ascii_only = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9/+]+", " ", ascii_only).strip()


def _compile_lexicon(
    lexicon: dict[str, tuple[str, ...]],
) -> dict[str, list[re.Pattern[str]]]:
    """Précompile toutes les expressions régulières une seule fois pour un traitement ultra-rapide."""
    return {
        skill: [re.compile(pattern) for pattern in patterns]
        for skill, patterns in lexicon.items()
    }


COMPILED_SOFT = _compile_lexicon(SOFT_SKILLS_LEXICON)
COMPILED_HARD = _compile_lexicon(HARD_SKILLS_LEXICON)
COMPILED_AI = _compile_lexicon(AI_SIGNALS_LEXICON)


def _extract_matches(
    normalized_text: str,
    compiled_lexicon: dict[str, list[re.Pattern[str]]],
) -> list[str]:
    """Renvoie la liste des compétences canoniques détectées dans un texte normalisé."""
    return [
        skill
        for skill, patterns in compiled_lexicon.items()
        if any(pat.search(normalized_text) for pat in patterns)
    ]


def _skill_id(category: str, label: str) -> str:
    """Génère un identifiant déterministe court pour chaque compétence."""
    digest = hashlib.sha256(f"{category}:{label}".encode()).hexdigest()
    return digest[:16]


def run_nlp_pipeline() -> dict[str, str]:
    """Exécute l'extraction NLP sur toutes les offres Silver et génère les sorties S3."""
    settings = get_settings()
    connexion_duckdb = create_s3_duckdb_connection()

    stg_uri = settings.s3_uri("silver/stg_ft_offres.parquet")
    fact_uri = settings.s3_uri("gold/fact_offres_emploi.parquet")
    ilo_rome_uri = settings.s3_uri("silver/ref_ilo_rome_exposure.parquet")

    logger.info("🧠 Chargement des offres Silver RGPD + scores OIT 2025 depuis OVH S3...")
    try:
        offers_df = connexion_duckdb.execute(
            f"""
            SELECT
                s.offre_id,
                s.intitule,
                s.description_rgpd,
                s.code_rome,
                s.grand_domaine,
                f.libelle_grand_domaine,
                f.code_region,
                f.nom_region,
                f.est_metropole,
                f.code_na28i,
                f.libelle_na28i,
                f.is_interim,
                s.nb_hard_skills_api,
                s.nb_soft_skills_api,
                COALESCE(ilo.v_statique_ilo, 0.0) AS v_statique_ilo_rome
            FROM read_parquet('{stg_uri}') AS s
            LEFT JOIN read_parquet('{fact_uri}') AS f
                ON s.offre_id = f.offre_id
            LEFT JOIN read_parquet('{ilo_rome_uri}') AS ilo
                ON s.grand_domaine = ilo.grand_domaine
            """
        ).fetchdf()

        logger.info("Analyse NLP de %d offres multi-secteurs...", len(offers_df))
        enriched_rows: list[dict[str, object]] = []
        skill_counter: Counter[tuple[str, str, str, str]] = Counter()

        for row in offers_df.itertuples(index=False):
            full_text = normalize_french_text(f"{row.intitule or ''} {row.description_rgpd or ''}")
            soft_found = _extract_matches(full_text, COMPILED_SOFT)
            hard_found = _extract_matches(full_text, COMPILED_HARD)
            ai_found = _extract_matches(full_text, COMPILED_AI)

            # Fusion hybride : combine les comptages structurés API + extraction NLP texte
            nb_soft_skills = max(int(row.nb_soft_skills_api or 0), len(soft_found))
            nb_hard_skills = max(int(row.nb_hard_skills_api or 0), len(hard_found))
            sdss_nlp = round(nb_soft_skills / max(1, nb_hard_skills), 4)

            exposition_ilo_statique = float(row.v_statique_ilo_rome or 0.0)
            svi_dynamique = round(
                exposition_ilo_statique * (1.0 - ALPHA_SOFT_SHIELD * (sdss_nlp / (sdss_nlp + 1.0))),
                4,
            )

            enriched_rows.append(
                {
                    "offre_id": row.offre_id,
                    "code_rome": row.code_rome,
                    "grand_domaine": row.grand_domaine,
                    "libelle_grand_domaine": row.libelle_grand_domaine,
                    "code_region": row.code_region,
                    "nom_region": row.nom_region,
                    "est_metropole": bool(row.est_metropole),
                    "code_na28i": row.code_na28i,
                    "is_interim": bool(row.is_interim),
                    "nb_soft_skills_nlp": len(soft_found),
                    "nb_hard_skills_nlp": len(hard_found),
                    "nb_ai_signals_nlp": len(ai_found),
                    "nb_soft_total": nb_soft_skills,
                    "nb_hard_total": nb_hard_skills,
                    "sdss_nlp": sdss_nlp,
                    "mention_ia_flag": len(ai_found) > 0,
                    "v_statique_ilo_rome": exposition_ilo_statique,
                    "svi_dynamique_offre": svi_dynamique,
                }
            )

            code_domaine = str(row.grand_domaine or "INCONNU")
            libelle_domaine = str(row.libelle_grand_domaine or "Inconnu")
            for soft_skill in soft_found:
                skill_counter[(code_domaine, libelle_domaine, "SOFT", soft_skill)] += 1
            for hard_skill in hard_found:
                skill_counter[(code_domaine, libelle_domaine, "HARD", hard_skill)] += 1
            for signal_ia in ai_found:
                skill_counter[(code_domaine, libelle_domaine, "AI", signal_ia)] += 1

        nlp_df = pd.DataFrame(enriched_rows)

        # Construction du 4e Data Mart Gold : `mart_top_competences.parquet`
        domain_totals = nlp_df.groupby("grand_domaine")["offre_id"].count().to_dict()
        skills_rows = [
            {
                "competence_id": _skill_id(categorie_competence, label),
                "grand_domaine": code_domaine,
                "libelle_grand_domaine": libelle_domaine,
                "categorie_competence": categorie_competence,
                "libelle_competence": label,
                "nb_offres_mentionnant": count,
                "taux_presence_domaine_pct": round(100.0 * count / max(1, domain_totals.get(code_domaine, 1)), 2),
            }
            for (code_domaine, libelle_domaine, categorie_competence, label), count in skill_counter.items()
        ]
        top_skills_df = (
            pd.DataFrame(skills_rows)
            .sort_values(["categorie_competence", "nb_offres_mentionnant"], ascending=[True, False])
            .reset_index(drop=True)
        )

        uris = {
            "silver_nlp": settings.s3_uri("silver/nlp_offres_skills.parquet"),
            "gold_top_competences": settings.s3_uri("gold/mart_top_competences.parquet"),
        }
        write_dataframe_to_s3_parquet(connexion_duckdb, nlp_df, uris["silver_nlp"])
        write_dataframe_to_s3_parquet(connexion_duckdb, top_skills_df, uris["gold_top_competences"])
    finally:
        connexion_duckdb.close()

    pct_with_soft = 100.0 * (nlp_df["nb_soft_skills_nlp"] > 0).mean()
    pct_with_hard = 100.0 * (nlp_df["nb_hard_skills_nlp"] > 0).mean()
    pct_with_ai = 100.0 * nlp_df["mention_ia_flag"].mean()

    logger.info(
        "✅ NLP terminé sur %d offres : %.1f%% avec Soft Skills | %.1f%% avec Hard Skills | %.1f%% mentionnent l'IA | SDSS moyen = %.3f",
        len(nlp_df),
        pct_with_soft,
        pct_with_hard,
        pct_with_ai,
        float(nlp_df["sdss_nlp"].mean()),
    )
    logger.info(
        "🏆 Top 10 compétences globales détectées :\n%s",
        top_skills_df.groupby(["categorie_competence", "libelle_competence"])["nb_offres_mentionnant"]
        .sum()
        .reset_index()
        .sort_values("nb_offres_mentionnant", ascending=False)
        .head(10)
        .to_string(index=False),
    )
    return uris


if __name__ == "__main__":
    run_nlp_pipeline()
