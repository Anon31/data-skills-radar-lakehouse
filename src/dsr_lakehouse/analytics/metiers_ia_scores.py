"""Score IA par Métier — Option C : Passerelle Officielle Corrigée + Score NLP Maison + Validation Croisée.

Combine de manière transparente et sans Data Leakage URSSAF :
  1. Référentiel officiel (DARES ROME<->FAP-2021 + DARES PCS-2020<->FAP-2021
     + INSEE Matrice probabiliste PCS-2020->ISCO-08 + OIT/ILO 2025),
     corrigé du biais managers (ISCO 1xxx / 1420) via alignement sur le libellé ROME
     et agrégation médiane (plus aucun `.first()` alphabétique).
  2. Score IA NLP 100 % Lakehouse maison (`v_maison_nlp` & `svi_maison_metier`) calculé
     sur nos vraies descriptions France Travail (tâches cognitives/bureau vs terrain/physiques,
     mentions IA explicites et bouclier humain SDSS_NLP).
  3. Validation croisée scientifique (`SciPy` Spearman & Pearson) entre `v_maison_nlp`
     et `v_statique_ilo_metier` strictement sur les métiers DARES_INSEE_OIT_EXACT (>= 5 offres).

Sorties écrites sur OVHcloud S3 :
  1. `s3://<S3_BUCKET>/silver/ref_rome_ilo_exact.parquet`      (table officielle médiane ~358 ROME)
  2. `s3://<S3_BUCKET>/gold/mart_metiers_ia_scores.parquet`    (5e Data Mart Gold enrichi Option C)
  3. `s3://<S3_BUCKET>/gold/validation_modele_maison.parquet`  (verdicts SciPy validation croisée)

Exécution :
    python -m dsr_lakehouse.analytics.metiers_ia_scores
"""

from __future__ import annotations

import re
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urljoin

import numpy as np
import pandas as pd
import requests
from scipy import stats

from dsr_lakehouse.analytics.nlp_skills import normalize_french_text
from dsr_lakehouse.core.duckdb_client import (
    create_s3_duckdb_connection,
    write_dataframe_to_s3_parquet,
)
from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import PROJECT_ROOT, get_settings

logger = get_logger(__name__)

ALPHA_SIGNIFICANCE = 0.05
ALPHA_SOFT_SHIELD = 0.5
MIN_OFFERS_FOR_RELIABLE_VALIDATION = 5

CROSSWALK_DIR = PROJECT_ROOT / "data" / "raw" / "crosswalk"
HTTP_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; DataSkillsRadar-Lakehouse/1.0)"}

# URLs officielles de l'État français (DARES + INSEE)
DARES_ROME_FAP_URL = (
    "https://dares.travail-emploi.gouv.fr/sites/default/files/"
    "f6cdc6fccf6e3145490ec03c4bf5f107/"
    "Dares_Table_passage_ROME_Qualif_to_FAP2021_pour_visualisation.xlsx"
)
DARES_PCS_FAP_URL = (
    "https://dares.travail-emploi.gouv.fr/sites/default/files/"
    "2f14bcf53f7b7618c45c56777c427939/"
    "Dares_Table_passage_PCS2020_FAP2021.xlsx"
)
INSEE_PCS_ISCO_PAGE_URL = "https://www.insee.fr/fr/information/8292892"

# Motifs officiels stricts (impossibles à confondre entre nomenclatures)
RE_ROME = re.compile(r"^[A-N]\d{4}$")
RE_FAP341 = re.compile(r"^[A-Z]\d[A-Z]\d{2}$")
RE_PCS2020 = re.compile(r"^\d{2}[A-Z]\d$")  # Format officiel PCS-2020 (ex: 10A1, 21B4, 69A2)
RE_ISCO4 = re.compile(r"^\d{4}$")

# ==============================================================================
# Alignement de qualification sur le libellé ROME (corrige le biais FAP mixte
# ex: vendeurs/employés D1507/D1214/D1106 associés à ISCO 1420 "trade managers")
# ==============================================================================
RE_QUALIF_OPERATIONAL = re.compile(
    r"\b("
    r"employe|employees?|vendeur|vendeuse|caissier|caissiere|hote|hotesse|"
    r"equipier|equipiere|ouvrier|ouvriere|manoeuvre|plongeur|plongeuse|"
    r"serveur|serveuse|commis|cariste|manutentionnaire|magasinier|magasiniere|"
    r"preparateur|preparatrice|livreur|livreuse|chauffeur|conducteur|conductrice|"
    r"aide soignant\w*|aide menager\w*|ash"
    r")\b|agent de service|agent d entretien|agent de propret\w*|"
    r"agent de fabricat\w*|agent de product\w*|agent de conditionnement|"
    r"agent logistique|agent de quai"
)

RE_QUALIF_MANAGER = re.compile(
    r"\b(directeur|directrice|gerant|gerante|responsable|chef|cheffe|manager)\b"
)

# ==============================================================================
# Lexiques du Score IA NLP 100 % Lakehouse maison (durcis \b anti-faux-positifs)
# Zéro utilisation des données URSSAF (aucun Data Leakage)
# ==============================================================================
COGNITIVE_INFO_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(motif_regex)
    for motif_regex in (
        # Bureautique, données & reporting
        r"\bexcel\b",
        r"pack office",
        r"\bbureautique\b",
        r"\bword\b",
        r"\bpowerpoint\b",
        r"\breporting\b",
        r"tableaux? de bord",
        r"\bkpi\b",
        r"analyse de donnees",
        r"\bdata\b",
        r"power\s?bi",
        r"\bsql\b",
        r"\bpython\b",
        r"\bjavascript\b",
        r"\btypescript\b",
        r"\bjava\b",
        r"developpement (?:web|logiciel|informatique)",
        r"\bprogrammation\b",
        r"\bapi\b",
        r"\bcrm\b",
        r"\berp\b",
        r"\bsap\b",
        # Administration, écriture, finance & juridique
        r"\bsaisie\b",
        r"\bfacturation\b",
        r"\bcomptabilit\w+",
        r"bilan comptable",
        r"ecritures? comptables?",
        r"liasse fiscale",
        r"controle de gestion",
        r"\btresorerie\b",
        r"\bbudget\w*",
        r"\baudit\w*",
        r"\bfiscalit\w*",
        r"gestion de la paie",
        r"bulletins? de paie",
        r"\bsilae\b",
        r"\brecouvrement\b",
        r"relance clients?",
        r"\bjuridique\b",
        r"\bconformite\b",
        r"\brgpd\b",
        r"redaction de contrats?",
        r"droit des contrats?",
        r"gestion contractuelle",
        r"\bsecretariat\b",
        r"\bassistanat\b",
        r"\barchivage\b",
        r"back office",
        # Rédaction, marketing digital & relation client à distance
        r"\bredaction\w*",
        r"\bsynthese\b",
        r"\bdocumentation\b",
        r"\bveille\b",
        r"community manag\w*",
        r"marketing digital",
        r"\bseo\b",
        r"\btraduct\w+",
        r"\brelecture\b",
        r"conseiller\w* a distance",
        r"relation client a distance",
        r"centre d appels?",
        r"plateforme telephonique",
        r"support informatique",
        r"souscription",
        r"\bsinistres?\b",
    )
)

PHYSICAL_FIELD_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(motif_regex)
    for motif_regex in (
        # BTP, artisanat & maintenance technique
        r"\bchantier\b",
        r"\bmacon\w*",
        r"\bplomberie\b",
        r"\bplombier\w*",
        r"\bmenuiser\w*",
        r"\bcharpent\w*",
        r"\bebenist\w*",
        r"\bplaquist\w*",
        r"\bchauffagiste\b",
        r"\belectricien\w*",
        r"peintre en batiment",
        r"\bcarreleur\w*",
        r"\bcouvreur\w*",
        r"\bechafaudag\w*",
        r"\bterrassement\b",
        r"gros oeuvre",
        r"second oeuvre",
        r"\bmaintenance\b",
        r"\bdepannage\b",
        r"\breparat\w+",
        r"\boutillage\b",
        r"\bsoudure\b",
        r"\businage\b",
        r"\bfraisage\b",
        r"\btournage\b",
        r"conduite de ligne",
        r"montage (?:mecanique|electrique|industriel|de meubles|de structures)",
        r"assemblage mecanique",
        r"atelier de (?:fabrication|production|mecanique)",
        r"\bmaroquin\w*",
        r"\bcouture\b",
        # Agriculture & espaces verts
        r"\bmaraich\w*",
        r"\brecolte\b",
        r"\belevage\b",
        r"\btracteur\b",
        r"engins? agricoles?",
        r"espaces verts",
        r"\belagage\b",
        r"\btonte\b",
        r"taille (?:de haies|des arbres)",
        # Logistique, conduite & commerce physique
        r"\bcaces\b",
        r"\bcariste\b",
        r"\bmanutention\b",
        r"port de charges?",
        r"\bpalettis\w+",
        r"preparation de commandes?",
        r"\blivraison\b",
        r"\bchauffeur\b",
        r"poids lourd",
        r"permis\s?(?:c|ce|ec)\b",
        r"mise en rayon",
        r"\breassort\b",
        r"\bfacing\b",
        r"tenue de caisse",
        r"\bencaissement\b",
        r"hotes?se?s? de caisse",
        r"\bcaissier\w*",
        # Restauration, nettoyage & soins physiques
        r"\bcuisine\b",
        r"\bcuisson\b",
        r"preparation des plats?",
        r"service en salle",
        r"\bplonge\b",
        r"\bplongeur\w*",
        r"\bbarman\b",
        r"\bbar\b",
        r"\bboulanger\w*",
        r"\bpatisser\w*",
        r"\bnettoyage\b",
        r"\bmenage\b",
        r"\bbionettoyage\b",
        r"\bdesinfection\b",
        r"entretien des (?:locaux|batiments?|espaces verts)",
        r"agent d entretien",
        r"soins? infirmiers?",
        r"soins? aux patients?",
        r"prise en charge des patients?",
        r"aide soignant\w*",
        r"\bbrancardage\b",
        r"\bsterilisation\b",
    )
)


def _download_with_cache(url: str, chemin_destination: Path, force_refresh: bool = False) -> Path:
    """Télécharge un fichier officiel avec mise en cache locale et contrôle anti-HTML pour les .xlsx."""
    if chemin_destination.exists() and not force_refresh:
        logger.info("Cache local utilisé : %s", chemin_destination.name)
        return chemin_destination

    chemin_destination.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Téléchargement officiel <- %s ...", url)
    reponse_http = requests.get(url, headers=HTTP_HEADERS, timeout=30)
    reponse_http.raise_for_status()

    # Garde-fou anti-pare-feu WAF (page HTML renvoyée en HTTP 200 au lieu d'un classeur .xlsx)
    if chemin_destination.suffix.lower() == ".xlsx" and not reponse_http.content.startswith(b"PK\x03\x04"):
        raise RuntimeError(
            f"Le serveur distant ({url}) a renvoyé un contenu non-Excel (ex: page HTML anti-bot) "
            f"au lieu d'un fichier .xlsx. Télécharge-le manuellement dans ton navigateur et place-le dans : {chemin_destination}"
        )

    chemin_destination.write_bytes(reponse_http.content)
    logger.info("Fichier sauvegardé : %s (%.1f Ko).", chemin_destination.name, len(reponse_http.content) / 1024)
    return chemin_destination


def _download_insee_pcs_isco_csv(force_refresh: bool = False) -> Path:
    """Découvre et télécharge la matrice probabiliste officielle CSV sur `insee.fr/fr/information/8292892`."""
    chemin_destination = CROSSWALK_DIR / "insee_matrice_pcs2020_isco08.csv"
    if chemin_destination.exists() and not force_refresh:
        logger.info("Cache local utilisé : %s", chemin_destination.name)
        return chemin_destination

    logger.info("Découverte du lien CSV officiel INSEE (%s)...", INSEE_PCS_ISCO_PAGE_URL)
    page = requests.get(INSEE_PCS_ISCO_PAGE_URL, headers=HTTP_HEADERS, timeout=30)
    page.raise_for_status()

    csv_links = re.findall(
        r'href="([^"]*statistiques/fichier/8292892/[^"]+\.csv)"',
        page.text,
        flags=re.I,
    )
    if not csv_links:
        raise RuntimeError(
            f"Lien CSV introuvable sur {INSEE_PCS_ISCO_PAGE_URL}. "
            f"Télécharge manuellement la matrice CSV et dépose-la dans : {chemin_destination}"
        )

    csv_url = urljoin("https://www.insee.fr", csv_links[0])
    return _download_with_cache(csv_url, chemin_destination, force_refresh=True)


def _extract_code_pairs_from_excel(
    excel_path: Path,
    pattern_left: re.Pattern[str],
    pattern_right: re.Pattern[str],
    col_left: str,
    col_right: str,
) -> pd.DataFrame:
    """Scanne tous les onglets d'un classeur DARES et extrait les paires `(code_a, code_b)` valides."""
    sheets = pd.read_excel(excel_path, sheet_name=None, header=None, dtype=str)
    best_pairs: set[tuple[str, str]] = set()

    for sheet_name, df in sheets.items():
        if df.empty or df.shape[1] < 2:
            continue

        left_scores: list[tuple[int, int]] = []
        right_scores: list[tuple[int, int]] = []
        for idx in range(df.shape[1]):
            cleaned = df.iloc[:, idx].fillna("").astype(str).str.strip().str.upper()
            nb_matchs_gauche = int(cleaned.str.match(pattern_left).sum())
            nb_matchs_droite = int(cleaned.str.match(pattern_right).sum())
            if nb_matchs_gauche >= 20:
                left_scores.append((nb_matchs_gauche, idx))
            if nb_matchs_droite >= 20:
                right_scores.append((nb_matchs_droite, idx))

        if not left_scores or not right_scores:
            continue

        idx_left = max(left_scores)[1]
        idx_right = max(right_scores)[1]
        if idx_left == idx_right:
            continue

        colonne_gauche = df.iloc[:, idx_left].fillna("").astype(str).str.strip().str.upper()
        colonne_droite = df.iloc[:, idx_right].fillna("").astype(str).str.strip().str.upper()
        mask = colonne_gauche.str.match(pattern_left) & colonne_droite.str.match(pattern_right)

        pairs = set(zip(colonne_gauche[mask], colonne_droite[mask], strict=True))
        if len(pairs) > len(best_pairs):
            best_pairs = pairs
            logger.info(
                "Table détectée dans '%s' [onglet='%s'] : %d correspondances uniques (%s -> %s).",
                excel_path.name,
                sheet_name,
                len(pairs),
                col_left,
                col_right,
            )

    if not best_pairs:
        raise ValueError(f"Aucune correspondance valide trouvée dans {excel_path.name}.")

    return pd.DataFrame(sorted(best_pairs), columns=[col_left, col_right])


def _load_insee_pcs_isco_matrix(csv_path: Path, valid_isco4: set[str]) -> pd.DataFrame:
    """Lit la matrice probabiliste officielle INSEE (`PCS-2020 -> ISCO-08`)."""
    raw_df: pd.DataFrame | None = None
    for encoding in ("utf-8-sig", "utf-8", "latin-1"):
        for sep in (";", ",", "\t"):
            try:
                candidate = pd.read_csv(csv_path, sep=sep, encoding=encoding, dtype=str)
                if candidate.shape[1] >= 3 and len(candidate) >= 50:
                    raw_df = candidate
                    break
            except Exception:
                continue
        if raw_df is not None:
            break

    if raw_df is None:
        raise ValueError(f"Impossible de parser le CSV INSEE : {csv_path}")

    pcs_col: str | None = None
    isco_col: str | None = None
    weight_col: str | None = None
    best_pcs = 0
    best_isco = 0
    best_weight = 0

    for col in raw_df.columns:
        series = raw_df[col].fillna("").astype(str).str.strip()
        n_pcs = int(series.str.upper().str.match(RE_PCS2020).sum())
        if n_pcs > best_pcs:
            best_pcs = n_pcs
            pcs_col = col

        isco_norm = series.str.replace(r"\.0$", "", regex=True).str.zfill(4)
        n_isco = int(isco_norm.isin(valid_isco4).sum())
        if n_isco > best_isco and col != pcs_col:
            best_isco = n_isco
            isco_col = col

    for col in raw_df.columns:
        if col in {pcs_col, isco_col}:
            continue
        nums = pd.to_numeric(
            raw_df[col].fillna("").astype(str).str.strip().str.replace(",", ".", regex=False),
            errors="coerce",
        )
        n_valid = int((nums.notna() & (nums > 0)).sum())
        if n_valid > best_weight:
            best_weight = n_valid
            weight_col = col

    if not pcs_col or not isco_col or not weight_col:
        raise ValueError(
            f"Colonnes INSEE non reconnues dans {csv_path.name} (colonnes={list(raw_df.columns)})."
        )

    matrice_pcs_isco_df = pd.DataFrame(
        {
            "code_pcs2020": raw_df[pcs_col].fillna("").astype(str).str.strip().str.upper(),
            "isco_08_4d": (
                raw_df[isco_col]
                .fillna("")
                .astype(str)
                .str.strip()
                .str.replace(r"\.0$", "", regex=True)
                .str.zfill(4)
            ),
            "poids": pd.to_numeric(
                raw_df[weight_col].fillna("").astype(str).str.strip().str.replace(",", ".", regex=False),
                errors="coerce",
            ),
        }
    )
    matrice_pcs_isco_df = matrice_pcs_isco_df[
        matrice_pcs_isco_df["code_pcs2020"].str.match(RE_PCS2020)
        & matrice_pcs_isco_df["isco_08_4d"].str.match(RE_ISCO4)
        & matrice_pcs_isco_df["poids"].notna()
        & (matrice_pcs_isco_df["poids"] > 0)
    ].copy()

    logger.info(
        "Matrice probabiliste INSEE chargée (%s) : %d liens valides | %d PCS-2020 -> %d ISCO-08.",
        csv_path.name,
        len(matrice_pcs_isco_df),
        matrice_pcs_isco_df["code_pcs2020"].nunique(),
        matrice_pcs_isco_df["isco_08_4d"].nunique(),
    )
    return matrice_pcs_isco_df


def _build_rome_pcs_candidates(
    ilo_occ_df: pd.DataFrame,
    force_refresh: bool = False,
) -> pd.DataFrame:
    """Construit tous les candidats `(code_rome, code_pcs2020, v_statique_pcs, isco_principal)`.

    Conserver l'ensemble des PCS candidates jusqu'au niveau métier permet d'éviter
    la perte d'information et de corriger le biais managers (ex: ISCO 1420 vs 5223).
    """
    rome_fap_path = _download_with_cache(
        DARES_ROME_FAP_URL, CROSSWALK_DIR / "dares_rome_to_fap2021.xlsx", force_refresh
    )
    pcs_fap_path = _download_with_cache(
        DARES_PCS_FAP_URL, CROSSWALK_DIR / "dares_pcs2020_to_fap2021.xlsx", force_refresh
    )
    insee_csv_path = _download_insee_pcs_isco_csv(force_refresh)

    rome_fap_df = _extract_code_pairs_from_excel(
        rome_fap_path, RE_ROME, RE_FAP341, "code_rome", "code_fap341"
    )
    pcs_fap_df = _extract_code_pairs_from_excel(
        pcs_fap_path, RE_PCS2020, RE_FAP341, "code_pcs2020", "code_fap341"
    )

    valid_isco4 = set(ilo_occ_df["isco_08_4d"].astype(str))
    pcs_isco_df = _load_insee_pcs_isco_matrix(insee_csv_path, valid_isco4)

    # Étape 1 : Score OIT exact par PCS-2020 (espérance pondérée par les probabilités INSEE)
    pcs_scored = pcs_isco_df.merge(
        ilo_occ_df[["isco_08_4d", "isco_title_en", "v_statique_ilo_2025"]],
        on="isco_08_4d",
        how="inner",
    )
    pcs_scored["weighted_v"] = pcs_scored["poids"] * pcs_scored["v_statique_ilo_2025"]

    pcs_agrege_df = (
        pcs_scored.sort_values(["code_pcs2020", "poids"], ascending=[True, False])
        .groupby("code_pcs2020", as_index=False)
        .agg(
            somme_scores_ponderes=("weighted_v", "sum"),
            somme_poids=("poids", "sum"),
            isco_principal=("isco_08_4d", "first"),
            isco_title_principal=("isco_title_en", "first"),
        )
    )
    pcs_agrege_df["v_statique_pcs"] = pcs_agrege_df["somme_scores_ponderes"] / pcs_agrege_df["somme_poids"]

    fap_pcs = pcs_fap_df.merge(
        pcs_agrege_df[["code_pcs2020", "v_statique_pcs", "isco_principal", "isco_title_principal"]],
        on="code_pcs2020",
        how="inner",
    ).assign(code_fap87=lambda d: d["code_fap341"].str[:3])

    rome_with_fap87 = rome_fap_df.assign(code_fap87=lambda d: d["code_fap341"].str[:3])

    # Priorité FAP-341 exacte
    candidats_fap341 = rome_with_fap87.merge(
        fap_pcs.drop(columns=["code_fap87"]),
        on="code_fap341",
        how="inner",
    )
    candidats_fap341["match_level"] = "FAP341"

    # Repli FAP-87 uniquement pour les ROME sans candidat FAP-341
    missing_romes = set(rome_fap_df["code_rome"]) - set(candidats_fap341["code_rome"])
    if missing_romes:
        candidats_fap87 = rome_with_fap87[rome_with_fap87["code_rome"].isin(missing_romes)].merge(
            fap_pcs.drop(columns=["code_fap341"]),
            on="code_fap87",
            how="inner",
        )
        candidats_fap87["match_level"] = "FAP87"
        all_candidates = pd.concat([candidats_fap341, candidats_fap87], ignore_index=True)
    else:
        all_candidates = candidats_fap341

    all_candidates = all_candidates.drop_duplicates(
        subset=["code_rome", "code_pcs2020"]
    ).reset_index(drop=True)

    logger.info(
        "✅ Candidats officiels construits : %d couples (ROME x PCS-2020) couvrant %d codes ROME.",
        len(all_candidates),
        all_candidates["code_rome"].nunique(),
    )
    return all_candidates


def _resolve_single_rome_candidates(
    candidates: pd.DataFrame,
    libelle_rome: str | None = None,
) -> dict[str, object]:
    """Résout le score OIT exact d'un code ROME par médiane + alignement qualification.

    Élimine le biais alphabétique `.first()` qui poussait ISCO 1420 (managers) devant
    les vendeurs et employés de rayon (ISCO 5223 / 9334).
    """
    working = candidates.copy()
    alignement_applique = False

    if libelle_rome:
        norm_title = normalize_french_text(libelle_rome)
        isco_major = working["isco_principal"].astype(str).str[0]

        if RE_QUALIF_OPERATIONAL.search(norm_title):
            non_managers = working[isco_major != "1"]
            if not non_managers.empty and len(non_managers) < len(working):
                working = non_managers
                alignement_applique = True
        elif RE_QUALIF_MANAGER.search(norm_title):
            managers_or_cadres = working[isco_major.isin({"1", "2", "3"})]
            if not managers_or_cadres.empty and len(managers_or_cadres) < len(working):
                working = managers_or_cadres
                alignement_applique = True

    # Médiane robuste aux valeurs extrêmes + sélection du code ISCO le plus proche de la médiane
    score_ilo_median = float(working["v_statique_pcs"].median())
    working = working.assign(
        _abs_diff=(working["v_statique_pcs"] - score_ilo_median).abs()
    ).sort_values(["_abs_diff", "code_pcs2020"], ascending=[True, True])
    ligne_representative = working.iloc[0]

    return {
        "code_fap_principal": str(ligne_representative["code_fap341"]),
        "code_isco_08_principal": str(ligne_representative["isco_principal"]),
        "libelle_isco_08_en": str(ligne_representative["isco_title_principal"]),
        "v_statique_ilo_exact": round(score_ilo_median, 4),
        "nb_pcs_candidates": int(len(candidates)),
        "nb_pcs_retenues": int(len(working)),
        "ecart_type_pcs": round(float(candidates["v_statique_pcs"].std(ddof=0)), 4),
        "alignement_qualif_applique": alignement_applique,
    }


def _count_pattern_hits(
    normalized_text: str,
    patterns: tuple[re.Pattern[str], ...],
) -> int:
    """Compte le nombre de motifs distincts détectés dans un texte normalisé."""
    return sum(1 for pat in patterns if pat.search(normalized_text))


def _compute_maison_nlp_by_rome(offers_df: pd.DataFrame) -> pd.DataFrame:
    """Calcule le Score IA NLP 100 % Lakehouse maison au grain `code_rome` (zéro Data Leakage)."""
    rows: list[dict[str, object]] = []
    for row in offers_df.itertuples(index=False):
        norm_text = normalize_french_text(f"{row.intitule or ''} {row.description_rgpd or ''}")
        nb_indices_cognitifs = _count_pattern_hits(norm_text, COGNITIVE_INFO_PATTERNS)
        nb_indices_terrain = _count_pattern_hits(norm_text, PHYSICAL_FIELD_PATTERNS)

        # Lissage de Laplace (+0.5 / +1.0) : un texte sans mot-clé reste neutre (0.50)
        ratio_cognitif = (nb_indices_cognitifs + 0.5) / (nb_indices_cognitifs + nb_indices_terrain + 1.0)
        bonus_ia = 0.10 if bool(row.mention_ia_flag) else 0.0
        score_ia_maison = float(np.clip(0.10 + 0.50 * ratio_cognitif + bonus_ia, 0.0, 1.0))

        score_sdss = float(row.sdss_nlp or 0.0)
        svi_maison_offre = score_ia_maison * (1.0 - ALPHA_SOFT_SHIELD * (score_sdss / (score_sdss + 1.0)))

        rows.append(
            {
                "code_rome": row.code_rome,
                "libelle_rome": row.libelle_rome,
                "grand_domaine": row.grand_domaine,
                "libelle_grand_domaine": row.libelle_grand_domaine,
                "offre_id": row.offre_id,
                "sdss_nlp": score_sdss,
                "nb_soft_total": float(row.nb_soft_total or 0.0),
                "nb_hard_total": float(row.nb_hard_total or 0.0),
                "mention_ia_flag": bool(row.mention_ia_flag),
                "n_info_nlp": nb_indices_cognitifs,
                "n_terrain_nlp": nb_indices_terrain,
                "ratio_cognitif_offre": ratio_cognitif,
                "v_maison_offre": score_ia_maison,
                "svi_maison_offre": svi_maison_offre,
            }
        )

    scored_offers = pd.DataFrame(rows)
    return (
        scored_offers.groupby("code_rome", as_index=False)
        .agg(
            libelle_rome=("libelle_rome", "first"),
            grand_domaine=("grand_domaine", "first"),
            libelle_grand_domaine=("libelle_grand_domaine", "first"),
            nb_offres_ft=("offre_id", "count"),
            sdss_nlp_moyen=("sdss_nlp", lambda s: round(float(s.mean()), 4)),
            sdss_nlp_median=("sdss_nlp", lambda s: round(float(s.median()), 4)),
            nb_soft_moyen=("nb_soft_total", lambda s: round(float(s.mean()), 2)),
            nb_hard_moyen=("nb_hard_total", lambda s: round(float(s.mean()), 2)),
            nb_taches_info_moyen=("n_info_nlp", lambda s: round(float(s.mean()), 2)),
            nb_taches_terrain_moyen=("n_terrain_nlp", lambda s: round(float(s.mean()), 2)),
            ratio_cognitif_moyen=("ratio_cognitif_offre", lambda s: round(float(s.mean()), 4)),
            taux_mention_ia_pct=("mention_ia_flag", lambda s: round(100.0 * float(s.mean()), 2)),
            v_maison_nlp=("v_maison_offre", lambda s: round(float(s.mean()), 4)),
            svi_maison_metier=("svi_maison_offre", lambda s: round(float(s.mean()), 4)),
        )
    )


def _classify_exposure_level(svi: float) -> str:
    """Traduit un score SVI dynamique dans [0, 1] en niveau lisible pour les fiches métiers Angular."""
    if svi >= 0.40:
        return "TRES_ELEVEE"
    if svi >= 0.28:
        return "ELEVEE"
    if svi >= 0.18:
        return "MODEREE"
    return "SANCTUAIRE"


def _run_cross_validation(mart_df: pd.DataFrame) -> pd.DataFrame:
    """Valide scientifiquement le Score Maison NLP face à la vérité terrain officielle OIT 2025.

    IMPORTANT : Compare `v_maison_nlp` vs `v_statique_ilo_metier` (SANS le SDSS commun)
    pour éviter toute corrélation artificielle !
    """
    now_iso = datetime.now(UTC).isoformat()
    tests_rows: list[dict[str, object]] = []

    for min_offers, suffix in ((MIN_OFFERS_FOR_RELIABLE_VALIDATION, "5PLUS"), (3, "3PLUS")):
        subset = mart_df[
            (mart_df["source_mapping"] == "DARES_INSEE_OIT_EXACT")
            & (mart_df["nb_offres_ft"] >= min_offers)
        ].dropna(subset=["v_maison_nlp", "v_statique_ilo_metier"])

        if (
            len(subset) < 5
            or subset["v_maison_nlp"].nunique() <= 1
            or subset["v_statique_ilo_metier"].nunique() <= 1
        ):
            continue

        rho_spearman, p_value_spearman = stats.spearmanr(subset["v_maison_nlp"], subset["v_statique_ilo_metier"])
        r_pearson, p_value_pearson = stats.pearsonr(subset["v_maison_nlp"], subset["v_statique_ilo_metier"])

        for metric_id, metric_name, stat_val, p_val in (
            (f"VAL_SPEARMAN_MAISON_VS_OIT_{suffix}", "Spearman (rho)", rho_spearman, p_value_spearman),
            (f"VAL_PEARSON_MAISON_VS_OIT_{suffix}", "Pearson (r)", r_pearson, p_value_pearson),
        ):
            significant = bool(p_val < ALPHA_SIGNIFICANCE and stat_val > 0)
            tests_rows.append(
                {
                    "test_id": metric_id,
                    "nom_test": metric_name,
                    "echantillon": f"DARES_INSEE_OIT_EXACT (nb_offres >= {min_offers})",
                    "n_metiers": int(len(subset)),
                    "statistique": round(float(stat_val), 4),
                    "p_value": float(f"{p_val:.6g}"),
                    "seuil_alpha": ALPHA_SIGNIFICANCE,
                    "validation_positive": significant,
                    "decision": "VALIDE_CONVERGENT_OIT" if significant else "NON_SIGNIFICATIF",
                    "computed_at_utc": now_iso,
                }
            )

    return pd.DataFrame(tests_rows)


def run_metiers_ia_scores(force_refresh: bool = False) -> dict[str, str]:
    """Exécute le pipeline Option C complet et écrit les résultats en Parquet sur OVH S3."""
    settings = get_settings()
    connexion_duckdb = create_s3_duckdb_connection()

    try:
        ilo_occ_df = connexion_duckdb.execute(
            f"SELECT * FROM read_parquet('{settings.s3_uri('bronze/ilo_genai/ilo_2025_isco08.parquet')}')"
        ).fetchdf()
        ilo_dom_df = connexion_duckdb.execute(
            f"SELECT grand_domaine, v_statique_ilo AS v_statique_domaine FROM read_parquet('{settings.s3_uri('silver/ref_ilo_rome_exposure.parquet')}')"
        ).fetchdf()

        # 1. Candidats officiels DARES + INSEE + OIT 2025
        rome_candidates_df = _build_rome_pcs_candidates(ilo_occ_df, force_refresh=force_refresh)

        # 2. Chargement de nos 2 250 vraies offres (intitule + description RGPD + SDSS NLP)
        logger.info("Chargement des descriptions RGPD & métriques NLP depuis OVH S3...")
        offers_df = connexion_duckdb.execute(
            f"""
            SELECT
                n.offre_id,
                n.code_rome,
                f.libelle_rome,
                n.grand_domaine,
                n.libelle_grand_domaine,
                s.intitule,
                s.description_rgpd,
                n.sdss_nlp,
                n.nb_soft_total,
                n.nb_hard_total,
                n.mention_ia_flag
            FROM read_parquet('{settings.s3_uri('silver/nlp_offres_skills.parquet')}') AS n
            LEFT JOIN read_parquet('{settings.s3_uri('silver/stg_ft_offres.parquet')}') AS s
                ON n.offre_id = s.offre_id
            LEFT JOIN read_parquet('{settings.s3_uri('gold/fact_offres_emploi.parquet')}') AS f
                ON n.offre_id = f.offre_id
            WHERE n.code_rome IS NOT NULL
            """
        ).fetchdf()

        # 3. Calcul du Score IA NLP 100 % Lakehouse maison par métier
        metiers_maison_df = _compute_maison_nlp_by_rome(offers_df)
        labels_by_rome = dict(
            zip(
                metiers_maison_df["code_rome"],
                metiers_maison_df["libelle_rome"],
                strict=True,
            )
        )

        # 4. Résolution officielle corrigée (médiane + alignement qualification par libellé ROME)
        resolved_rows: list[dict[str, object]] = []
        now_iso = datetime.now(UTC).isoformat()
        for code_rome, candidats_du_rome in rome_candidates_df.groupby("code_rome"):
            resultat_rome = _resolve_single_rome_candidates(
                candidats_du_rome, libelle_rome=labels_by_rome.get(str(code_rome))
            )
            resultat_rome["code_rome"] = str(code_rome)
            resultat_rome["_crosswalk_source"] = "DARES_FAP2021_INSEE_PCS2020_ILO2025_MEDIAN_ALIGNED"
            resultat_rome["_computed_at_utc"] = now_iso
            resolved_rows.append(resultat_rome)

        rome_exact_df = pd.DataFrame(resolved_rows).sort_values("code_rome").reset_index(drop=True)

        # 5. Fusion des 2 approches + Score Hybride transparent
        mart_df = (
            metiers_maison_df.merge(
                rome_exact_df[
                    [
                        "code_rome",
                        "code_fap_principal",
                        "code_isco_08_principal",
                        "libelle_isco_08_en",
                        "v_statique_ilo_exact",
                        "ecart_type_pcs",
                        "alignement_qualif_applique",
                    ]
                ],
                on="code_rome",
                how="left",
            )
            .merge(ilo_dom_df, on="grand_domaine", how="left")
        )

        is_exact = mart_df["v_statique_ilo_exact"].notna()
        mart_df["source_mapping"] = np.where(
            is_exact, "DARES_INSEE_OIT_EXACT", "FALLBACK_GRAND_DOMAINE"
        )
        mart_df["v_statique_ilo_metier"] = (
            mart_df["v_statique_ilo_exact"].fillna(mart_df["v_statique_domaine"]).round(4)
        )
        mart_df["svi_ilo_metier"] = (
            mart_df["v_statique_ilo_metier"]
            * (1.0 - ALPHA_SOFT_SHIELD * (mart_df["sdss_nlp_moyen"] / (mart_df["sdss_nlp_moyen"] + 1.0)))
        ).round(4)

        # Hybride : 70 % OIT exact / 30 % NLP maison (et 50/50 pour les nouveaux ROME 4.0 hors DARES)
        mart_df["v_hybride_metier"] = np.where(
            is_exact,
            0.70 * mart_df["v_statique_ilo_metier"] + 0.30 * mart_df["v_maison_nlp"],
            0.50 * mart_df["v_statique_ilo_metier"] + 0.50 * mart_df["v_maison_nlp"],
        ).round(4)
        mart_df["svi_hybride_metier"] = (
            mart_df["v_hybride_metier"]
            * (1.0 - ALPHA_SOFT_SHIELD * (mart_df["sdss_nlp_moyen"] / (mart_df["sdss_nlp_moyen"] + 1.0)))
        ).round(4)
        mart_df["niveau_exposition_ia"] = mart_df["svi_hybride_metier"].apply(_classify_exposure_level)
        mart_df["computed_at_utc"] = now_iso

        mart_df = (
            mart_df.drop(columns=["v_statique_ilo_exact", "v_statique_domaine"])
            .sort_values(["svi_hybride_metier", "nb_offres_ft"], ascending=[False, False])
            .reset_index(drop=True)
        )

        # 6. Validation croisée scientifique (Spearman & Pearson sans SDSS commun)
        validation_df = _run_cross_validation(mart_df)

        uris = {
            "silver_rome_exact": settings.s3_uri("silver/ref_rome_ilo_exact.parquet"),
            "gold_mart_metiers": settings.s3_uri("gold/mart_metiers_ia_scores.parquet"),
            "gold_validation_maison": settings.s3_uri("gold/validation_modele_maison.parquet"),
        }
        write_dataframe_to_s3_parquet(connexion_duckdb, rome_exact_df, uris["silver_rome_exact"])
        write_dataframe_to_s3_parquet(connexion_duckdb, mart_df, uris["gold_mart_metiers"])
        write_dataframe_to_s3_parquet(connexion_duckdb, validation_df, uris["gold_validation_maison"])
    finally:
        connexion_duckdb.close()

    n_aligned = int(mart_df["alignement_qualif_applique"].fillna(False).sum())
    n_exact_jobs = int((mart_df["source_mapping"] == "DARES_INSEE_OIT_EXACT").sum())
    offers_by_src: dict[str, int] = defaultdict(int)
    for src, cnt in zip(mart_df["source_mapping"], mart_df["nb_offres_ft"], strict=True):
        offers_by_src[str(src)] += int(cnt)
    pct_exact_offers = (
        100.0 * offers_by_src["DARES_INSEE_OIT_EXACT"] / max(1, int(mart_df["nb_offres_ft"].sum()))
    )

    logger.info(
        "🎯 Couverture DARES+INSEE corrigée : %d/%d métiers exacts (%.1f%% des offres) | %d métiers réalignés anti-1420.",
        n_exact_jobs,
        len(mart_df),
        pct_exact_offers,
        n_aligned,
    )
    if not validation_df.empty:
        logger.info(
            "🧪 Validation croisée Score NLP Maison vs OIT 2025 (sans SDSS commun) :\n%s",
            validation_df[["test_id", "n_metiers", "statistique", "p_value", "decision"]].to_string(index=False),
        )

    preview_cols = [
        "code_rome",
        "libelle_rome",
        "code_isco_08_principal",
        "nb_offres_ft",
        "v_statique_ilo_metier",
        "v_maison_nlp",
        "svi_hybride_metier",
    ]
    exact_reliable = mart_df[
        (mart_df["source_mapping"] == "DARES_INSEE_OIT_EXACT")
        & (mart_df["nb_offres_ft"] >= MIN_OFFERS_FOR_RELIABLE_VALIDATION)
    ]
    logger.info(
        "🔴 Top 10 métiers EXACTS les plus exposés (Hybride >= 5 offres) :\n%s",
        exact_reliable[preview_cols].head(10).to_string(index=False),
    )
    logger.info(
        "🔵 Top 10 métiers EXACTS les plus résilients / Sanctuaires (Hybride >= 5 offres) :\n%s",
        exact_reliable[preview_cols].tail(10).to_string(index=False),
    )
    return uris


if __name__ == "__main__":
    run_metiers_ia_scores()