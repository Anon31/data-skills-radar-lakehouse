"""Ingestion Bronze & Agrégation Officielle — Indice OIT / ILO 2025 (ISCO-08).

Source académique officielle (ONU / Organisation Internationale du Travail) :
  Gmyrek, P. et al. (2025) — "Generative AI and Jobs: A Refined Global Index
  of Occupational Exposure" (ILO Working Paper 140).
  Fichier public : 427 métiers ISCO-08 (4 chiffres), 3 265 tâches, scores dans [0, 1].

Ce script :
  1. Télécharge le classeur Excel officiel (avec cache local dans `data/raw/ilo/`).
  2. Dédoublonne au grain métier ISCO-08 (427 lignes) et archive en Bronze Parquet :
     `s3://<S3_BUCKET>/bronze/ilo_genai/ilo_2025_isco08.parquet`
  3. Calcule mathématiquement les scores d'exposition par Grand Domaine ROME (`A`..`N`)
     et par Secteur URSSAF (`NA28i`) via la passerelle officielle ISCO-08 (2 chiffres),
     sans aucun chiffre inventé à la main :
     - `s3://<S3_BUCKET>/silver/ref_ilo_rome_exposure.parquet`
     - `s3://<S3_BUCKET>/silver/ref_ilo_na28i_exposure.parquet`

Exécution :
    python -m dsr_lakehouse.ingestion.ilo_ai_exposure
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import requests

from dsr_lakehouse.core.duckdb_client import (
    create_s3_duckdb_connection,
    write_dataframe_to_s3_parquet,
)
from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import PROJECT_ROOT, get_settings

logger = get_logger(__name__)

ILO_WP140_RAW_URL = (
    "https://raw.githubusercontent.com/pgmyrek/2025_GenAI_scores_ISCO08/main/"
    "Final_Scores_ISCO08_Gmyrek_et_al_2025.xlsx"
)
LOCAL_CACHE_PATH = PROJECT_ROOT / "data" / "raw" / "ilo" / "ilo_2025_isco08.xlsx"

# Passerelle structurelle auditable : 14 Grands Domaines ROME -> groupes ISCO-08 (2 chiffres)
ROME_TO_ISCO2: dict[str, tuple[str, ...]] = {
    "A": ("61", "62", "63", "92"),
    "B": ("73",),
    "C": ("24", "33", "42", "43"),
    "D": ("14", "52", "95"),
    "E": ("26", "34"),
    "F": ("71", "93"),
    "G": ("14", "51", "94"),
    "H": ("72", "75", "81", "82"),
    "I": ("72", "74"),
    "J": ("22", "32", "53"),
    "K": ("23", "51", "53", "54", "91", "96"),
    "L": ("26", "34"),
    "M": ("11", "12", "21", "24", "25", "31", "33", "35", "41", "43", "44"),
    "N": ("83", "93"),
}

# Passerelle structurelle auditable : 28 Secteurs URSSAF NA28i -> groupes ISCO-08 (2 chiffres)
NA28I_TO_ISCO2: dict[str, tuple[str, ...]] = {
    "BZ": ("81", "93"),
    "CA": ("75", "81"),
    "CB": ("75", "81"),
    "CC": ("73", "75", "81"),
    "CD-CE-CF": ("21", "31", "81"),
    "CG": ("81", "82"),
    "CH": ("72", "81"),
    "CI-CJ": ("21", "31", "74", "82"),
    "CK-CL": ("21", "72", "82"),
    "CM": ("72", "73", "75"),
    "DZ-EZ": ("21", "31", "74", "96"),
    "FZ": ("71", "74", "93"),
    "GZ": ("14", "52", "72"),
    "HZ": ("43", "83", "93"),
    "IZ": ("14", "51", "94"),
    "JA-JB-JC": ("25", "26", "35"),
    "KZ": ("24", "33", "42", "43"),
    "LZ": ("33", "42"),
    "MA": ("12", "21", "24", "26", "31", "33"),
    "MB-MC": ("21", "24", "26", "31"),
    "NZa": ("41", "81", "93"),
    "NZb": ("41", "42", "54", "91"),
    "OZ": ("11", "24", "33", "41", "54"),
    "PZ": ("23",),
    "QA": ("22", "32"),
    "QB": ("26", "34", "53"),
    "RZ": ("26", "34", "51"),
    "SZ": ("51", "74", "91"),
}


def _download_ilo_excel(force_refresh: bool = False) -> Path:
    """Télécharge le fichier Excel officiel ILO WP140 (avec cache local sous `data/raw/ilo/`)."""
    if LOCAL_CACHE_PATH.exists() and not force_refresh:
        logger.info("Utilisation du cache local OIT 2025 : %s", LOCAL_CACHE_PATH.name)
        return LOCAL_CACHE_PATH

    LOCAL_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Téléchargement du jeu de données officiel OIT / ILO 2025...")
    resp = requests.get(ILO_WP140_RAW_URL, timeout=30)
    resp.raise_for_status()
    LOCAL_CACHE_PATH.write_bytes(resp.content)
    logger.info("Fichier OIT 2025 téléchargé (%.1f Ko).", len(resp.content) / 1024)
    return LOCAL_CACHE_PATH


def _load_ilo_occupations(excel_path: Path) -> pd.DataFrame:
    """Lit le classeur OIT 2025 et renvoie les 427 métiers uniques ISCO-08 propres."""
    raw_df = pd.read_excel(excel_path)
    raw_df.columns = [str(c).strip() for c in raw_df.columns]

    required = {"ISCO_08", "Title", "mean_score_2025"}
    missing = required - set(raw_df.columns)
    if missing:
        raise ValueError(f"Colonnes OIT attendues absentes : {missing} (trouvées : {list(raw_df.columns)})")

    df = raw_df.copy()
    # Protège les zéros initiaux éventuels (ex: '0110') lors de la lecture Excel
    df["isco_08_4d"] = (
        df["ISCO_08"]
        .astype(str)
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
        .str.zfill(4)
    )
    df["isco_08_2d"] = df["isco_08_4d"].str[:2]
    df["isco_08_1d"] = df["isco_08_4d"].str[:1]

    cols_to_keep = [
        c
        for c in (
            "isco_08_4d",
            "isco_08_2d",
            "isco_08_1d",
            "Title",
            "mean_score_2025",
            "SD_2025",
            "mean_score_2023",
            "potential25",
        )
        if c in df.columns
    ]

    occ_df = (
        df[cols_to_keep]
        .dropna(subset=["mean_score_2025"])
        .drop_duplicates(subset=["isco_08_4d"])
        .rename(
            columns={
                "Title": "isco_title_en",
                "mean_score_2025": "v_statique_ilo_2025",
                "SD_2025": "sd_ilo_2025",
                "mean_score_2023": "v_statique_ilo_2023",
                "potential25": "ilo_potential_2025",
            }
        )
        .reset_index(drop=True)
    )
    occ_df["_source"] = "ilo_wp140_gmyrek_2025"
    occ_df["_ingested_at"] = datetime.now(UTC).isoformat()
    return occ_df


def _aggregate_by_crosswalk(
    occ_df: pd.DataFrame,
    crosswalk: dict[str, tuple[str, ...]],
    key_col: str,
) -> pd.DataFrame:
    """Agrège les scores OIT réels (moyenne, médiane, écart-type, n métiers) via une passerelle ISCO-2d."""
    rows: list[dict[str, object]] = []
    for target_code, isco2_codes in crosswalk.items():
        subset = occ_df[occ_df["isco_08_2d"].isin(isco2_codes)]
        if subset.empty:
            continue
        rows.append(
            {
                key_col: target_code,
                "isco_2d_groups": ",".join(isco2_codes),
                "nb_metiers_isco_08": int(len(subset)),
                "v_statique_ilo": round(float(subset["v_statique_ilo_2025"].mean()), 4),
                "v_statique_ilo_median": round(float(subset["v_statique_ilo_2025"].median()), 4),
                "v_statique_ilo_std": round(float(subset["v_statique_ilo_2025"].std(ddof=0)), 4),
            }
        )
    return pd.DataFrame(rows).sort_values("v_statique_ilo", ascending=False).reset_index(drop=True)


def run_ilo_ingestion(force_refresh: bool = False) -> dict[str, str]:
    """Télécharge l'indice OIT 2025, archive en Bronze et produit les tables de référence Silver."""
    settings = get_settings()
    excel_path = _download_ilo_excel(force_refresh=force_refresh)
    occ_df = _load_ilo_occupations(excel_path)

    rome_df = _aggregate_by_crosswalk(occ_df, ROME_TO_ISCO2, "grand_domaine")
    na28i_df = _aggregate_by_crosswalk(occ_df, NA28I_TO_ISCO2, "code_na28i")

    uris = {
        "bronze_ilo": settings.s3_uri("bronze/ilo_genai/ilo_2025_isco08.parquet"),
        "silver_rome": settings.s3_uri("silver/ref_ilo_rome_exposure.parquet"),
        "silver_na28i": settings.s3_uri("silver/ref_ilo_na28i_exposure.parquet"),
    }

    con = create_s3_duckdb_connection()
    try:
        write_dataframe_to_s3_parquet(con, occ_df, uris["bronze_ilo"])
        write_dataframe_to_s3_parquet(con, rome_df, uris["silver_rome"])
        write_dataframe_to_s3_parquet(con, na28i_df, uris["silver_na28i"])
    finally:
        con.close()

    logger.info(
        "✅ OIT / ILO 2025 archivé : %d métiers ISCO-08 | %d domaines ROME | %d secteurs NA28i.",
        len(occ_df),
        len(rome_df),
        len(na28i_df),
    )
    logger.info(
        "Top 5 secteurs NA28i les plus exposés (OIT 2025) :\n%s",
        na28i_df[["code_na28i", "nb_metiers_isco_08", "v_statique_ilo"]].head(5).to_string(index=False),
    )
    logger.info(
        "Top 5 secteurs NA28i les moins exposés / Sanctuaires (OIT 2025) :\n%s",
        na28i_df[["code_na28i", "nb_metiers_isco_08", "v_statique_ilo"]].tail(5).to_string(index=False),
    )
    return uris


if __name__ == "__main__":
    run_ilo_ingestion()