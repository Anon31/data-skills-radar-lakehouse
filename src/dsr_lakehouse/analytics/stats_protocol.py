"""Protocole de Validation Statistique (SciPy), 4 Quadrants & Scores Régionaux Pondérés.

Confronte nos variables explicatives X (Exposition OIT 2025 + SDSS NLP France Travail)
à la réalité économique Y (Effectifs & Salaires URSSAF 2018-2026), et écrit sur OVH S3 :
  1. `s3://<S3_BUCKET>/gold/naf_ai_matrix_scored.parquet`   (Matrice Région x NA28i + 4 Quadrants)
  2. `s3://<S3_BUCKET>/gold/regional_ai_scores.parquet`     (13 régions + SVI pondéré anti-Simpson)
  3. `s3://<S3_BUCKET>/gold/stats_protocol_results.parquet` (Verdicts SciPy prêts pour le Data Lab)

Exécution :
    python -m dsr_lakehouse.analytics.stats_protocol
"""

from __future__ import annotations

from datetime import UTC, datetime

import numpy as np
import pandas as pd
from scipy import stats

from dsr_lakehouse.core.duckdb_client import (
    create_s3_duckdb_connection,
    write_dataframe_to_s3_parquet,
)
from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import get_settings

logger = get_logger(__name__)

ALPHA_SIGNIFICANCE = 0.05
ALPHA_SOFT_SHIELD = 0.5


def _build_result(
    test_id: str,
    family: str,
    test_name: str,
    hypothesis_h0: str,
    n_obs: int,
    statistic: float,
    p_value: float,
    interpretation_reject: str,
    interpretation_keep: str,
) -> dict[str, object]:
    """Formate uniformément un résultat statistique SciPy pour le Data Mart Gold."""
    rejected = bool(p_value < ALPHA_SIGNIFICANCE)
    return {
        "test_id": test_id,
        "famille_test": family,
        "nom_test": test_name,
        "hypothese_h0": hypothesis_h0,
        "n_observations": int(n_obs),
        "statistique": round(float(statistic), 4),
        "p_value": float(f"{p_value:.6g}"),
        "seuil_alpha": ALPHA_SIGNIFICANCE,
        "decision": "REJET_H0_SIGNIFICATIF" if rejected else "NON_REJET_H0",
        "est_significatif": rejected,
        "interpretation": interpretation_reject if rejected else interpretation_keep,
        "computed_at_utc": datetime.now(UTC).isoformat(),
    }


def _classify_quadrant(row: pd.Series, v_threshold: float) -> str:
    """Classe une cellule (Région x NA28i) dans l'un des 4 Quadrants stratégiques."""
    high_ai = float(row["v_statique_ilo"]) >= v_threshold
    delta_emp = row["delta_effectifs_yoy_pct"]
    if pd.isna(delta_emp):
        return "NON_CLASSE"
    growing = float(delta_emp) >= 0.0

    if high_ai and growing:
        return "PIVOT_REUSSI"
    if high_ai and not growing:
        return "DESTRUCTION_CRITIQUE"
    if not high_ai and not growing:
        return "TENSION_SILENCIEUSE"
    return "SANCTUAIRE_HUMAIN"


def _run_normality_tests(
    matrix_df: pd.DataFrame,
    nlp_df: pd.DataFrame,
) -> list[dict[str, object]]:
    """Étape 1 : Tests de normalité (Shapiro-Wilk & D'Agostino-Pearson)."""
    results: list[dict[str, object]] = []

    yoy_series = matrix_df["delta_effectifs_yoy_pct"].dropna()
    stat_shapiro, p_value_shapiro = stats.shapiro(yoy_series)
    results.append(
        _build_result(
            test_id="NORM_01_SHAPIRO_URSSAF_YOY",
            family="NORMALITE",
            test_name="Shapiro-Wilk",
            hypothesis_h0="La variation annuelle des effectifs URSSAF (YoY %) suit une loi normale.",
            n_obs=len(yoy_series),
            statistic=stat_shapiro,
            p_value=p_value_shapiro,
            interpretation_reject="Distribution non normale -> recours justifié aux tests non-paramétriques (Spearman / Mann-Whitney / Kruskal-Wallis).",
            interpretation_keep="Distribution compatible avec la normalité.",
        )
    )

    sdss_series = nlp_df["sdss_nlp"].dropna()
    stat_dagostino, p_value_dagostino = stats.normaltest(sdss_series)
    results.append(
        _build_result(
            test_id="NORM_02_DAGOSTINO_SDSS",
            family="NORMALITE",
            test_name="D'Agostino-Pearson (K2)",
            hypothesis_h0="Le score de densité Soft Skills (SDSS NLP) suit une loi normale.",
            n_obs=len(sdss_series),
            statistic=stat_dagostino,
            p_value=p_value_dagostino,
            interpretation_reject="SDSS asymétrique (non normal) -> médiane et tests non-paramétriques privilégiés.",
            interpretation_keep="SDSS compatible avec la normalité.",
        )
    )
    return results


def _run_correlation_tests(matrix_df: pd.DataFrame) -> list[dict[str, object]]:
    """Étape 2 : Corrélations Spearman (principale) & Pearson (comparaison) entre X et Y."""
    results: list[dict[str, object]] = []

    # Agrégation nationale par secteur NA28i (28 secteurs indépendants, pondérés par effectifs)
    sector_df = (
        matrix_df.dropna(subset=["v_statique_ilo", "delta_effectifs_yoy_pct"])
        .groupby("code_na28i", as_index=False)
        .agg(
            v_statique_ilo=("v_statique_ilo", "first"),
            sdss_nlp_moyen=("sdss_nlp_moyen", "mean"),
            svi_dynamique=("svi_dynamique", "mean"),
            delta_effectifs_yoy_pct=("delta_effectifs_yoy_pct", "mean"),
            delta_smpt_yoy_pct=("delta_smpt_yoy_pct", "mean"),
        )
    )

    # H1a : Exposition OIT 2025 vs Évolution annuelle effectifs URSSAF (364 cellules Région x NA28i)
    valid_xy = matrix_df.dropna(subset=["svi_dynamique", "delta_effectifs_yoy_pct"])
    rho_svi_effectifs, p_value_svi_effectifs = stats.spearmanr(
        valid_xy["svi_dynamique"], valid_xy["delta_effectifs_yoy_pct"]
    )
    results.append(
        _build_result(
            test_id="CORR_01_SPEARMAN_SVI_YOY",
            family="CORRELATION",
            test_name="Spearman (rho)",
            hypothesis_h0="Aucune corrélation monotone entre SVI dynamique et variation annuelle d'effectifs URSSAF.",
            n_obs=len(valid_xy),
            statistic=rho_svi_effectifs,
            p_value=p_value_svi_effectifs,
            interpretation_reject=f"Corrélation monotone significative détectée (rho={rho_svi_effectifs:+.3f}) entre SVI dynamique et croissance de l'emploi.",
            interpretation_keep=f"Pas de corrélation monotone globale significative (rho={rho_svi_effectifs:+.3f}) : l'impact est hétérogène selon les secteurs.",
        )
    )

    # H1b : Exposition OIT 2025 vs Évolution du salaire moyen (SMPT YoY)
    valid_smpt = matrix_df.dropna(subset=["v_statique_ilo", "delta_smpt_yoy_pct"])
    rho_ilo_smpt, p_value_ilo_smpt = stats.spearmanr(
        valid_smpt["v_statique_ilo"], valid_smpt["delta_smpt_yoy_pct"]
    )
    results.append(
        _build_result(
            test_id="CORR_02_SPEARMAN_ILO_SMPT",
            family="CORRELATION",
            test_name="Spearman (rho)",
            hypothesis_h0="Aucune corrélation monotone entre exposition IA (OIT 2025) et évolution du SMPT URSSAF.",
            n_obs=len(valid_smpt),
            statistic=rho_ilo_smpt,
            p_value=p_value_ilo_smpt,
            interpretation_reject=f"Lien significatif (rho={rho_ilo_smpt:+.3f}) entre exposition IA et évolution du salaire moyen par tête.",
            interpretation_keep=f"Aucune corrélation significative entre exposition IA et évolution du SMPT (rho={rho_ilo_smpt:+.3f}).",
        )
    )

    # H1c : Corrélation de Pearson (pour comparaison méthodologique sur les 28 secteurs)
    valid_sec = sector_df.dropna(subset=["v_statique_ilo", "sdss_nlp_moyen"])
    r_pearson, p_pearson = stats.pearsonr(valid_sec["v_statique_ilo"], valid_sec["sdss_nlp_moyen"])
    results.append(
        _build_result(
            test_id="CORR_03_PEARSON_ILO_SDSS_SECTEUR",
            family="CORRELATION",
            test_name="Pearson (r)",
            hypothesis_h0="Aucune corrélation linéaire entre exposition OIT et densité Soft Skills (SDSS) au niveau des 28 secteurs.",
            n_obs=len(valid_sec),
            statistic=r_pearson,
            p_value=p_pearson,
            interpretation_reject=f"Lien linéaire significatif (r={r_pearson:+.3f}) entre exposition IA sectorielle et exigence en Soft Skills.",
            interpretation_keep=f"Pas de corrélation linéaire simple au niveau agrégé des 28 secteurs (r={r_pearson:+.3f}).",
        )
    )
    return results


def _run_group_comparison_tests(
    nlp_df: pd.DataFrame,
    matrix_df: pd.DataFrame,
    urssaf_hist_df: pd.DataFrame,
    v_median_offers: float,
    v_median_sectors: float,
) -> list[dict[str, object]]:
    """Étapes 3 & 4 : Mann-Whitney U (2 groupes) et Kruskal-Wallis H (multi-groupes)."""
    results: list[dict[str, object]] = []

    # Mann-Whitney 1 : SDSS NLP (Offres Haute vs Basse exposition IA OIT)
    high_sdss = nlp_df.loc[nlp_df["v_statique_ilo_rome"] >= v_median_offers, "sdss_nlp"].dropna()
    low_sdss = nlp_df.loc[nlp_df["v_statique_ilo_rome"] < v_median_offers, "sdss_nlp"].dropna()
    stat_u_sdss, p_value_u_sdss = stats.mannwhitneyu(high_sdss, low_sdss, alternative="two-sided")
    results.append(
        _build_result(
            test_id="MWU_01_SDSS_HIGH_VS_LOW_AI",
            family="COMPARAISON_2_GROUPES",
            test_name="Mann-Whitney U",
            hypothesis_h0="Le SDSS NLP est identique entre les offres fortement et faiblement exposées à l'IA.",
            n_obs=len(high_sdss) + len(low_sdss),
            statistic=stat_u_sdss,
            p_value=p_value_u_sdss,
            interpretation_reject=(
                f"Différence significative de SDSS : médiane Haute IA = {high_sdss.median():.2f} "
                f"vs Basse IA = {low_sdss.median():.2f}."
            ),
            interpretation_keep="Pas de différence significative de densité Soft Skills entre les deux groupes d'offres.",
        )
    )

    # Mann-Whitney 2 : Croissance URSSAF ère GenAI (2023-2026) — Secteurs Haute vs Basse exposition OIT
    post_genai = urssaf_hist_df[urssaf_hist_df["annee"] >= 2023].dropna(
        subset=["v_statique_ilo", "delta_effectifs_yoy_pct"]
    )
    high_yoy = post_genai.loc[post_genai["v_statique_ilo"] >= v_median_sectors, "delta_effectifs_yoy_pct"]
    low_yoy = post_genai.loc[post_genai["v_statique_ilo"] < v_median_sectors, "delta_effectifs_yoy_pct"]
    stat_u_croissance, p_value_u_croissance = stats.mannwhitneyu(high_yoy, low_yoy, alternative="two-sided")
    results.append(
        _build_result(
            test_id="MWU_02_URSSAF_2023_2026_HIGH_VS_LOW_AI",
            family="COMPARAISON_2_GROUPES",
            test_name="Mann-Whitney U",
            hypothesis_h0="Sur 2023-2026 (ère GenAI), la croissance URSSAF YoY est identique entre secteurs fortement et faiblement exposés.",
            n_obs=len(high_yoy) + len(low_yoy),
            statistic=stat_u_croissance,
            p_value=p_value_u_croissance,
            interpretation_reject=(
                f"Divergence économique significative (2023-2026) : médiane Haute IA = {high_yoy.median():+.2f}% "
                f"vs Basse IA = {low_yoy.median():+.2f}%."
            ),
            interpretation_keep="Pas de divergence globale significative sur 2023-2026 entre secteurs hauts et bas.",
        )
    )

    # Kruskal-Wallis 1 : SDSS NLP entre les 14 Grands Domaines ROME
    rome_groups = [
        groupe_df["sdss_nlp"].dropna().to_numpy()
        for _, groupe_df in nlp_df.groupby("grand_domaine")
        if len(groupe_df["sdss_nlp"].dropna()) >= 5
    ]
    stat_h_rome, p_value_h_rome = stats.kruskal(*rome_groups)
    results.append(
        _build_result(
            test_id="KW_01_SDSS_PAR_DOMAINE_ROME",
            family="COMPARAISON_MULTI_GROUPES",
            test_name="Kruskal-Wallis H",
            hypothesis_h0="La distribution du SDSS NLP est identique dans les 14 grands domaines ROME.",
            n_obs=sum(len(valeurs_groupe) for valeurs_groupe in rome_groups),
            statistic=stat_h_rome,
            p_value=p_value_h_rome,
            interpretation_reject="Forte hétérogénéité significative du Bouclier Soft Skills (SDSS) entre les 14 domaines ROME.",
            interpretation_keep="Distribution homogène du SDSS entre domaines ROME.",
        )
    )

    # Kruskal-Wallis 2 : Croissance URSSAF YoY entre les 13 Régions métropolitaines
    reg_groups = [
        groupe_df["delta_effectifs_yoy_pct"].dropna().to_numpy()
        for _, groupe_df in matrix_df.groupby("code_region")
        if len(groupe_df["delta_effectifs_yoy_pct"].dropna()) >= 5
    ]
    stat_h_regions, p_value_h_regions = stats.kruskal(*reg_groups)
    results.append(
        _build_result(
            test_id="KW_02_URSSAF_YOY_PAR_REGION",
            family="COMPARAISON_MULTI_GROUPES",
            test_name="Kruskal-Wallis H",
            hypothesis_h0="La variation annuelle d'effectifs URSSAF est homogène entre les 13 régions métropolitaines.",
            n_obs=sum(len(valeurs_groupe) for valeurs_groupe in reg_groups),
            statistic=stat_h_regions,
            p_value=p_value_h_regions,
            interpretation_reject="Disparités régionales statistiquement significatives sur la dynamique de l'emploi salarié.",
            interpretation_keep="Dynamique sectorielle relativement homogène entre les 13 régions sur le dernier trimestre.",
        )
    )
    return results


def _run_chi2_tests(
    nlp_df: pd.DataFrame,
    v_median_offers: float,
) -> list[dict[str, object]]:
    """Étape 5 : Test d'indépendance du Chi-2 sur variables catégorielles."""
    df = nlp_df.copy()
    df["expo_ia_groupe"] = np.where(
        df["v_statique_ilo_rome"] >= v_median_offers,
        "HAUTE_EXPO_OIT",
        "BASSE_EXPO_OIT",
    )
    contingency = pd.crosstab(df["expo_ia_groupe"], df["mention_ia_flag"])
    chi2_stat, p_chi2, _, _ = stats.chi2_contingency(contingency)

    return [
        _build_result(
            test_id="CHI2_01_MENTION_IA_VS_EXPO_OIT",
            family="INDEPENDANCE_CATEGORIELLE",
            test_name="Chi-2 de Pearson (chi2)",
            hypothesis_h0="La mention explicite d'outils IA dans une offre est indépendante du niveau d'exposition théorique OIT.",
            n_obs=len(df),
            statistic=chi2_stat,
            p_value=p_chi2,
            interpretation_reject="Dépendance significative : les signaux IA dans les offres se concentrent fortement dans les métiers exposés OIT.",
            interpretation_keep="Pas de dépendance significative détectée entre mention IA textuelle et niveau d'exposition OIT.",
        )
    ]


def run_stats_protocol() -> dict[str, str]:
    """Assemble la matrice enrichie, calcule les scores régionaux pondérés et exécute SciPy."""
    settings = get_settings()
    connexion_duckdb = create_s3_duckdb_connection()

    try:
        nlp_df = connexion_duckdb.execute(
            f"SELECT * FROM read_parquet('{settings.s3_uri('silver/nlp_offres_skills.parquet')}')"
        ).fetchdf()
        ilo_na28i_df = connexion_duckdb.execute(
            f"SELECT * FROM read_parquet('{settings.s3_uri('silver/ref_ilo_na28i_exposure.parquet')}')"
        ).fetchdf()
        matrix_base_df = connexion_duckdb.execute(
            f"SELECT * FROM read_parquet('{settings.s3_uri('gold/naf_ai_matrix.parquet')}')"
        ).fetchdf()
        reg_base_df = connexion_duckdb.execute(
            f"SELECT * FROM read_parquet('{settings.s3_uri('gold/regional_employment.parquet')}')"
        ).fetchdf()
        urssaf_hist_df = connexion_duckdb.execute(
            f"""
            SELECT u.code_region, u.code_na28i, u.annee, u.trimestre, u.delta_effectifs_yoy_pct, ilo.v_statique_ilo
            FROM read_parquet('{settings.s3_uri('gold/fact_urssaf_regional.parquet')}') AS u
            LEFT JOIN read_parquet('{settings.s3_uri('silver/ref_ilo_na28i_exposure.parquet')}') AS ilo
                ON u.code_na28i = ilo.code_na28i
            WHERE u.est_metropole = TRUE
            """
        ).fetchdf()

        # Agrégation NLP au grain Région x NA28i (hors intérim) + repli national secteur si peu d'offres locales
        offres_metro_valides_df = nlp_df[
            (nlp_df["est_metropole"]) & (~nlp_df["is_interim"]) & (nlp_df["code_na28i"].notna())
        ]
        nlp_par_region_secteur_df = (
            offres_metro_valides_df.groupby(["code_region", "code_na28i"], as_index=False)
            .agg(
                nb_offres_nlp=("offre_id", "count"),
                sdss_nlp_local=("sdss_nlp", "mean"),
                taux_mention_ia_local_pct=("mention_ia_flag", lambda s: round(100.0 * s.mean(), 2)),
            )
        )
        nlp_par_secteur_national_df = (
            offres_metro_valides_df.groupby("code_na28i", as_index=False)
            .agg(
                sdss_nlp_national=("sdss_nlp", "mean"),
                taux_mention_ia_nat_pct=("mention_ia_flag", lambda s: round(100.0 * s.mean(), 2)),
            )
        )

        # Construction de la Matrice Scorée (`gold/naf_ai_matrix_scored.parquet`)
        matrix_df = (
            matrix_base_df.merge(
                ilo_na28i_df[["code_na28i", "nb_metiers_isco_08", "v_statique_ilo"]],
                on="code_na28i",
                how="left",
            )
            .merge(nlp_par_region_secteur_df, on=["code_region", "code_na28i"], how="left")
            .merge(nlp_par_secteur_national_df, on="code_na28i", how="left")
        )

        global_sdss_mean = float(nlp_df["sdss_nlp"].mean())
        matrix_df["nb_offres_nlp"] = matrix_df["nb_offres_nlp"].fillna(0).astype(int)
        matrix_df["sdss_nlp_moyen"] = (
            matrix_df["sdss_nlp_local"]
            .fillna(matrix_df["sdss_nlp_national"])
            .fillna(global_sdss_mean)
            .round(4)
        )
        matrix_df["taux_mention_ia_pct"] = (
            matrix_df["taux_mention_ia_local_pct"]
            .fillna(matrix_df["taux_mention_ia_nat_pct"])
            .fillna(0.0)
            .round(2)
        )
        matrix_df["svi_dynamique"] = (
            matrix_df["v_statique_ilo"]
            * (1.0 - ALPHA_SOFT_SHIELD * (matrix_df["sdss_nlp_moyen"] / (matrix_df["sdss_nlp_moyen"] + 1.0)))
        ).round(4)

        v_median_sectors = float(ilo_na28i_df["v_statique_ilo"].median())
        v_median_offers = float(nlp_df["v_statique_ilo_rome"].median())
        matrix_df["quadrant_ia"] = matrix_df.apply(
            lambda r: _classify_quadrant(r, v_median_sectors),
            axis=1,
        )
        matrix_df = matrix_df.drop(
            columns=["sdss_nlp_local", "sdss_nlp_national", "taux_mention_ia_local_pct", "taux_mention_ia_nat_pct"]
        )

        # Pondération Régionale Anti-Paradoxe de Simpson (`gold/regional_ai_scores.parquet`)
        weighted_parts = matrix_df.dropna(subset=["effectifs_salaries_cvs", "svi_dynamique"]).copy()
        weighted_parts["svi_x_emp"] = weighted_parts["svi_dynamique"] * weighted_parts["effectifs_salaries_cvs"]
        weighted_parts["vstat_x_emp"] = weighted_parts["v_statique_ilo"] * weighted_parts["effectifs_salaries_cvs"]
        weighted_parts["sdss_x_emp"] = weighted_parts["sdss_nlp_moyen"] * weighted_parts["effectifs_salaries_cvs"]

        reg_scores = (
            weighted_parts.groupby("code_region", as_index=False)
            .agg(
                emp_sum=("effectifs_salaries_cvs", "sum"),
                svi_num=("svi_x_emp", "sum"),
                vstat_num=("vstat_x_emp", "sum"),
                sdss_num=("sdss_x_emp", "sum"),
                nb_secteurs_destruction=("quadrant_ia", lambda s: int((s == "DESTRUCTION_CRITIQUE").sum())),
                nb_secteurs_pivot=("quadrant_ia", lambda s: int((s == "PIVOT_REUSSI").sum())),
            )
        )
        reg_scores["v_statique_pondere"] = (reg_scores["vstat_num"] / reg_scores["emp_sum"]).round(4)
        reg_scores["svi_pondere"] = (reg_scores["svi_num"] / reg_scores["emp_sum"]).round(4)
        reg_scores["sdss_pondere"] = (reg_scores["sdss_num"] / reg_scores["emp_sum"]).round(4)

        reg_nlp = (
            nlp_df[nlp_df["est_metropole"]]
            .groupby("code_region", as_index=False)
            .agg(
                sdss_nlp_offres_moyen=("sdss_nlp", lambda s: round(float(s.mean()), 4)),
                taux_mention_ia_offres_pct=("mention_ia_flag", lambda s: round(100.0 * float(s.mean()), 2)),
            )
        )

        regional_final_df = (
            reg_base_df.merge(
                reg_scores[
                    [
                        "code_region",
                        "v_statique_pondere",
                        "svi_pondere",
                        "sdss_pondere",
                        "nb_secteurs_destruction",
                        "nb_secteurs_pivot",
                    ]
                ],
                on="code_region",
                how="left",
            )
            .merge(reg_nlp, on="code_region", how="left")
            .sort_values("svi_pondere", ascending=False)
            .reset_index(drop=True)
        )

        # Exécution des 5 familles de tests SciPy
        all_tests = [
            *_run_normality_tests(matrix_df, nlp_df),
            *_run_correlation_tests(matrix_df),
            *_run_group_comparison_tests(
                nlp_df, matrix_df, urssaf_hist_df, v_median_offers, v_median_sectors
            ),
            *_run_chi2_tests(nlp_df, v_median_offers),
        ]
        stats_df = pd.DataFrame(all_tests)

        uris = {
            "gold_matrix_scored": settings.s3_uri("gold/naf_ai_matrix_scored.parquet"),
            "gold_regional_ai": settings.s3_uri("gold/regional_ai_scores.parquet"),
            "gold_stats_results": settings.s3_uri("gold/stats_protocol_results.parquet"),
        }
        write_dataframe_to_s3_parquet(connexion_duckdb, matrix_df, uris["gold_matrix_scored"])
        write_dataframe_to_s3_parquet(connexion_duckdb, regional_final_df, uris["gold_regional_ai"])
        write_dataframe_to_s3_parquet(connexion_duckdb, stats_df, uris["gold_stats_results"])
    finally:
        connexion_duckdb.close()

    logger.info("🎯 Répartition des 4 Quadrants (364 cellules Région x NA28i) :\n%s", matrix_df["quadrant_ia"].value_counts().to_string())
    logger.info(
        "🗺️ Classement des 13 Régions par SVI pondéré (anti-Paradoxe de Simpson) :\n%s",
        regional_final_df[
            ["code_region", "nom_region", "v_statique_pondere", "svi_pondere", "delta_effectifs_yoy_pct", "taux_mention_ia_offres_pct"]
        ].to_string(index=False),
    )
    logger.info(
        "📊 Synthèse du Protocole Statistique SciPy (%d tests exécutés) :\n%s",
        len(stats_df),
        stats_df[["test_id", "nom_test", "n_observations", "statistique", "p_value", "decision"]].to_string(index=False),
    )
    return uris


if __name__ == "__main__":
    run_stats_protocol()