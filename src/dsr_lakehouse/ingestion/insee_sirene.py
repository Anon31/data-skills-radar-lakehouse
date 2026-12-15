"""Pipeline d'ingestion Batch Frugal (Couche Bronze) — INSEE SIRENE Stock Parquet.

Objectif & Optimisation FinOps / RAM (BC05) :
Le stock brut INSEE (`data/raw/sirene/*.parquet`) pèse ~2,13 Go (~44,5 millions de lignes,
~50 colonnes) incluant tous les établissements fermés depuis 1973.
Plutôt que de charger ce fichier en RAM avec Pandas ou d'uploader 2,13 Go bruts sur S3,
ce script utilise le moteur vectorisé DuckDB (`httpfs`) pour :
  1. Appliquer le `Predicate Pushdown` (`etatAdministratifEtablissement = 'A'` : actifs uniquement).
  2. Appliquer le `Column Pruning` (uniquement les colonnes utiles au croisement NAF / Territoire).
  3. Écrire directement le résultat compressé en `Parquet ZSTD` dans :
     `s3://<S3_BUCKET>/bronze/sirene/date=YYYY-MM-DD/sirene_etablissements_actifs.parquet`

Exécution :
    python -m dsr_lakehouse.ingestion.insee_sirene
"""

from __future__ import annotations

import argparse
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import PROJECT_ROOT, get_settings

logger = get_logger(__name__)

# Colonnes cibles conservées en couche Bronze (Column Pruning : ~11 colonnes sur ~50)
DESIRED_SIRENE_COLUMNS: tuple[str, ...] = (
    "siren",
    "nic",
    "siret",
    "etatAdministratifEtablissement",
    "dateCreationEtablissement",
    "activitePrincipaleEtablissement",
    "nomenclatureActivitePrincipaleEtablissement",
    "trancheEffectifsEtablissement",
    "caractereEmployeurEtablissement",
    "codeCommuneEtablissement",
    "codePostalEtablissement",
)

REQUIRED_SIRENE_COLUMNS = {
    "siret",
    "etatAdministratifEtablissement",
    "activitePrincipaleEtablissement",
}


def _find_local_sirene_parquet(custom_path: Path | None = None) -> Path:
    """Localise le fichier Stock Parquet SIRENE dans `data/raw/sirene/`."""
    if custom_path is not None:
        if not custom_path.exists():
            raise FileNotFoundError(f"Fichier Parquet SIRENE introuvable : {custom_path}")
        return custom_path

    sirene_dir = PROJECT_ROOT / "data" / "raw" / "sirene"
    parquet_files = sorted(sirene_dir.glob("*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(
            f"Aucun fichier .parquet trouvé dans '{sirene_dir}'. "
            "Dépose le stock INSEE StockEtablissement dans ce dossier avant l'ingestion."
        )
    return parquet_files[0]


def _resolve_available_columns(con: duckdb.DuckDBPyConnection, safe_local_path: str) -> list[str]:
    """Vérifie via le schéma Parquet quelles colonnes cibles sont présentes dans le fichier."""
    schema_rows = con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{safe_local_path}')"
    ).fetchall()
    available = {row[0] for row in schema_rows}

    missing_required = REQUIRED_SIRENE_COLUMNS - available
    if missing_required:
        raise ValueError(f"Colonnes SIRENE critiques absentes du fichier source : {missing_required}")

    return [col for col in DESIRED_SIRENE_COLUMNS if col in available]


def _configure_duckdb_s3(con: duckdb.DuckDBPyConnection) -> None:
    """Configure l'extension `httpfs` et le secret OVHcloud S3 sur la connexion DuckDB."""
    settings = get_settings()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """
        CREATE SECRET ovh_s3 (
            TYPE S3,
            KEY_ID $key_id,
            SECRET $secret,
            REGION $region,
            ENDPOINT $endpoint,
            URL_STYLE 'path',
            USE_SSL true
        );
        """,
        {
            "key_id": settings.aws_access_key_id,
            "secret": settings.aws_secret_access_key,
            "region": settings.s3_region,
            "endpoint": settings.s3_endpoint_host,
        },
    )


def run_sirene_ingestion(input_parquet: Path | None = None) -> str:
    """Filtre les établissements SIRENE actifs et écrit le Parquet optimisé sur OVH S3."""
    settings = get_settings()
    stock_path = _find_local_sirene_parquet(input_parquet)

    # Lecture instantanée du Footer Parquet (~0,01 s, zéro décompression RAM)
    meta = pq.read_metadata(stock_path)
    source_size_mb = stock_path.stat().st_size / (1024 * 1024)

    now_utc = datetime.now(UTC)
    partition_date = now_utc.strftime("%Y-%m-%d")
    ingested_at_iso = now_utc.isoformat()
    s3_key = f"bronze/sirene/date={partition_date}/sirene_etablissements_actifs.parquet"
    target_s3_uri = settings.s3_uri(s3_key)

    logger.info(
        "🟢 Démarrage ingestion Bronze INSEE SIRENE (source=%s | %.1f Mo | %s lignes)",
        stock_path.name,
        source_size_mb,
        f"{meta.num_rows:,}".replace(",", " "),
    )

    safe_local_path = str(stock_path).replace("\\", "/").replace("'", "''")
    con = duckdb.connect(":memory:")

    try:
        selected_cols = _resolve_available_columns(con, safe_local_path)
        _configure_duckdb_s3(con)

        cols_sql = ", ".join(selected_cols)
        logger.info(
            "Filtrage DuckDB (actifs 'A' + %d/%d colonnes) -> %s ...",
            len(selected_cols),
            meta.num_columns,
            target_s3_uri,
        )

        # Streaming direct DuckDB -> Parquet ZSTD sur OVH S3 (empreinte RAM ~400 Mo)
        con.execute(
            f"""
            COPY (
                SELECT
                    {cols_sql},
                    'insee_sirene_stock' AS _source,
                    '{ingested_at_iso}' AS _ingested_at
                FROM read_parquet('{safe_local_path}')
                WHERE etatAdministratifEtablissement = 'A'
                  AND activitePrincipaleEtablissement IS NOT NULL
            ) TO '{target_s3_uri}' (FORMAT PARQUET, COMPRESSION ZSTD);
            """
        )

        # Vérification immédiate du footer Parquet écrit sur OVH S3
        active_count_row = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{target_s3_uri}')"
        ).fetchone()
        active_count = active_count_row[0] if active_count_row else 0
    finally:
        con.close()

    logger.info(
        "✅ Ingestion Bronze SIRENE terminée : %s établissements actifs écrits dans %s",
        f"{active_count:,}".replace(",", " "),
        target_s3_uri,
    )
    return target_s3_uri


def parse_args() -> argparse.Namespace:
    """Arguments CLI de l'ingestion INSEE SIRENE."""
    parser = argparse.ArgumentParser(
        description="Extrait les établissements SIRENE actifs en Parquet ZSTD vers OVH S3 Bronze."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Chemin optionnel vers un fichier Parquet SIRENE spécifique.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_sirene_ingestion(input_parquet=args.input)