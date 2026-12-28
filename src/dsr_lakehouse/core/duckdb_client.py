"""Connexion DuckDB pré-configurée pour lire/écrire en Parquet sur OVHcloud S3."""

from __future__ import annotations

import duckdb

from dsr_lakehouse.core.settings import get_settings


def create_s3_duckdb_connection() -> duckdb.DuckDBPyConnection:
    """Ouvre une connexion DuckDB `:memory:` configurée avec `httpfs` et le secret OVH S3."""
    settings = get_settings()
    connexion_duckdb = duckdb.connect(":memory:")
    connexion_duckdb.execute("INSTALL httpfs; LOAD httpfs;")
    connexion_duckdb.execute(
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
    return connexion_duckdb


def write_dataframe_to_s3_parquet(
    connexion_duckdb: duckdb.DuckDBPyConnection,
    df: object,
    s3_uri: str,
) -> None:
    """Écrit un DataFrame Pandas directement en Parquet ZSTD sur OVH S3."""
    connexion_duckdb.register("_tmp_export_df", df)
    try:
        connexion_duckdb.execute(
            f"COPY _tmp_export_df TO '{s3_uri}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )
    finally:
        connexion_duckdb.unregister("_tmp_export_df")