"""Smoke Test du socle Data Lakehouse : OVH S3 (boto3) + DuckDB (httpfs) + Redpanda.

Objectif de ce script :
Vérifier en quelques secondes que toute notre plomberie technique fonctionne de bout en bout
avant d'écrire les vrais pipelines d'ingestion :
  1. Python (`boto3`) réussit à écrire un fichier JSON sur OVHcloud S3 (`dsr-staging-s3`).
  2. DuckDB (`httpfs`) réussit à lire ce même fichier distant en SQL directement depuis S3.
  3. Python (`confluent-kafka`) réussit à publier puis relire un événement dans Redpanda.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime

import duckdb
from confluent_kafka import Consumer, Producer

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.s3_client import S3Client
from dsr_lakehouse.core.settings import get_settings

logger = get_logger("test_socle")

# Clé S3 de test (isolée sous bronze/_healthcheck/ pour ne jamais polluer les vraies données)
HEALTHCHECK_S3_KEY = "bronze/_healthcheck/ping.json"

# Topic Redpanda dédié aux tests de santé du socle
HEALTHCHECK_TOPIC = "dsr.healthcheck"


def test_s3_write() -> str:
    settings = get_settings()
    """Étape 1 : Écrit un objet JSON horodaté dans le bucket OVH S3 actif via boto3."""
    logger.info("1/3 — Test écriture boto3 sur OVH S3 (bucket=%s)...", settings.s3_bucket)

    s3 = S3Client()
    payload = {
        "service": "data-skills-radar-lakehouse",
        "env": settings.env,
        "bucket": settings.s3_bucket,
        "status": "ok",
        # Horodatage normalisé en UTC (ISO 8601) — bonne pratique Data Engineering
        "timestamp_utc": datetime.now(UTC).isoformat(),
    }
    return s3.upload_json(HEALTHCHECK_S3_KEY, payload)


def test_duckdb_s3_read(s3_uri: str) -> None:
    settings = get_settings()
    """Étape 2 : Lit ce même JSON directement depuis OVH S3 en SQL via DuckDB (httpfs)."""
    logger.info("2/3 — Test lecture SQL DuckDB (httpfs) <- %s...", s3_uri)

    # Connexion éphémère en RAM (:memory:) : identique à notre configuration dbt-duckdb
    con = duckdb.connect(":memory:")

    # L'extension 'httpfs' permet à DuckDB de lire des fichiers distants via HTTP(S) / S3
    con.execute("INSTALL httpfs; LOAD httpfs;")

    # Déclaration sécurisée du secret S3 en mémoire avec paramètres liés ($key_id...) :
    # - Les secrets n'apparaissent jamais dans le texte SQL ni dans d'éventuels messages d'erreur.
    # - ⚠️ S3_ENDPOINT_HOST est SANS 'https://' (USE_SSL true s'en charge).
    # - ⚠️ URL_STYLE 'path' est obligatoire pour OVHcloud Object Storage.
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

    # Requête SQL directe sur l'URI s3://... (approche Zero-ETL, sans téléchargement local !)
    row = con.execute(
        "SELECT service, env, status, timestamp_utc FROM read_json_auto(?)",
        [s3_uri],
    ).fetchone()
    con.close()

    # Vérifie que la ligne lue correspond bien à ce qu'on vient d'écrire
    if not row or row[2] != "ok":
        raise RuntimeError(f"Lecture DuckDB S3 inattendue : {row}")

    logger.info("Lecture SQL DuckDB réussie : %s", row)


def test_redpanda_roundtrip() -> None:
    settings = get_settings()
    """Étape 3 : Publie un événement JSON dans Redpanda puis le relit immédiatement."""
    logger.info("3/3 — Test publication & lecture Redpanda (%s)...", settings.redpanda_brokers)

    # --- 3a. Producteur (Producer) : envoie un événement JSON dans le topic ---
    # Rappel : Redpanda parle nativement le protocole Kafka (d'où `confluent_kafka`).
    # `broker.address.family: "v4"` évite le délai IPv6 (`::1`) sur Windows avec `localhost`.
    producer = Producer(
        {
            "bootstrap.servers": settings.redpanda_brokers,
            "broker.address.family": "v4",
        }
    )
    event = {
        "event": "socle_healthcheck",
        "env": settings.env,
        "timestamp_utc": datetime.now(UTC).isoformat(),
    }

    # produce() place le message dans une file asynchrone ; flush() force l'envoi effectif au broker
    producer.produce(HEALTHCHECK_TOPIC, value=json.dumps(event).encode("utf-8"))
    remaining = producer.flush(timeout=5)
    if remaining > 0:
        raise RuntimeError("Impossible de publier dans Redpanda (vérifie `docker compose ps`).")
    logger.info("Message publié dans le topic '%s'.", HEALTHCHECK_TOPIC)

    # --- 3b. Consommateur (Consumer) : relit le topic pour confirmer la persistance ---
    # On génère un group.id unique avec le timestamp + 'earliest' pour toujours relire depuis le début
    consumer = Consumer(
        {
            "bootstrap.servers": settings.redpanda_brokers,
            "broker.address.family": "v4",
            "group.id": f"healthcheck-{int(datetime.now(UTC).timestamp())}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([HEALTHCHECK_TOPIC])

    # Boucle de polling courte (jusqu'à 8s) : laisse à Redpanda le temps d'assigner la partition
    # lors de la toute première création du topic
    msg = None
    for _ in range(8):
        polled = consumer.poll(timeout=1.0)
        if polled is not None:
            msg = polled
            break
    consumer.close()

    if msg is None or msg.error():
        raise RuntimeError(f"Échec lecture Redpanda : {msg.error() if msg else 'timeout'}")

    logger.info("Message relu depuis Redpanda : %s", msg.value().decode("utf-8"))


if __name__ == "__main__":
    # Exécution séquentielle des 3 tests : si une étape échoue, le script s'arrête avec une erreur claire
    uri = test_s3_write()
    test_duckdb_s3_read(uri)
    test_redpanda_roundtrip()
    logger.info("SOCLE DATA LAKEHOUSE 100 % OPÉRATIONNEL !")
