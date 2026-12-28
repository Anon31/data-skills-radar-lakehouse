"""Consommateur Streaming -> Couche Bronze OVH S3 (`raw.job.offers` -> `bronze/france_travail/`).

Fonctionnement fiable (Garantie "At-Least-Once") :
1. Lit les offres JSON non encore consommées dans le topic Redpanda `raw.job.offers`.
2. Regroupe les offres en mémoire jusqu'à atteindre `batch_size` (500) ou `idle_timeout` secondes
   sans nouveau message (mode "drain" idéal pour une exécution ponctuelle ou orchestrée).
3. Envoie chaque lot au format JSONL dans :
   `s3://<S3_BUCKET>/bronze/france_travail/date=YYYY-MM-DD/ft_offers_HHMMSS_part001.jsonl`
4. Ne committe les offsets Redpanda (`consumer.commit`) QU'APRÈS confirmation de l'écriture S3.

Exécution :
    python -m dsr_lakehouse.streaming.consumer_bronze
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.s3_client import S3Client
from dsr_lakehouse.core.settings import get_settings

logger = get_logger(__name__)

CONSUMER_GROUP_ID = "dsr-bronze-archiver"


def _decode_kafka_message(message_kafka: Message) -> dict[str, Any] | None:
    """Valide et décode un message Redpanda en dictionnaire Python enrichi des métadonnées Kafka."""
    if message_kafka.error():
        if message_kafka.error().code() == KafkaError._PARTITION_EOF:
            return None
        raise RuntimeError(f"Erreur Redpanda Consumer : {message_kafka.error()}")

    record: dict[str, Any] = json.loads(message_kafka.value().decode("utf-8"))
    record["_kafka_partition"] = message_kafka.partition()
    record["_kafka_offset"] = message_kafka.offset()
    return record


def _flush_batch_to_s3(
    client_s3: S3Client,
    consumer: Consumer,
    buffer: list[dict[str, Any]],
    batch_index: int,
) -> int:
    """Envoie le buffer courant sur OVH S3 en JSONL puis committe les offsets Redpanda."""
    if not buffer:
        return 0

    now_utc = datetime.now(UTC)
    partition_date = now_utc.strftime("%Y-%m-%d")
    horodatage_fichier = now_utc.strftime("%H%M%S")
    # Le suffixe `_partNNN` évite tout écrasement si 2 lots de 500 offres sont flushés dans la même seconde
    s3_key = f"bronze/france_travail/date={partition_date}/ft_offers_{horodatage_fichier}_part{batch_index:03d}.jsonl"

    client_s3.upload_jsonl(s3_key, buffer)
    # Commit synchrone des offsets : garantit qu'on ne perd aucune donnée en cas de crash S3
    consumer.commit(asynchronous=False)

    count = len(buffer)
    buffer.clear()
    return count


def consume_to_bronze(
    batch_size: int = 500,
    idle_timeout_seconds: float = 5.0,
) -> int:
    """Vide les messages en attente du topic `raw.job.offers` vers OVH S3 `bronze/france_travail/`."""
    settings = get_settings()
    topic = settings.redpanda_topic_offers
    client_s3 = S3Client()

    logger.info(
        "📥 Démarrage Consumer Bronze <- topic='%s' (group='%s' | bucket='%s' | batch_size=%d)",
        topic,
        CONSUMER_GROUP_ID,
        client_s3.bucket,
        batch_size,
    )

    # `enable.auto.commit: False` est CRUCIAL : on ne confirme à Redpanda qu'on a bien traité
    # les messages qu'UNE FOIS le fichier JSONL stocké avec succès sur OVHcloud S3.
    consumer = Consumer(
        {
            "bootstrap.servers": settings.redpanda_brokers,
            "broker.address.family": "v4",
            "group.id": CONSUMER_GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([topic])

    buffer: list[dict[str, Any]] = []
    total_archived = 0
    batch_index = 0
    horodatage_dernier_message = time.monotonic()

    try:
        while True:
            message_kafka = consumer.poll(timeout=1.0)
            if message_kafka is None:
                if (time.monotonic() - horodatage_dernier_message) >= idle_timeout_seconds:
                    break
                continue

            record = _decode_kafka_message(message_kafka)
            if record is None:
                continue

            horodatage_dernier_message = time.monotonic()
            buffer.append(record)

            if len(buffer) >= batch_size:
                batch_index += 1
                total_archived += _flush_batch_to_s3(client_s3, consumer, buffer, batch_index)

        # Archive les derniers messages restants dans le buffer
        if buffer:
            batch_index += 1
            total_archived += _flush_batch_to_s3(client_s3, consumer, buffer, batch_index)
    finally:
        consumer.close()

    if total_archived == 0:
        logger.info("ℹ️ Aucun nouveau message en attente dans '%s' (déjà à jour).", topic)
    else:
        logger.info(
            "✅ Archivage Bronze France Travail terminé : %d offres écrites (%d fichiers) dans s3://%s/bronze/france_travail/.",
            total_archived,
            batch_index,
            client_s3.bucket,
        )
    return total_archived


def parse_args() -> argparse.Namespace:
    """Arguments CLI du consommateur Bronze."""
    parser = argparse.ArgumentParser(
        description="Consomme le topic Redpanda raw.job.offers et archive en JSONL dans OVH S3 Bronze."
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=500,
        help="Nombre maximal d'offres par fichier JSONL écrit sur S3 (défaut : 500).",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=5.0,
        help="Durée (en secondes) sans nouveau message avant de clore le lot (défaut : 5.0).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    consume_to_bronze(
        batch_size=args.batch_size,
        idle_timeout_seconds=args.idle_timeout,
    )