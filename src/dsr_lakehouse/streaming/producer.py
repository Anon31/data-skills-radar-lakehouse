"""Producteur Streaming (Redpanda) — Publie les offres France Travail dans `raw.job.offers`.

Deux modes d'utilisation :
1. Mode stratifié multi-secteurs (`--all-domains`, recommandé pour Data Skills Radar) :
   Boucle sur les 14 Grands Domaines ROME (`A` à `N` : Agriculture, BTP, Santé, Industrie,
   Banque, IT/Support, Transport...) pour construire un échantillon représentatif de toute
   l'économie française sans biais de sélection.
2. Mode ciblé (`--grand-domaine F`, `--code-rome M1805`, ou `--mots-cles data`).

Exécutions types :
    # Collecte équilibrée multi-secteurs (14 domaines x 150 offres = jusqu'à 2 100 offres)
    python -m dsr_lakehouse.streaming.producer --all-domains --max-offers 150

    # Collecte quotidienne incrémentale (offres publiées/MAJ dans les dernières 24h)
    python -m dsr_lakehouse.streaming.producer --all-domains --publiee-depuis 1 --max-offers 300
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Producer

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import get_settings
from dsr_lakehouse.ingestion.france_travail import (
    ROME_GRANDS_DOMAINES,
    VALID_PUBLIEE_DEPUIS,
    FranceTravailClient,
)

logger = get_logger(__name__)


@dataclass(frozen=True)
class OfferQuery:
    """Représente une requête de collecte unitaire vers l'API France Travail."""

    mots_cles: str | None = None
    code_rome: str | None = None
    grand_domaine: str | None = None
    publiee_depuis: int | None = None


def _build_queries(
    mots_cles: str | None,
    code_rome: str | None,
    grand_domaine: str | None,
    all_domains: bool,
    publiee_depuis: int | None,
) -> list[OfferQuery]:
    """Prépare la liste des requêtes à exécuter (14 domaines si `--all-domains`, sinon 1 requête)."""
    if all_domains:
        return [
            OfferQuery(
                mots_cles=mots_cles,
                grand_domaine=domain_code,
                publiee_depuis=publiee_depuis,
            )
            for domain_code in ROME_GRANDS_DOMAINES
        ]

    return [
        OfferQuery(
            mots_cles=mots_cles,
            code_rome=code_rome,
            grand_domaine=grand_domaine,
            publiee_depuis=publiee_depuis,
        )
    ]


def _publish_offer(
    producer: Producer,
    topic: str,
    offer: dict[str, Any],
    query: OfferQuery,
    ingested_at_iso: str,
    on_delivery: Callable[[object, object], None],
) -> None:
    """Ajoute les métadonnées Bronze techniques et publie une offre JSON dans Redpanda."""
    offer["_source"] = "france_travail_api_v2"
    offer["_ingested_at"] = ingested_at_iso
    if query.grand_domaine:
        offer["_query_grand_domaine"] = query.grand_domaine
    if query.mots_cles:
        offer["_query_mots_cles"] = query.mots_cles
    if query.code_rome:
        offer["_query_code_rome"] = query.code_rome

    offer_id = str(offer.get("id", "unknown"))
    payload_bytes = json.dumps(offer, ensure_ascii=False).encode("utf-8")

    producer.produce(
        topic=topic,
        key=offer_id.encode("utf-8"),
        value=payload_bytes,
        callback=on_delivery,
    )
    # `poll(0)` vide les callbacks internes sans bloquer la boucle d'envoi
    producer.poll(0)


def produce_france_travail_offers(
    mots_cles: str | None = None,
    code_rome: str | None = None,
    grand_domaine: str | None = None,
    all_domains: bool = False,
    publiee_depuis: int | None = None,
    max_offers: int = 150,
) -> int:
    """Extrait des offres France Travail et les publie dans le topic Redpanda configuré."""
    settings = get_settings()
    topic = settings.redpanda_topic_offers
    queries = _build_queries(mots_cles, code_rome, grand_domaine, all_domains, publiee_depuis)

    logger.info(
        "📤 Démarrage Producer Redpanda -> topic='%s' (brokers=%s | mode=%s | max_par_requete=%d | publiee_depuis=%s)",
        topic,
        settings.redpanda_brokers,
        "ALL_14_DOMAINS" if all_domains else "CIBLÉ",
        max_offers,
        publiee_depuis,
    )

    # `broker.address.family: "v4"` évite le délai IPv6 (`::1`) sur Windows avec `localhost`
    producer = Producer(
        {
            "bootstrap.servers": settings.redpanda_brokers,
            "broker.address.family": "v4",
            "client.id": "dsr-ft-producer",
        }
    )

    delivery_errors = 0

    def _on_delivery(err: object, _msg: object) -> None:
        nonlocal delivery_errors
        if err is not None:
            delivery_errors += 1
            logger.error("Échec d'envoi d'un message vers Redpanda : %s", err)

    client = FranceTravailClient()
    ingested_at_iso = datetime.now(UTC).isoformat()
    sent_count = 0

    for query in queries:
        for offer in client.iter_offers(
            mots_cles=query.mots_cles,
            code_rome=query.code_rome,
            grand_domaine=query.grand_domaine,
            publiee_depuis=query.publiee_depuis,
            max_offers=max_offers,
        ):
            _publish_offer(producer, topic, offer, query, ingested_at_iso, _on_delivery)
            sent_count += 1

    # Force l'envoi de tous les messages encore en mémoire tampon avant de quitter
    remaining = producer.flush(timeout=20)
    if remaining > 0 or delivery_errors > 0:
        raise RuntimeError(
            f"Erreur Redpanda : {remaining} messages non envoyés, {delivery_errors} erreurs de livraison."
        )

    logger.info("✅ %d offres publiées avec succès dans le topic '%s'.", sent_count, topic)
    return sent_count


def parse_args() -> argparse.Namespace:
    """Arguments CLI du producteur France Travail."""
    parser = argparse.ArgumentParser(
        description="Publie des offres France Travail dans Redpanda (topic raw.job.offers)."
    )
    parser.add_argument(
        "--all-domains",
        action="store_true",
        help="Active l'échantillonnage stratifié sur les 14 grands domaines ROME (A à N).",
    )
    parser.add_argument(
        "--grand-domaine",
        type=str,
        default=None,
        choices=sorted(ROME_GRANDS_DOMAINES.keys()),
        help="Grand domaine ROME ciblé (lettre A à N).",
    )
    parser.add_argument(
        "--mots-cles",
        type=str,
        default=None,
        help="Mot-clé optionnel (laisser vide pour collecter sans biais sectoriel).",
    )
    parser.add_argument(
        "--code-rome",
        type=str,
        default=None,
        help="Code métier ROME optionnel (ex: M1805).",
    )
    parser.add_argument(
        "--publiee-depuis",
        type=int,
        default=None,
        choices=sorted(VALID_PUBLIEE_DEPUIS),
        help="Ne collecter que les offres publiées/MAJ depuis N jours (1, 3, 7, 14 ou 31).",
    )
    parser.add_argument(
        "--max-offers",
        type=int,
        default=150,
        help="Nombre maximal d'offres par requête / par grand domaine (défaut : 150).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    produce_france_travail_offers(
        mots_cles=args.mots_cles,
        code_rome=args.code_rome,
        grand_domaine=args.grand_domaine,
        all_domains=args.all_domains,
        publiee_depuis=args.publiee_depuis,
        max_offers=args.max_offers,
    )