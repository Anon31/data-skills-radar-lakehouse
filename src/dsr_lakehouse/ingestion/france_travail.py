"""Client d'extraction API France Travail (Offres d'emploi v2 — OAuth2 + Pagination).

Rôle dans l'architecture :
- Gère uniquement la communication avec l'API France Travail (Principe de Responsabilité Unique).
- Respecte le quota configuré dans `.env` (`FRANCETRAVAIL_RATE_LIMIT_RPS = 1.5` req/s,
  très en dessous du plafond officiel de 10 req/s pour éviter tout HTTP 429).
- Supporte l'échantillonnage stratifié sur les 14 grands domaines ROME (`A` à `N`) pour éviter
  tout biais de sélection "100 % Tech" et couvrir l'ensemble des secteurs économiques URSSAF.
- Gère proprement les particularités de l'API Offres v2 :
    * `HTTP 200` : dernière page complète.
    * `HTTP 206` : page partielle (il reste encore des offres sur les pages suivantes).
    * `HTTP 204` : aucun résultat pour ce filtre (liste vide, pas une erreur).
    * Plafond API : maximum 150 offres par requête et index max 3149 par recherche.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import requests

from dsr_lakehouse.core.logger import get_logger
from dsr_lakehouse.core.settings import get_settings

logger = get_logger(__name__)

HTTP_TIMEOUT_SECONDS = 20
FT_PAGE_SIZE = 150
FT_MAX_END_INDEX = 3149  # Plafond technique imposé par France Travail sur une même requête

# Les 14 Grands Domaines officiels de la nomenclature ROME 4.0 (paramètre API `grandDomaine`)
ROME_GRANDS_DOMAINES: dict[str, str] = {
    "A": "Agriculture et pêche, espaces naturels, soins aux animaux",
    "B": "Arts et façonnage d'ouvrages d'art",
    "C": "Banque, assurance, immobilier",
    "D": "Commerce, vente et grande distribution",
    "E": "Communication, média et multimédia",
    "F": "Construction, bâtiment et travaux publics",
    "G": "Hôtellerie-restauration, tourisme, loisirs et animation",
    "H": "Industrie",
    "I": "Installation et maintenance",
    "J": "Santé",
    "K": "Services à la personne et à la collectivité",
    "L": "Spectacle",
    "M": "Support à l'entreprise (IT, Data, Finance, RH, Juridique)",
    "N": "Transport et logistique",
}

# Valeurs officiellement acceptées par l'API France Travail pour `publieeDepuis` (en jours)
VALID_PUBLIEE_DEPUIS = {1, 3, 7, 14, 31}


class FranceTravailClient:
    """Client HTTP paginé et bridé (Rate Limited) pour l'API Offres d'emploi v2."""

    def __init__(self, rate_limit_rps: float | None = None) -> None:
        self._settings = get_settings()
        self._access_token: str | None = None
        self._token_expires_at: float = 0.0
        # Permet d'ajuster finement le throttling (ex: 1.5 req/s Offres v2, 0.8 req/s ROME 4.0)
        rps = rate_limit_rps if rate_limit_rps is not None else self._settings.ft_rate_limit_rps
        self._min_interval = 1.0 / max(rps, 0.1)
        self._last_request_ts: float = 0.0

    def _get_token(self) -> str:
        """Obtient un jeton OAuth2 Bearer ou réutilise celui en cache s'il est encore valide."""
        now = time.monotonic()
        # Marge de sécurité de 60s avant l'expiration réelle du jeton (~1499s)
        if self._access_token is not None and now < (self._token_expires_at - 60):
            return self._access_token

        logger.info("Demande d'un nouveau token OAuth2 France Travail...")
        resp = requests.post(
            self._settings.ft_auth_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self._settings.ft_client_id,
                "client_secret": self._settings.ft_client_secret,
                "scope": self._settings.ft_scope,
            },
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        resp.raise_for_status()
        payload = resp.json()

        token = str(payload["access_token"])
        expires_in = int(payload.get("expires_in", 1200))
        self._access_token = token
        self._token_expires_at = now + expires_in
        logger.info("Token OAuth2 France Travail obtenu (valide %ds).", expires_in)
        return token

    def _respect_rate_limit(self) -> None:
        """Pause courte si nécessaire pour ne jamais dépasser le quota RPS configuré."""
        elapsed = time.monotonic() - self._last_request_ts
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last_request_ts = time.monotonic()

    @staticmethod
    def _build_query_params(
        start: int,
        end: int,
        mots_cles: str | None,
        code_rome: str | None,
        grand_domaine: str | None,
        publiee_depuis: int | None,
    ) -> dict[str, str]:
        """Construit le dictionnaire des paramètres HTTP pour l'API Offres v2."""
        params: dict[str, str] = {"range": f"{start}-{end}"}
        if mots_cles:
            params["motsCles"] = mots_cles
        if code_rome:
            params["codeROME"] = code_rome
        if grand_domaine:
            params["grandDomaine"] = grand_domaine.upper()
        if publiee_depuis is not None:
            if publiee_depuis not in VALID_PUBLIEE_DEPUIS:
                raise ValueError(
                    f"publiee_depuis={publiee_depuis} invalide (valeurs API autorisées : {sorted(VALID_PUBLIEE_DEPUIS)})."
                )
            params["publieeDepuis"] = str(publiee_depuis)
        return params

    def _fetch_page(
        self,
        start: int,
        end: int,
        mots_cles: str | None,
        code_rome: str | None,
        grand_domaine: str | None,
        publiee_depuis: int | None,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Récupère une page d'offres et indique s'il reste d'autres pages (`HTTP 206`)."""
        params = self._build_query_params(
            start, end, mots_cles, code_rome, grand_domaine, publiee_depuis
        )

        self._respect_rate_limit()
        token = self._get_token()

        resp = requests.get(
            self._settings.ft_api_url,
            headers={"Authorization": f"Bearer {token}"},
            params=params,
            timeout=HTTP_TIMEOUT_SECONDS,
        )

        # HTTP 204 = aucune offre trouvée pour ces critères (fin normale de pagination)
        if resp.status_code == 204:
            logger.info("Fin de pagination (HTTP 204 — aucune offre supplémentaire).")
            return [], False

        resp.raise_for_status()
        offers: list[dict[str, Any]] = resp.json().get("resultats", [])
        content_range = resp.headers.get("Content-Range", "inconnu")
        logger.info(
            "Page France Travail reçue (domaine=%s) : range=%d-%d | %d offres (Content-Range: %s)",
            grand_domaine or "tous",
            start,
            end,
            len(offers),
            content_range,
        )
        # HTTP 206 (Partial Content) signifie qu'il reste d'autres pages ; HTTP 200 = dernière page
        return offers, resp.status_code == 206

    def iter_offers(
        self,
        mots_cles: str | None = None,
        code_rome: str | None = None,
        grand_domaine: str | None = None,
        publiee_depuis: int | None = None,
        max_offers: int = 150,
    ) -> Iterator[dict[str, Any]]:
        """Parcourt et renvoie les offres d'emploi une par une (générateur économe en RAM).

        Args:
            mots_cles: Filtre optionnel par mot-clé libre (ex: "data").
            code_rome: Filtre optionnel par code métier ROME (ex: "M1805").
            grand_domaine: Filtre optionnel par grand domaine ROME (`A` à `N`).
            publiee_depuis: Filtre fraîcheur API (`1`, `3`, `7`, `14` ou `31` jours).
            max_offers: Nombre maximal d'offres à extraire pour cette requête.
        """
        yielded = 0
        start = 0

        while yielded < max_offers and start <= FT_MAX_END_INDEX:
            remaining = max_offers - yielded
            page_count = min(FT_PAGE_SIZE, remaining)
            end = min(start + page_count - 1, FT_MAX_END_INDEX)

            offers, has_more = self._fetch_page(
                start, end, mots_cles, code_rome, grand_domaine, publiee_depuis
            )
            if not offers:
                break

            batch = offers[:remaining]
            yield from batch
            yielded += len(batch)

            if not has_more:
                break

            start = end + 1

        logger.info(
            "Extraction France Travail terminée (domaine=%s) : %d offres collectées.",
            grand_domaine or "tous",
            yielded,
        )
