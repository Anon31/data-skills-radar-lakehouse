.PHONY: help up down logs lint test test-socle test-apis dbt-debug dbt-build dbt-build-prod dbt-docs ingest-urssaf ingest-ft ingest-sirene ingest-ilo analytics-nlp analytics-stats analytics-all

SHELL := /bin/bash

help: ## Affiche l'aide des commandes disponibles
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2}'

up: ## Démarre le socle streaming local (Redpanda + Console)
	docker compose up -d

down: ## Arrête le socle streaming local
	docker compose down

logs: ## Suit les logs de Redpanda en direct
	docker compose logs -f dsr-redpanda

lint: ## Vérifie la qualité du code Python (ruff)
	ruff check src scripts tests

test: ## Lance la suite de tests unitaires (pytest)
	pytest -v

dbt-debug: ## Valide la connexion dbt-duckdb + httpfs (en chargeant .env)
	set -a && source .env && set +a && cd dbt && dbt debug --profiles-dir .

dbt-build: ## Exécute tous les modèles et tests dbt (target dev -> dsr-staging-s3)
	set -a && source .env && set +a && cd dbt && dbt build --profiles-dir . --target dev

dbt-docs: ## Génère et sert la documentation interactive & DAG dbt
	set -a && source .env && set +a && cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir . --port 8085

test-socle: ## Exécute le Smoke Test complet (OVH S3 + DuckDB + Redpanda)
	python scripts/test_socle.py

test-apis: ## Diagnostique les 3 sources externes (France Travail, URSSAF, INSEE)
	python scripts/test_apis.py

dbt-build-prod: ## Exécute les modèles et tests dbt en Production (target prod -> dsr-prod-s3)
	set -a && source .env && set +a && cd dbt && dbt build --profiles-dir . --target prod

ingest-urssaf: ## Ingère les séries URSSAF (NA38 + NA88, >= 2018) dans OVH S3 bronze/
	python -m dsr_lakehouse.ingestion.urssaf --min-year 2018

ingest-ft: ## Collecte 150 offres France Travail -> Redpanda -> OVH S3 bronze/
	python -m dsr_lakehouse.streaming.producer --mots-cles data --max-offers 150
	python -m dsr_lakehouse.streaming.consumer_bronze

ingest-sirene: ## Filtre le stock Parquet SIRENE (actifs) -> OVH S3 bronze/sirene/
	python -m dsr_lakehouse.ingestion.insee_sirene

ingest-ilo: ## Ingère l'indice officiel OIT / ILO 2025 (ISCO-08) -> OVH S3
	python -m dsr_lakehouse.ingestion.ilo_ai_exposure

analytics-nlp: ## Exécute le pipeline NLP (SDSS & mart_top_competences) -> OVH S3
	python -m dsr_lakehouse.analytics.nlp_skills

analytics-stats: ## Exécute le protocole SciPy, 4 Quadrants & scores régionaux pondérés
	python -m dsr_lakehouse.analytics.stats_protocol

analytics-all: ingest-ilo analytics-nlp analytics-stats ## Enchaîne toute la chaîne Data Science
