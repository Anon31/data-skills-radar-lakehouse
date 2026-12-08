# ==============================================================================
# Makefile — Point d'entrée unique du Lakehouse Data Skills Radar
# ==============================================================================
.PHONY: help install up down logs lint format test test-apis test-socle \
        dbt-parse dbt-run-dev dbt-run-prod dbt-test dbt-docs

PYTHON ?= python
DBT ?= dbt

help: ## Affiche les commandes disponibles
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  %-16s %s\n", $$1, $$2}'

install: ## Installe les dépendances et le package src/dsr_lakehouse en mode éditable
	$(PYTHON) -m pip install -r requirements.txt
	$(PYTHON) -m pip install -e . --no-deps

up: ## Démarre le socle streaming Redpanda + Console en arrière-plan
	docker compose up -d

down: ## Arrête les conteneurs Redpanda
	docker compose down

logs: ## Suit les logs Redpanda
	docker compose logs -f

lint: ## Vérifie le style et les imports Python avec Ruff
	ruff check src scripts tests

format: ## Formate le code Python avec Ruff
	ruff format src scripts tests

test: ## Exécute la suite de tests pytest
	pytest

test-apis: ## Lance le diagnostic des APIs Open Data (France Travail, SIRENE, URSSAF)
	$(PYTHON) scripts/test_apis.py

test-socle: ## Valide la configuration (.env), le logger et la connexion OVH S3
	$(PYTHON) scripts/test_socle.py

dbt-parse: ## Valide la syntaxe du projet dbt et des profils DuckDB
	$(DBT) parse --project-dir dbt --profiles-dir dbt

dbt-run-dev: ## Exécute les modèles Silver/Gold dbt vers dsr-staging-s3 (--target dev)
	$(DBT) run --project-dir dbt --profiles-dir dbt --target dev

dbt-run-prod: ## Exécute les modèles Silver/Gold dbt vers dsr-prod-s3 (--target prod)
	$(DBT) run --project-dir dbt --profiles-dir dbt --target prod

dbt-test: ## Exécute les tests Data Quality dbt (--target dev)
	$(DBT) test --project-dir dbt --profiles-dir dbt --target dev

dbt-docs: ## Génère et sert le lignage et la documentation dbt
	$(DBT) docs generate --project-dir dbt --profiles-dir dbt
	$(DBT) docs serve --project-dir dbt --profiles-dir dbt
