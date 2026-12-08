# 🐘 Data Skills Radar - Data Lakehouse & Ingestion Pipeline

[![Documentation Portal](https://img.shields.io/badge/📖_Portail_Doc-Docsify-181717?style=for-the-badge&logo=github&color=007ec6)](https://docs.dataskills.thomasnoel.dev/#/)

Welcome to the **Data Lakehouse** repository of the **Data Skills Radar** project.

This repository hosts the Big Data ingestion, event streaming, and Medallion processing pipelines of a global **Decision Support System (DSS / SID)** designed to measure, correlate, and predict the impact of Generative AI on employment trends and skill mutations across French regions and economic sectors (NAF codes).

*Companion repositories:*
- 🎨 **[Frontend BI Dashboard (`data-skills-radar-app`)](https://github.com/Anon31/data-skills-radar-app)** — Angular 22 (Zoneless, Signals) + Tailwind CSS v4 + PrimeNG 22.
- ⚙️ **[Backend REST API (`data-skills-radar-api`)](https://github.com/Anon31/data-skills-radar-api)** — NestJS 12 + PostgreSQL 15 (Prisma 7) + HashiCorp Vault + DuckDB Zero-ETL.
- 📖 **[Centralized Documentation (`data-skills-radar-docs`)](https://github.com/Anon31/data-skills-radar-docs)** — Docsify technical portal, C4 architecture diagrams, ADRs, and step-by-step guides.

> **🇫🇷 Language Policy:** While this README is written in English for international visibility, the detailed architectural documentation (in [`data-skills-radar-docs`](https://github.com/Anon31/data-skills-radar-docs)), inline pedagogical comments, and **Git commit messages** are written in **French**. This aligns with the academic and business context of this project (French labor market Open Data).

---

## 🎯 Purpose of this Repository

This repository implements a hybrid **ELT + Medallion Architecture** (`bronze/` → `silver/` → `gold/`) built on top of a lightweight, JVM-free Modern Data Stack (**Python + Redpanda + OVHcloud Object Storage S3 + `dbt-duckdb` + SciPy**):

1. **Hybrid Data Ingestion into `bronze/` (Python & Redpanda):**
   - **Cold Batch Data:** Python ingestion bots fetching regional private-sector employment and payroll evolutions from the **URSSAF / Acoss Open Data API** (`open.urssaf.fr`), establishment creations/closures from **INSEE SIRENE** (Stock Parquet + API V4), and occupation-level AI capability gap indices (**OECD**), writing raw immutable files to `s3://<S3_BUCKET>/bronze/`.
   - **Hot Streaming Data:** Python OAuth2 connectors polling live job vacancies and NLP skill taxonomies from the **France Travail APIs** (`api.francetravail.io`), publishing events into **Redpanda** (Kafka-compatible streaming broker, JVM-free), and archiving raw batches into `bronze/`.
2. **Environment-Isolated S3 Storage (`Gravelines 1-AZ`, `SSE-OMK`) & `dbt-duckdb` Transformations:**
   - **2 Environment Buckets (No local MinIO):** `s3://dsr-staging-s3/` is shared by local development (`--target dev`) and Staging; `s3://dsr-prod-s3/` is strictly reserved for Production (`--target prod`). Each bucket hosts the `bronze/`, `silver/`, and `gold/` prefixes.
   - 🥉 **Bronze Prefix (`bronze/` — Raw / Append-Only):** Immutable JSON and Parquet payloads exactly as extracted from source APIs.
   - 🥈 **Silver Prefix (`silver/` — Cleansed / Single Source of Truth via `dbt-duckdb`):** SQL models executed by **`dbt-duckdb`** materializing strongly-typed **Apache Parquet** directly to OVH S3, validated by automated **Data Quality tests (`dbt test`)**. Deduplicates records, standardizes formats (ISO 8601 dates, INSEE regional codes, SIRET ↔ NAF), isolates corrupted rows into a **Dead-Letter Queue (`silver/errors_dlq.parquet`)**, and computes the **Soft Skills Density Score (SDSS)**:
     > **`SDSS = (Volume of Human & Transversal Soft Skills) / max(1, Volume of Routine Technical Hard Skills)`**
   - 🥇 **Gold Prefix (`gold/` — Curated / Business Aggregates via `dbt-duckdb` & `SciPy`):** Computes our proprietary **Dynamic AI Vulnerability Score by NAF sector and French region (Independent Variable X)**, confronts it with **URSSAF macro-economic employment and payroll evolutions (Dependent Variable Y)**, runs automated statistical significance tests (`SciPy` Shapiro-Wilk → parametric/non-parametric), and outputs star-schema Parquet marts (`gold/regional_employment.parquet`, `gold/naf_ai_matrix.parquet`) queried directly on-the-fly (**Zero-ETL**) by the NestJS API via **DuckDB**.

---

## 🛠️ Tech Stack

* **Language:** Python (3.12+) & SQL
* **ELT Transformations & Data Quality:** `dbt-duckdb` (`--target dev` / `--target prod`, `dbt run`, `dbt test`) + DuckDB / PyArrow (**Apache Parquet**)
* **Statistical Validation:** SciPy (`scipy.stats`)
* **Event Streaming Broker:** Redpanda (Kafka-compatible, JVM-free)
* **Cloud Object Storage:** OVHcloud Object Storage S3 (`Gravelines 1-AZ`, `SSE-OMK` — `dsr-staging-s3` for dev/staging, `dsr-prod-s3` for prod, prefixes `bronze/`, `silver/`, `gold/`)
* **Container Orchestration:** Docker & Docker Compose
* **Recommended IDE:** JetBrains PyCharm

---

## 🚀 Quick Start (Local Development)

### Prerequisites

Ensure you have **Python 3.12+** and **Docker Desktop** (or Docker Engine + Docker Compose) installed on your machine.

### Installation

1. Clone the repository:
```bash
git clone https://github.com/Anon31/data-skills-radar-lakehouse.git
cd data-skills-radar-lakehouse
```

2. Create and activate a Python virtual environment (or let **PyCharm** create `.venv` automatically):
```bash
python -m venv .venv
# On Windows (Git Bash):
source .venv/Scripts/activate
# On Linux / macOS:
source .venv/bin/activate
```

3. Install the Python dependencies and editable package:
```bash
pip install -r requirements.txt
pip install -e . --no-deps
```

4. Copy the environment configuration template:
```bash
cp .env.example .env
```

5. **Step 1 — Test External Open Data APIs (France Travail, INSEE SIRENE & URSSAF):**
```bash
python scripts/test_apis.py
```

---

## 📂 Project Structure

```text
data-skills-radar-lakehouse/
├── .github/workflows/      # CI/CD DataOps (Ruff, Pytest, dbt parse, Release Drafter)
├── src/dsr_lakehouse/      # Package Python EL, Streaming & Data Science
│   ├── core/               # settings.py, s3_client.py, logger.py
│   ├── ingestion/          # france_travail.py, urssaf.py, insee_sirene.py
│   ├── streaming/          # producer.py, consumer_bronze.py (Redpanda -> S3 bronze/)
│   └── analytics/          # nlp_skills.py, stats_protocol.py
├── dbt/                    # Transformations Medallion dbt-duckdb (silver/ & gold/ Parquet)
├── notebooks/              # Exploration (EDA) & prototypage statistique Jupyter
├── scripts/                # Utilitaires & diagnostics (test_apis.py, test_socle.py)
├── tests/                  # Suite de tests automatisés (pytest)
├── data/                   # Cache local (ignoré par Git)
├── docker-compose.yml      # Socle streaming local (Redpanda + Redpanda Console)
├── Makefile                # Commandes unifiées (make up, make lint, make dbt-run-dev...)
└── pyproject.toml          # Packaging Python (src/), configuration Ruff & Pytest
```

---

## 🤝 Contribution Guidelines (GitOps)

This project strictly adheres to industrial software engineering standards:

* **Commit Language:** Commit descriptions must be written in **French** (e.g., `feat(ingestion): ajout du connecteur API URSSAF`).
* **Conventional Commits:** All commit messages must follow the `type(scope): description` syntax.
* **Branch Naming:** Developments must be done on ephemeral branches following the `type/context/short-description` format (e.g., `feat/lakehouse/urssaf-connector`) before being merged via Pull Request.
* **Main Branches:** `master` (Production) and `develop` (Integration).

---

## ⚖️ License

This project is licensed under the **Apache License 2.0**. See the [LICENSE](./LICENSE) file for more details.
