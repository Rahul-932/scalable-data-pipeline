# 🚀 Scalable End-to-End Data Engineering Pipeline

[![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)](https://python.org)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-green.svg)](https://airflow.apache.org)
[![dbt](https://img.shields.io/badge/dbt-1.7-orange.svg)](https://getdbt.com)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://docker.com)
[![CI/CD](https://img.shields.io/badge/CI%2FCD-GitHub%20Actions-black.svg)](https://github.com/features/actions)
[![License](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

> A production-grade, fully scalable data engineering pipeline that ingests raw data from multiple sources, transforms it using dbt, loads it into a data warehouse, and orchestrates everything via Apache Airflow — with end-to-end monitoring and CI/CD.

---

## 📐 Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                  │
│   REST APIs  │  PostgreSQL  │  S3/GCS Buckets  │  Kafka Streams     │
└──────┬───────┴──────┬───────┴────────┬──────────┴──────┬────────────┘
       │              │                │                  │
       ▼              ▼                ▼                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    INGESTION LAYER (Python + Kafka)                  │
│         Rate-limited API clients │ CDC connectors │ File parsers    │
└─────────────────────────┬───────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    RAW STORAGE (Data Lake)                           │
│              S3-Compatible Object Store (MinIO / S3)                │
│         Raw Zone  │  Staging Zone  │  Curated Zone                  │
└─────────────────────────┬───────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────┐
│              TRANSFORMATION LAYER (dbt + Spark)                     │
│    Bronze → Silver → Gold  │  Data Quality Tests  │  Lineage        │
└─────────────────────────┬───────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────┐
│                   DATA WAREHOUSE (Snowflake / BigQuery)              │
│         Fact Tables │ Dimension Tables │ Aggregated Marts            │
└─────────────────────────┬───────────────────────────────────────────┘
                          │
                          ▼
┌─────────────────────────────────────────────────────────────────────┐
│           ORCHESTRATION + MONITORING (Airflow + Grafana)            │
│    DAG Scheduling │ Alerting │ SLA Monitoring │ Data Quality Gates   │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 🏗️ Tech Stack

| Layer | Technology |
|---|---|
| **Ingestion** | Python, Apache Kafka, Debezium CDC |
| **Storage** | MinIO (S3-compatible), Parquet |
| **Transformation** | dbt (Data Build Tool), Apache Spark |
| **Warehouse** | PostgreSQL (local) / Snowflake (prod) |
| **Orchestration** | Apache Airflow 2.8 |
| **Monitoring** | Prometheus, Grafana, Great Expectations |
| **Containerization** | Docker, Docker Compose |
| **CI/CD** | GitHub Actions |
| **Language** | Python 3.11+ |

---

## 📁 Project Structure

```
data-pipeline-project/
├── ingestion/              # Data ingestion modules
│   ├── api_ingestor.py     # REST API data puller with rate limiting
│   ├── db_ingestor.py      # Database CDC & batch ingestion
│   ├── kafka_producer.py   # Kafka stream producer
│   └── s3_uploader.py      # Upload raw data to data lake
├── transformation/         # dbt transformation models
│   ├── models/
│   │   ├── bronze/         # Raw → Bronze (minimal cleaning)
│   │   ├── silver/         # Bronze → Silver (standardized)
│   │   └── gold/           # Silver → Gold (business aggregates)
│   ├── tests/              # dbt data quality tests
│   └── dbt_project.yml
├── warehouse/              # Warehouse schema & loaders
│   ├── schema.sql          # DDL for all tables
│   └── loader.py           # Data loader utilities
├── orchestration/          # Airflow DAGs
│   ├── dags/
│   │   ├── full_pipeline_dag.py     # Master pipeline DAG
│   │   ├── ingestion_dag.py         # Ingestion-only DAG
│   │   └── transformation_dag.py    # dbt transformation DAG
│   └── plugins/
├── monitoring/             # Data quality & observability
│   ├── great_expectations/ # GE data quality suites
│   ├── prometheus/         # Metrics config
│   └── alerts.py           # Custom alerting logic
├── tests/                  # Unit & integration tests
│   ├── test_ingestion.py
│   ├── test_transformations.py
│   └── test_pipeline_e2e.py
├── configs/                # Configuration files
│   ├── pipeline_config.yaml
│   └── connections.yaml
├── .github/workflows/      # CI/CD pipelines
│   └── pipeline_ci.yml
├── docker-compose.yml      # Full local stack
├── Makefile                # Developer convenience commands
├── requirements.txt        # Python dependencies
└── README.md
```

---

## ⚡ Quick Start

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Make

### 1. Clone & Configure
```bash
git clone https://github.com/YOUR_USERNAME/data-pipeline-project.git
cd data-pipeline-project
cp configs/connections.yaml.example configs/connections.yaml
# Edit configs/connections.yaml with your credentials
```

### 2. Start the Full Stack
```bash
make up
# This starts: Airflow, Kafka, MinIO, PostgreSQL, Grafana, Prometheus
```

### 3. Run the Pipeline
```bash
# Trigger full ingestion
make ingest

# Run dbt transformations
make transform

# Run end-to-end
make pipeline
```

### 4. Access UIs
| Service | URL | Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| Grafana | http://localhost:3000 | admin / admin |
| Kafka UI | http://localhost:8090 | — |

---

## 🔄 Pipeline Stages

### Stage 1: Ingestion
- Pulls data from REST APIs with retry logic and rate limiting
- Captures database changes via CDC (Debezium)
- Streams events through Kafka topics
- Lands raw data as Parquet files in MinIO data lake

### Stage 2: Transformation (Bronze → Silver → Gold)
- **Bronze**: Raw data with timestamps, minimal cleaning
- **Silver**: Standardized schemas, deduplication, type casting
- **Gold**: Business-ready aggregates, KPIs, denormalized marts

### Stage 3: Data Quality
- Great Expectations suites validate schema and values
- dbt tests enforce referential integrity and uniqueness
- Alerts fire on quality failures before data reaches Gold layer

### Stage 4: Loading
- Incrementally loads Silver/Gold into the data warehouse
- Supports full-refresh and incremental strategies
- Maintains SCD Type 2 for slowly changing dimensions

### Stage 5: Orchestration
- Airflow DAGs schedule and monitor all pipeline stages
- SLA miss alerts via Slack/email
- Automatic retries with exponential backoff

---

## 🧪 Testing

```bash
# Run unit tests
make test

# Run with coverage
make test-coverage

# Run integration tests (requires Docker stack)
make test-integration
```

---

## 📊 Monitoring & Observability

- **Pipeline metrics**: DAG run times, task success rates, record counts
- **Data quality metrics**: Null rates, schema drift, row counts
- **Infrastructure metrics**: Kafka lag, CPU/memory usage
- Dashboards pre-built in Grafana (`monitoring/dashboards/`)

---

## 🚀 CI/CD

GitHub Actions pipeline runs on every PR:
1. Linting (flake8, black)
2. Unit tests
3. dbt model compilation check
4. Docker build validation
5. Integration test suite

---

## 📖 Documentation

- [Architecture Deep Dive](docs/architecture.md)
- [Ingestion Layer](docs/ingestion.md)
- [dbt Models Guide](docs/transformations.md)
- [Airflow DAGs](docs/orchestration.md)
- [Monitoring Setup](docs/monitoring.md)
- [Contributing Guide](CONTRIBUTING.md)

---

## 🤝 Contributing

Pull requests welcome! See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines.

---

## 📄 License

MIT License — see [LICENSE](LICENSE)
