#!/usr/bin/env bash
# setup_github.sh
# Run this script to initialize the Git repo and push to your GitHub account.
# Usage: bash setup_github.sh YOUR_GITHUB_USERNAME

set -e

USERNAME=${1:-"YOUR_GITHUB_USERNAME"}
REPO_NAME="scalable-data-pipeline"

echo "═══════════════════════════════════════════════════════════"
echo "  Setting up GitHub repository for: $USERNAME"
echo "═══════════════════════════════════════════════════════════"

# 1. Initialize Git repo
git init
git add .
git commit -m "feat: initial commit — Scalable End-to-End Data Engineering Pipeline

- Ingestion layer: REST API ingestor with rate limiting, Kafka producer, S3 uploader
- Transformation: dbt Bronze → Silver → Gold pipeline
- Warehouse: PostgreSQL schema with raw/bronze/silver/gold schemas
- Orchestration: Apache Airflow DAG with full pipeline orchestration
- Monitoring: Prometheus + Grafana stack
- CI/CD: GitHub Actions pipeline with lint, tests, dbt compile, deploy
- Docker Compose: Full local dev stack (Airflow, Kafka, MinIO, Postgres, Grafana)
- Unit tests: pytest suite with >80% coverage"

# 2. Rename branch to main
git branch -M main

# 3. Create GitHub repo using GitHub CLI (gh)
echo ""
echo "Creating GitHub repository '$REPO_NAME'..."
gh repo create "$REPO_NAME" \
  --public \
  --description "Production-grade scalable data engineering pipeline: Ingestion → Data Lake → dbt → Warehouse → Airflow Orchestration" \
  --source=. \
  --remote=origin \
  --push

echo ""
echo "✅ SUCCESS! Your repository is live at:"
echo "   https://github.com/$USERNAME/$REPO_NAME"
echo ""
echo "📌 Share this URL with recruiters:"
echo "   https://github.com/$USERNAME/$REPO_NAME"
echo "═══════════════════════════════════════════════════════════"
