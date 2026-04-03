.PHONY: help up down ingest transform test test-coverage lint clean pipeline

# ─────────────────────────────────────────────────────────────────────────────
# Scalable Data Engineering Pipeline — Makefile
# ─────────────────────────────────────────────────────────────────────────────

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

# ─── Infrastructure ───────────────────────────────────────────────────────────

up: ## Start the full local stack (Airflow, Kafka, MinIO, Postgres, Grafana)
	docker compose up -d
	@echo "⏳ Waiting for services..."
	@sleep 15
	@echo ""
	@echo "✅ Stack is up!"
	@echo "  Airflow:   http://localhost:8080  (admin/admin)"
	@echo "  MinIO:     http://localhost:9001  (minioadmin/minioadmin)"
	@echo "  Grafana:   http://localhost:3000  (admin/admin)"
	@echo "  Kafka UI:  http://localhost:8090"

down: ## Stop all services
	docker compose down

logs: ## Tail all service logs
	docker compose logs -f

restart: down up ## Restart the full stack

# ─── Pipeline ─────────────────────────────────────────────────────────────────

ingest: ## Run data ingestion
	@echo "🔄 Running ingestion..."
	python -m ingestion.api_ingestor
	@echo "✅ Ingestion complete"

transform: ## Run dbt transformations (Bronze → Silver → Gold)
	@echo "🔄 Running dbt transformations..."
	cd transformation && dbt run --profiles-dir . --target dev
	@echo "✅ Transformations complete"

dbt-test: ## Run dbt data quality tests
	cd transformation && dbt test --profiles-dir . --target dev

dbt-docs: ## Generate and serve dbt docs
	cd transformation && dbt docs generate && dbt docs serve

pipeline: ingest transform dbt-test ## Run full pipeline end-to-end

# ─── Testing ──────────────────────────────────────────────────────────────────

test: ## Run unit tests
	pytest tests/test_ingestion.py tests/test_transformations.py -v --tb=short

test-coverage: ## Run tests with coverage report
	pytest tests/ -v --tb=short \
		--cov=ingestion --cov=warehouse \
		--cov-report=term-missing \
		--cov-report=html:htmlcov \
		--cov-fail-under=80
	@echo "📊 Coverage report: htmlcov/index.html"

test-integration: ## Run integration tests (requires Docker stack)
	pytest tests/test_pipeline_e2e.py -v --tb=short

# ─── Code Quality ─────────────────────────────────────────────────────────────

lint: ## Run all linting checks
	black --check ingestion/ orchestration/ warehouse/ tests/
	isort --check-only ingestion/ tests/
	flake8 ingestion/ orchestration/ tests/ --max-line-length=100
	@echo "✅ All linting passed"

format: ## Auto-format code
	black ingestion/ orchestration/ warehouse/ tests/
	isort ingestion/ tests/

# ─── Utilities ────────────────────────────────────────────────────────────────

install: ## Install Python dependencies
	pip install -r requirements.txt

clean: ## Remove build artifacts and caches
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete
	rm -rf .pytest_cache htmlcov .coverage transformation/target

schema: ## Apply warehouse schema to local Postgres
	docker compose exec postgres psql -U airflow -d airflow -f /docker-entrypoint-initdb.d/schema.sql

status: ## Show running services
	docker compose ps
