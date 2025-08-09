# Makefile for BTC Price Sentiment System

.PHONY: help install test test-unit test-integration test-coverage test-all clean lint format docker-build docker-up docker-down

# Default target
help:
	@echo "Available commands:"
	@echo "  install          Install test dependencies"
	@echo "  test             Run all tests"
	@echo "  test-unit        Run unit tests only"
	@echo "  test-integration Run integration tests only"
	@echo "  test-coverage    Run tests with coverage report"
	@echo "  test-all         Run all tests with coverage and reports"
	@echo "  lint             Run code linting"
	@echo "  format           Format code with black and isort"
	@echo "  clean            Clean up test artifacts"
	@echo "  docker-build     Build Docker images"
	@echo "  docker-up        Start Docker services"
	@echo "  docker-down      Stop Docker services"

# Install test dependencies
install:
	pip install -r requirements-test.txt

# Run basic tests
test:
	pytest tests/ -v

# Run unit tests only
test-unit:
	pytest tests/ -v -m "not integration"

# Run integration tests only
test-integration:
	pytest tests/ -v -m "integration"

# Run tests with coverage
test-coverage:
	pytest tests/ --cov=docker --cov-report=term-missing --cov-report=html

# Run all tests with full reporting
test-all:
	pytest tests/ --cov=docker --cov-report=term-missing --cov-report=html --html=htmlcov/report.html --self-contained-html

# Run specific test categories
test-database:
	pytest tests/ -v -m "database"

test-kafka:
	pytest tests/ -v -m "kafka"

test-model:
	pytest tests/ -v -m "model"

test-api:
	pytest tests/ -v -m "api"

# Code quality
lint:
	flake8 docker/ tests/
	mypy docker/ --ignore-missing-imports

format:
	black docker/ tests/
	isort docker/ tests/

# Clean up
clean:
	rm -rf .pytest_cache/
	rm -rf htmlcov/
	rm -rf .coverage
	rm -rf coverage.xml
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

# Docker commands
docker-build:
	docker compose build

docker-up:
	docker compose up -d

docker-down:
	docker compose down

docker-logs:
	docker compose logs -f

docker-clean:
	docker compose down --volumes --remove-orphans
	docker system prune -f

# Development commands
dev-setup: install
	@echo "Setting up development environment..."
	@echo "Creating .env file if it doesn't exist..."
	@if [ ! -f .env ]; then \
		echo "ALPHAVANTAGE_KEY=your_api_key_here" > .env; \
		echo "POSTGRES_PASSWORD=btc_secure_password_2024" >> .env; \
		echo "POSTGRES_DB=postgres" >> .env; \
		echo "POSTGRES_USER=btc_app" >> .env; \
		echo "POSTGRES_HOST=localhost" >> .env; \
		echo "POSTGRES_PORT=5432" >> .env; \
		echo "KAFKA_BOOTSTRAP_SERVERS=kafka:9092" >> .env; \
		echo ".env file created. Please update with your actual API key."; \
	fi

# CI/CD commands
ci-test:
	pytest tests/ --cov=docker --cov-report=xml --junitxml=junit.xml

ci-lint:
	flake8 docker/ tests/ --output-file=flake8-report.txt || true
	mypy docker/ --ignore-missing-imports --junit-xml=mypy-report.xml || true

# Database commands
db-test-setup:
	@echo "Setting up test database..."
	# This would set up a test PostgreSQL instance
	
db-test-teardown:
	@echo "Tearing down test database..."
	# This would clean up test database

# Performance testing
test-performance:
	pytest tests/ -v --benchmark-only

# Security testing
test-security:
	bandit -r docker/ -f json -o security-report.json || true

# All quality checks
quality: lint test-coverage
	@echo "All quality checks completed"