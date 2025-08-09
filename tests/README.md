# Test Suite for BTC Price Sentiment System

This directory contains comprehensive tests for the Bitcoin Price & Sentiment Forecast Pipeline.

## 📋 Test Structure

```
tests/
├── __init__.py              # Test package initialization
├── conftest.py              # Pytest configuration and fixtures
├── test_database.py         # Database operations and caching tests
├── test_api_scheduler.py    # API scheduler service tests
├── test_model_service.py    # Prophet model and prediction tests
├── test_dashboard.py        # Streamlit dashboard tests
├── test_kafka_components.py # Kafka producers and consumers tests
└── README.md               # This file
```

## 🚀 Running Tests

### Prerequisites

1. **Install test dependencies:**
   ```bash
   pip install -r requirements-test.txt
   ```

2. **Set up environment variables:**
   ```bash
   cp .env.example .env
   # Edit .env with your test configuration
   ```

### Basic Test Commands

```bash
# Run all tests
make test

# Run unit tests only
make test-unit

# Run integration tests only
make test-integration

# Run tests with coverage report
make test-coverage

# Run all tests with full reporting
make test-all
```

### Specific Test Categories

```bash
# Database tests
pytest tests/test_database.py -v

# API scheduler tests  
pytest tests/test_api_scheduler.py -v

# Model service tests
pytest tests/test_model_service.py -v

# Dashboard tests
pytest tests/test_dashboard.py -v

# Kafka tests
pytest tests/test_kafka_components.py -v
```

### Test Markers

Tests are organized using pytest markers:

```bash
# Run only unit tests (fast, isolated)
pytest -m "unit"

# Run only integration tests (require external services)
pytest -m "integration"

# Run database-related tests
pytest -m "database"

# Run Kafka-related tests
pytest -m "kafka"

# Run model-related tests
pytest -m "model"

# Run API-related tests
pytest -m "api"
```

## 🧪 Test Categories

### 1. Unit Tests
- **Fast execution** (< 1 second each)
- **Isolated** (no external dependencies)
- **Mocked services** (database, Kafka, APIs)
- **High coverage** of business logic

### 2. Integration Tests
- **Real service interaction** (database, Kafka)
- **End-to-end workflows**
- **Slower execution** (marked with `@pytest.mark.integration`)
- **Require test environment setup**

### 3. Database Tests (`test_database.py`)
- Database connection handling
- CRUD operations
- Data caching logic
- Error handling and recovery
- Connection pooling

### 4. API Scheduler Tests (`test_api_scheduler.py`)
- Alpha Vantage API integration
- Rate limiting logic  
- Data fetching and parsing
- Error handling and retries
- Database storage

### 5. Model Service Tests (`test_model_service.py`)
- Prophet model training
- Prediction generation
- Feature engineering
- Model performance
- FastAPI endpoints

### 6. Dashboard Tests (`test_dashboard.py`)
- Streamlit components
- Data visualization
- Real-time updates
- Error handling
- UI responsiveness

### 7. Kafka Tests (`test_kafka_components.py`)
- Producer functionality
- Consumer functionality
- Message serialization
- Topic management
- Error handling

## 📊 Test Coverage

Current test coverage targets:

- **Overall Coverage**: 70%+ (enforced by pytest-cov)
- **Critical Components**: 90%+
  - Database operations
  - API scheduler
  - Model service core logic
- **UI Components**: 60%+
  - Dashboard functionality

### Generate Coverage Report

```bash
# Terminal coverage report
pytest --cov=docker --cov-report=term-missing

# HTML coverage report
pytest --cov=docker --cov-report=html
# Open htmlcov/index.html in browser

# XML coverage report (for CI/CD)
pytest --cov=docker --cov-report=xml
```

## 🔧 Test Configuration

### Environment Variables for Testing

```bash
# Database
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=test_btc_db
POSTGRES_USER=test_user
POSTGRES_PASSWORD=test_password

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# API (use test key for integration tests)
ALPHAVANTAGE_KEY=demo  # or your test API key
```

### Test Data and Fixtures

The `conftest.py` file provides:

- **Database fixtures**: Mock connections and sample data
- **Kafka fixtures**: Mock producers and consumers  
- **Sample data**: BTC prices, news sentiment, forecasts
- **Environment setup**: Test configuration

## 🐛 Debugging Tests

### Verbose Output
```bash
pytest tests/ -v -s  # -s shows print statements
```

### Run Specific Test
```bash
pytest tests/test_database.py::TestDatabaseManager::test_connection_success -v
```

### Debug Mode
```bash
pytest tests/ --pdb  # Drop into debugger on failure
```

### Show Warnings
```bash
pytest tests/ --disable-warnings  # Hide warnings
pytest tests/ -v --tb=short       # Short traceback format
```

## 🚦 Continuous Integration

### GitHub Actions Integration

```yaml
name: Test Suite
on: [push, pull_request]
jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Set up Python
        uses: actions/setup-python@v4
        with:
          python-version: '3.10'
      - name: Install dependencies
        run: pip install -r requirements-test.txt
      - name: Run tests
        run: make ci-test
      - name: Upload coverage
        uses: codecov/codecov-action@v3
```

### Pre-commit Hooks

```bash
# Install pre-commit
pip install pre-commit

# Set up hooks
pre-commit install

# Run manually
pre-commit run --all-files
```

## 📈 Performance Testing

### Benchmark Tests
```bash
# Run performance benchmarks
pytest tests/ --benchmark-only

# Compare performance
pytest tests/ --benchmark-compare
```

### Load Testing
```bash
# Test with multiple workers
pytest tests/ -n 4  # Requires pytest-xdist
```

## 🔒 Security Testing

```bash
# Security vulnerability scanning
bandit -r docker/ -f json -o security-report.json

# Dependency vulnerability check
safety check -r requirements-test.txt
```

## ❌ Common Issues and Solutions

### 1. Import Errors
```bash
# Add project root to PYTHONPATH
export PYTHONPATH=$PYTHONPATH:$(pwd)
pytest tests/
```

### 2. Database Connection Issues
```bash
# Ensure PostgreSQL is running
docker compose up postgres -d
pytest tests/test_database.py -m "not integration"  # Skip integration tests
```

### 3. Kafka Connection Issues
```bash
# Start Kafka services
docker compose up kafka zookeeper -d
pytest tests/test_kafka_components.py -m "not integration"
```

### 4. Prophet Model Issues
```bash
# Prophet has system dependencies
# On Ubuntu/Debian:
sudo apt-get install python3-dev build-essential
pip install prophet

# On macOS:
brew install gcc
pip install prophet
```

### 5. Memory Issues with Large Tests
```bash
# Run tests with memory profiling
pytest tests/ --profile

# Limit parallel execution
pytest tests/ -n 2  # Instead of -n auto
```

## 📚 Best Practices

### 1. Test Organization
- **One test file per module**
- **Group related tests in classes**
- **Use descriptive test names**
- **Follow AAA pattern** (Arrange, Act, Assert)

### 2. Test Data
- **Use fixtures for reusable data**
- **Create realistic test data**
- **Avoid hardcoded values**
- **Clean up after tests**

### 3. Mocking
- **Mock external services**
- **Keep mocks simple**
- **Test mock behavior**
- **Use appropriate mock types**

### 4. Assertions
- **Use specific assertions**
- **Test both happy and error paths**
- **Verify side effects**
- **Check edge cases**

## 🤝 Contributing

### Adding New Tests

1. **Create test file**: `test_new_feature.py`
2. **Add appropriate markers**: `@pytest.mark.unit` or `@pytest.mark.integration`
3. **Write comprehensive tests**: Happy path, error cases, edge cases
4. **Update this README**: Document new test categories
5. **Ensure coverage**: Aim for 80%+ coverage on new code

### Test Naming Convention

```python
def test_function_name_expected_behavior():
    """Test description explaining what is being tested"""
    pass

# Examples:
def test_store_btc_data_success():
    """Test successful storage of BTC price data"""
    
def test_fetch_api_data_rate_limit_error():
    """Test API fetch handling when rate limit is exceeded"""
```

---

For questions or issues with the test suite, please check the [main README](../README.md) or create an issue in the repository.