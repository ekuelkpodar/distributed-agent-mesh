# Distributed Agent Mesh - Makefile
# ==================================

.PHONY: help install dev-install test test-unit test-integration test-chaos test-load \
        lint format type-check clean infra-up infra-down infra-logs \
        couchdb-up couchdb-down nats-up nats-down obs-up obs-down \
        run-coordinator run-workers docker-build

# Default target
help:
	@echo "Distributed Agent Mesh - Available Commands"
	@echo "============================================"
	@echo ""
	@echo "Setup:"
	@echo "  make install        - Install production dependencies"
	@echo "  make dev-install    - Install development dependencies"
	@echo ""
	@echo "Testing:"
	@echo "  make test           - Run all tests"
	@echo "  make test-unit      - Run unit tests only"
	@echo "  make test-integration - Run integration tests"
	@echo "  make test-chaos     - Run chaos engineering tests"
	@echo "  make test-load      - Run load/performance tests"
	@echo ""
	@echo "Code Quality:"
	@echo "  make lint           - Run linters"
	@echo "  make format         - Format code with black/isort"
	@echo "  make type-check     - Run mypy type checker"
	@echo ""
	@echo "Infrastructure:"
	@echo "  make infra-up       - Start all infrastructure (CouchDB, NATS, Observability)"
	@echo "  make infra-down     - Stop all infrastructure"
	@echo "  make infra-logs     - View infrastructure logs"
	@echo "  make couchdb-up     - Start CouchDB cluster only"
	@echo "  make nats-up        - Start NATS cluster only"
	@echo "  make obs-up         - Start observability stack only"
	@echo ""
	@echo "Running:"
	@echo "  make run-coordinator - Start coordinator agent"
	@echo "  make run-workers     - Start worker agents"
	@echo ""
	@echo "Utilities:"
	@echo "  make clean          - Clean generated files"
	@echo "  make docker-build   - Build Docker image"

# =============================================================================
# Setup
# =============================================================================

install:
	pip install -e .

dev-install:
	pip install -e ".[dev]"

# =============================================================================
# Testing
# =============================================================================

test:
	pytest tests/ -v --cov=agents --cov=coordination --cov=storage --cov=messaging --cov=observability

test-unit:
	pytest tests/ -v --ignore=tests/test_distributed_coordination.py --ignore=tests/test_network_partition.py --ignore=tests/test_byzantine_agents.py --ignore=tests/chaos --ignore=tests/performance

test-integration:
	pytest tests/test_distributed_coordination.py tests/test_network_partition.py tests/test_byzantine_agents.py -v

test-chaos:
	python tests/chaos/partition_simulator.py --duration 60

test-load:
	python tests/performance/load_test.py --agents 100

# =============================================================================
# Code Quality
# =============================================================================

lint:
	black --check agents coordination storage messaging observability tests
	isort --check-only agents coordination storage messaging observability tests

format:
	black agents coordination storage messaging observability tests
	isort agents coordination storage messaging observability tests

type-check:
	mypy agents coordination storage messaging observability

# =============================================================================
# Infrastructure
# =============================================================================

NETWORK_NAME := agent-mesh

create-network:
	@docker network inspect $(NETWORK_NAME) >/dev/null 2>&1 || docker network create $(NETWORK_NAME)

infra-up: create-network couchdb-up nats-up obs-up
	@echo "All infrastructure started!"
	@echo "CouchDB: http://localhost:5984/_utils (admin/password)"
	@echo "NATS: http://localhost:8222"
	@echo "Jaeger: http://localhost:16686"
	@echo "Prometheus: http://localhost:9090"
	@echo "Grafana: http://localhost:3000 (admin/admin)"

infra-down:
	cd infrastructure/couchdb && docker-compose down
	cd infrastructure/nats && docker-compose down
	cd infrastructure/observability && docker-compose down
	docker network rm $(NETWORK_NAME) 2>/dev/null || true

infra-logs:
	@echo "=== CouchDB Logs ===" && docker-compose -f infrastructure/couchdb/docker-compose.yml logs --tail=50
	@echo "=== NATS Logs ===" && docker-compose -f infrastructure/nats/docker-compose.yml logs --tail=50
	@echo "=== Observability Logs ===" && docker-compose -f infrastructure/observability/docker-compose.yml logs --tail=50

couchdb-up: create-network
	cd infrastructure/couchdb && docker-compose up -d
	@echo "Waiting for CouchDB to start..."
	@sleep 5
	@python scripts/setup_couchdb_replication.py || echo "Run 'python scripts/setup_couchdb_replication.py' manually"

couchdb-down:
	cd infrastructure/couchdb && docker-compose down

nats-up: create-network
	cd infrastructure/nats && docker-compose up -d
	@echo "Waiting for NATS to start..."
	@sleep 3
	@python scripts/setup_nats_streams.py || echo "Run 'python scripts/setup_nats_streams.py' manually"

nats-down:
	cd infrastructure/nats && docker-compose down

obs-up: create-network
	cd infrastructure/observability && docker-compose up -d
	@echo "Observability stack started"

obs-down:
	cd infrastructure/observability && docker-compose down

# =============================================================================
# Running Agents
# =============================================================================

run-coordinator:
	python examples/run_coordinator.py

run-workers:
	python examples/run_workers.py --count 10

# =============================================================================
# Utilities
# =============================================================================

clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".mypy_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name ".coverage" -delete 2>/dev/null || true
	rm -rf htmlcov/ dist/ build/ 2>/dev/null || true

docker-build:
	docker build -t distributed-agent-mesh:latest .

# =============================================================================
# Health Checks
# =============================================================================

health-check:
	@echo "Checking CouchDB..."
	@curl -s http://localhost:5984/ | python -m json.tool || echo "CouchDB not running"
	@echo ""
	@echo "Checking NATS..."
	@curl -s http://localhost:8222/varz | python -m json.tool | head -20 || echo "NATS not running"
	@echo ""
	@echo "Checking Jaeger..."
	@curl -s http://localhost:16686/ > /dev/null && echo "Jaeger is running" || echo "Jaeger not running"
	@echo ""
	@echo "Checking Prometheus..."
	@curl -s http://localhost:9090/-/healthy && echo " - Prometheus is healthy" || echo "Prometheus not running"
	@echo ""
	@echo "Checking Grafana..."
	@curl -s http://localhost:3000/api/health | python -m json.tool || echo "Grafana not running"
