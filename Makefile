# MygramDB Makefile
# Convenience wrapper for CMake build system

.PHONY: help setup build test test-fast test-slow test-load test-all test-mysql test-large-dump test-full test-sequential test-verbose clean rebuild install uninstall format format-check lint lint-diff lint-diff-main configure run surface-snapshot spec-check e2e-test e2e-test-smoke e2e-test-load e2e-test-cleanup e2e-lint e2e-format e2e-fix e2e-benchmark docker-build docker-up docker-down docker-logs docker-test bench-up bench-down bench-logs docker-dev-build docker-dev-shell docker-build-linux docker-test-linux docker-lint-linux docker-lint-diff-linux docker-format-check-linux docker-clean-linux docker-ci-check pkg-rpm-el9 pkg-rpm-el10 pkg-rpm-all pkg-deb-jammy pkg-deb-noble pkg-deb-all pkg-all pkg-test-rpm-el9 pkg-test-rpm-el10 pkg-test-deb-jammy pkg-test-deb-noble pkg-verify-rpm-el9 pkg-verify-rpm-el10 pkg-verify-deb-jammy pkg-verify-deb-noble pkg-verify-all

# Build directory
BUILD_DIR := build

# Install prefix (can be overridden: make PREFIX=/opt/mygramdb install)
PREFIX ?= /usr/local

# clang-format command (can be overridden: make CLANG_FORMAT=clang-format-18 format)
CLANG_FORMAT ?= clang-format

# Python tool runner for e2e. Prefer rye when installed; fall back to PATH tools.
E2E_PY_RUN := $(shell command -v rye >/dev/null 2>&1 && echo "rye run" || true)
E2E_PYTHON := $(if $(E2E_PY_RUN),$(E2E_PY_RUN) python,python3)

# Test options (can be overridden)
TEST_JOBS ?= 4          # Parallel jobs for tests (make test TEST_JOBS=2)
TEST_VERBOSE ?= 0       # Verbose output (make test TEST_VERBOSE=1)
TEST_DEBUG ?= 0         # Debug output (make test TEST_DEBUG=1)
NPROC ?= $(shell command -v nproc >/dev/null 2>&1 && nproc || sysctl -n hw.ncpu 2>/dev/null || echo 4)

# MySQL password for benchmark (can be overridden: make MYSQL_PASSWORD=secret bench-run)
MYSQL_PASSWORD ?= mygramdb

# Benchmark stack image and host ports (override to run beside other stacks)
BENCH_MYGRAMDB_IMAGE_DEFAULT := ghcr.io/libraz/mygram-db:latest
BENCH_MYGRAMDB_IMAGE ?= $(BENCH_MYGRAMDB_IMAGE_DEFAULT)
BENCH_MYSQL_PORT ?= 3306
BENCH_MYGRAMDB_PORT ?= 11016
# memory.verify_text for the MygramDB container; empty keeps the entrypoint default
BENCH_VERIFY_TEXT ?=
# bench-run options; empty keeps benchmark.py's defaults (levels 1,2,4,8,16, no JSON file)
BENCH_CONCURRENCY_LEVELS ?=
BENCH_JSON_OUTPUT ?=
# The stack is its own compose project. Without -p, .env's COMPOSE_PROJECT_NAME puts it in
# the dev stack's project, where the shared service name `mysql` replaces the dev container;
# COMPOSE_PROJECT_NAME also outranks a top-level name:, so only -p holds.
BENCH_COMPOSE = BENCH_MYGRAMDB_IMAGE=$(BENCH_MYGRAMDB_IMAGE) BENCH_MYSQL_PORT=$(BENCH_MYSQL_PORT) \
	BENCH_MYGRAMDB_PORT=$(BENCH_MYGRAMDB_PORT) BENCH_VERIFY_TEXT=$(BENCH_VERIFY_TEXT) docker compose -p mygramdb-bench -f docker-compose.bench.yml

# Local libmybinlog checkout to build against instead of the pinned fetch
MYBINLOG_SOURCE_DIR ?=
export MYBINLOG_SOURCE_DIR

# Default target
.DEFAULT_GOAL := build

help:
	@echo "MygramDB Build System"
	@echo ""
	@echo "Available targets:"
	@echo "  make build          - Build the project (default)"
	@echo "  make test           - Run tests excluding SLOW (configurable with TEST_JOBS, TEST_VERBOSE, TEST_DEBUG)"
	@echo "  make test-fast      - Run tests excluding SLOW label (same as test, explicit name)"
	@echo "  make test-slow      - Run only SLOW-labeled tests"
	@echo "  make test-all       - Run ALL tests including SLOW"
	@echo "  make test-mysql     - Run opt-in MySQL integration tests (requires Docker)"
	@echo "  make test-large-dump - Run opt-in large dump restore test"
	@echo "  make test-full      - Run all tests with full parallelism (same as TEST_JOBS=\$$(nproc))"
	@echo "  make test-sequential - Run tests sequentially (same as TEST_JOBS=1)"
	@echo "  make test-verbose   - Run tests with verbose output (same as TEST_VERBOSE=1)"
	@echo "  make clean          - Clean build directory"
	@echo "  make rebuild        - Clean and rebuild"
	@echo "  make install        - Install binaries and files"
	@echo "  make uninstall      - Uninstall binaries and files"
	@echo "  make setup          - Set up development environment (git hooks)"
	@echo "  make format         - Format C++ and fix/format E2E Python"
	@echo "  make format-check   - Check code formatting (CI)"
	@echo "  make lint           - Check all code with clang-tidy"
	@echo "  make lint-diff      - Check only changed files with clang-tidy (fast)"
	@echo "  make lint-diff-main - Check files changed from main branch (recommended for CI)"
	@echo "  make configure      - Configure CMake (for changing options)"
	@echo "  make run            - Build and run mygramdb"
	@echo "  make surface-snapshot - Regenerate spec/surface.snapshot.txt from the built binary"
	@echo "  make spec-check     - Verify that every source citation in spec/ still resolves"
	@echo "  make help           - Show this help message"
	@echo ""
	@echo "Test options (override with environment variables):"
	@echo "  TEST_JOBS=N        - Number of parallel test jobs (default: 4, use 1 for sequential)"
	@echo "  TEST_VERBOSE=1     - Enable verbose test output"
	@echo "  TEST_DEBUG=1       - Enable debug test output"
	@echo ""
	@echo "E2E integration tests (MySQL in Docker, MygramDB native):"
	@echo "  make e2e-test         - Run full E2E test suite"
	@echo "  make e2e-test-smoke   - Run only smoke tests"
	@echo "  make e2e-test-load    - Run only load tests"
	@echo "  make e2e-matrix       - Run MySQL/MariaDB E2E version matrix"
	@echo "  make e2e-test-cleanup - Clean up E2E test environment"
	@echo "  make e2e-lint         - Lint E2E Python code"
	@echo "  make e2e-format       - Format E2E Python code"
	@echo "  make e2e-fix          - Fix E2E Python code"
	@echo "  make e2e-benchmark            - Quick MygramDB vs MySQL comparison"
	@echo "  make e2e-benchmark-full       - Full benchmark suite with JSON output"
	@echo "  make e2e-benchmark-saturation - Saturation test (find QPS ceiling)"
	@echo ""
	@echo "Docker targets:"
	@echo "  make docker-build - Build Docker image"
	@echo "  make docker-up    - Start services with docker-compose"
	@echo "  make docker-down  - Stop services with docker-compose"
	@echo "  make docker-logs  - View docker-compose logs"
	@echo "  make docker-test  - Test Docker environment"
	@echo ""
	@echo "Benchmark targets (1.1M Wikipedia dataset):"
	@echo "  make bench-up     - Start benchmark environment (downloads 203MB seed)"
	@echo "  make bench-run    - Run MygramDB vs MySQL FULLTEXT against the stack"
	@echo "  make bench-down   - Stop benchmark environment and remove volumes"
	@echo "  make bench-logs   - View MySQL logs (monitor seed loading progress)"
	@echo "  Overrides: BENCH_MYGRAMDB_IMAGE (a local tag skips its pull), BENCH_MYSQL_PORT, BENCH_MYGRAMDB_PORT,"
	@echo "             BENCH_VERIFY_TEXT (off|ascii|all), BENCH_CONCURRENCY_LEVELS, BENCH_JSON_OUTPUT"
	@echo ""
	@echo "Linux CI testing (Docker-based):"
	@echo "  make docker-dev-build       - Build Linux development image"
	@echo "  make docker-dev-shell       - Interactive shell in Linux container"
	@echo "  make docker-build-linux     - Build project in Linux container"
	@echo "  make docker-test-linux      - Run tests in Linux container"
	@echo "  make docker-lint-linux      - Run clang-tidy on all files in Linux container"
	@echo "  make docker-lint-diff-linux - Run clang-tidy on changed files only (fast, recommended)"
	@echo "  make docker-format-check-linux - Check formatting in Linux container"
	@echo "  make docker-clean-linux     - Clean build in Linux container"
	@echo "  make docker-ci-check        - Run full CI checks (format + build + lint + test)"
	@echo ""
	@echo "Examples:"
	@echo "  make                                  # Build the project"
	@echo "  make test                             # Run tests (j=4, default)"
	@echo "  make test-full                        # Run tests with full parallelism"
	@echo "  make test-sequential                  # Run tests sequentially"
	@echo "  make test-verbose                     # Run tests with verbose output"
	@echo "  make test TEST_JOBS=2                 # Run tests with 2 parallel jobs (custom)"
	@echo "  make test TEST_JOBS=1 TEST_VERBOSE=1  # Sequential verbose tests (combined)"
	@echo "  make install                          # Install to $(PREFIX) (default: /usr/local)"
	@echo "  make PREFIX=/opt/mygramdb install     # Install to custom location"
	@echo "  make CMAKE_OPTIONS=\"-DENABLE_ASAN=ON\" configure  # Enable AddressSanitizer"
	@echo "  make CMAKE_OPTIONS=\"-DENABLE_UBSAN=ON\" configure # Enable UndefinedBehaviorSanitizer"
	@echo "  make CMAKE_OPTIONS=\"-DBUILD_FUZZERS=ON\" configure # Build local fuzz target (not CTest/CI)"
	@echo "  make CMAKE_OPTIONS=\"-DBUILD_TESTS=OFF\" configure # Disable tests"
	@echo "  make docker-up                        # Start Docker environment"
	@echo "  make docker-logs                      # View logs"
	@echo "  make docker-ci-check                  # Run all CI checks in Linux (before git push)"
	@echo "  make docker-build-linux               # Test Linux build locally"
	@echo ""
	@echo "Package building (RPM and DEB):"
	@echo "  make pkg-rpm-el9        - Build RPM for EL9 (current arch)"
	@echo "  make pkg-rpm-el10       - Build RPM for EL10 (current arch)"
	@echo "  make pkg-rpm-all        - Build RPM for EL9+EL10 (current arch)"
	@echo "  make pkg-deb-jammy      - Build DEB for Ubuntu 22.04 (current arch)"
	@echo "  make pkg-deb-noble      - Build DEB for Ubuntu 24.04 (current arch)"
	@echo "  make pkg-deb-all        - Build DEB for Jammy+Noble (current arch)"
	@echo "  make pkg-all            - Build all packages (current arch)"
	@echo "  make pkg-test-rpm-el9   - Basic install test on EL9"
	@echo "  make pkg-test-rpm-el10  - Basic install test on EL10"
	@echo "  make pkg-test-deb-jammy - Basic install test on Ubuntu 22.04"
	@echo "  make pkg-test-deb-noble - Basic install test on Ubuntu 24.04"
	@echo "  make pkg-verify-rpm-el9 - Full verification (install + MySQL + search)"
	@echo "  make pkg-verify-rpm-el10  - Full verification on EL10"
	@echo "  make pkg-verify-deb-jammy - Full verification on Ubuntu 22.04"
	@echo "  make pkg-verify-deb-noble - Full verification on Ubuntu 24.04"
	@echo "  make pkg-verify-all       - Full verification on all distros"

# Configure CMake
configure:
	@mkdir -p $(BUILD_DIR)
	cd $(BUILD_DIR) && cmake -DCMAKE_INSTALL_PREFIX=$(PREFIX) $(CMAKE_OPTIONS) ..

# Build the project
build: configure
	@echo "Building MygramDB..."
	$(MAKE) -C $(BUILD_DIR) -j$(NPROC)
	@echo "Build complete!"

# Run tests with configurable options (excludes SLOW tests by default)
test: build
	@echo "Running tests (jobs=$(TEST_JOBS), verbose=$(TEST_VERBOSE), debug=$(TEST_DEBUG))..."
	@echo "Note: Excluding SLOW and LOAD tests. Use 'make test-all' to run all tests."
	@if [ "$(TEST_JOBS)" = "1" ]; then \
		echo "Running tests sequentially..."; \
	fi
	@cd $(BUILD_DIR) && \
		CTEST_FLAGS="--output-on-failure --parallel $(TEST_JOBS) --label-exclude SLOW|LOAD"; \
		if [ "$(TEST_VERBOSE)" = "1" ]; then CTEST_FLAGS="$$CTEST_FLAGS --verbose"; fi; \
		if [ "$(TEST_DEBUG)" = "1" ]; then CTEST_FLAGS="$$CTEST_FLAGS --debug"; fi; \
		ctest $$CTEST_FLAGS
	@echo "Tests complete!"

# Run ALL tests including SLOW tests
test-all: build
	@echo "Running ALL tests including SLOW tests (jobs=$(TEST_JOBS))..."
	@cd $(BUILD_DIR) && \
		CTEST_FLAGS="--output-on-failure --parallel $(TEST_JOBS)"; \
		if [ "$(TEST_VERBOSE)" = "1" ]; then CTEST_FLAGS="$$CTEST_FLAGS --verbose"; fi; \
		if [ "$(TEST_DEBUG)" = "1" ]; then CTEST_FLAGS="$$CTEST_FLAGS --debug"; fi; \
		ctest $$CTEST_FLAGS
	@echo "All tests complete!"

# Run tests excluding SLOW and LOAD labels (fast feedback during development)
test-fast: build
	@echo "Running fast tests (excluding SLOW/LOAD, jobs=$(TEST_JOBS))..."
	@cd $(BUILD_DIR) && ctest -LE "SLOW|LOAD" --output-on-failure --parallel $(TEST_JOBS)
	@echo "Fast tests complete!"

# Run SLOW tests (concurrency/thread-safety unit tests, ~1-2 min total)
test-slow: build
	@echo "Running SLOW tests (jobs=$(TEST_JOBS))..."
	@cd $(BUILD_DIR) && ctest -L SLOW -LE LOAD --output-on-failure --parallel $(TEST_JOBS)
	@echo "SLOW tests complete!"

# Run LOAD tests (load/stress/benchmark tests, ~5-10 min total)
test-load: build
	@echo "Running LOAD tests..."
	@cd $(BUILD_DIR) && ctest -L LOAD --output-on-failure
	@echo "LOAD tests complete!"

# Run MySQL-backed integration tests against the E2E MySQL service
test-mysql: build
	@echo "Running MySQL integration tests..."
	@set -eu; \
		compose_file="e2e/docker/docker-compose.yml"; \
		compose_project="mygramdb-e2e"; \
		cleanup() { \
			status=$$?; \
			trap - EXIT HUP INT TERM; \
			docker compose -p "$$compose_project" -f "$$compose_file" down -v >/dev/null 2>&1 || true; \
			exit $$status; \
		}; \
		trap cleanup EXIT HUP INT TERM; \
		docker compose -p "$$compose_project" -f "$$compose_file" up -d --wait --wait-timeout 120 mysql; \
		export ENABLE_MYSQL_INTEGRATION_TESTS=1; \
		export MYSQL_HOST=127.0.0.1; \
		export MYSQL_PORT="$${MYSQL_PORT:-23306}"; \
		export MYSQL_USER=root; \
		export MYSQL_PASSWORD="$${MYSQL_TEST_PASSWORD:-test_root_password}"; \
		export MYSQL_DATABASE=testdb; \
		ctest --test-dir $(BUILD_DIR) -R '^(MySQLConnectionIntegrationTest\..*|ConnectionValidateIntegrationTest\..*|InitialLoaderIntegrationTest\..*|DDLSchemaValidatorIntegrationTest\..*|DumpSaveLoadIntegrationTest\..*|BinlogReaderResourceTest\..*|SyncOperationManagerTest\.ConcurrentStartSyncThreadSafe|SyncCancelReplicationTest\.(FailedHandoffRestoresTheReaderPositionOfAStoppedReader|StopDuringCatchupWaitCancelsInsteadOfCompleting))$$' --output-on-failure
	@echo "MySQL integration tests complete!"

# Run the opt-in large dump restore budget test
test-large-dump: build
	@echo "Running large dump restore test..."
	@cd $(BUILD_DIR) && ENABLE_LARGE_DUMP_TESTS=1 \
		ctest -R '^DumpFormatV2Test\.LargeRestoreStaysWithinConfiguredStagingBudget$$' --output-on-failure
	@echo "Large dump restore test complete!"

# Convenience aliases for common test scenarios
test-full:
	@$(MAKE) test-all TEST_JOBS=$(NPROC)

test-sequential:
	@$(MAKE) test TEST_JOBS=1

test-verbose:
	@$(MAKE) test TEST_VERBOSE=1

# Clean build directory
clean:
	@echo "Cleaning build directory..."
	rm -rf $(BUILD_DIR)
	@echo "Clean complete!"

# Rebuild from scratch
rebuild: clean build

# Install binaries and files
install: build
	@echo "Installing MygramDB to $(PREFIX)..."
	$(MAKE) -C $(BUILD_DIR) install
	@echo ""
	@echo "Installation complete!"
	@echo "  Binaries:      $(PREFIX)/bin/mygramdb, $(PREFIX)/bin/mygram-cli"
	@echo "  Config examples:"
	@echo "    - $(PREFIX)/etc/mygramdb/config.yaml.example (full options)"
	@echo "    - $(PREFIX)/etc/mygramdb/config-minimal.yaml (minimal setup)"
	@echo "  Documentation: $(PREFIX)/share/doc/mygramdb/"
	@echo ""
	@echo "To run: $(PREFIX)/bin/mygramdb -c config.yaml"

# Uninstall
uninstall:
	@echo "Uninstalling MygramDB from $(PREFIX)..."
	rm -f $(PREFIX)/bin/mygramdb
	rm -f $(PREFIX)/bin/mygram-cli
	rm -rf $(PREFIX)/etc/mygramdb
	rm -rf $(PREFIX)/share/doc/mygramdb
	@echo "Uninstall complete!"

# Set up development environment
setup:
	@git config core.hooksPath .githooks
	@echo "Git hooks configured (.githooks/pre-commit)"

# Format code with clang-format
format:
	@echo "Formatting code..."
	@find src tests -type f \( -name "*.cpp" -o -name "*.h" \) ! -path "*/build/*" | xargs $(CLANG_FORMAT) -i
	@$(MAKE) e2e-fix
	@echo "Format complete!"

# Check code formatting (CI mode - fails on formatting issues)
format-check:
	@echo "Checking code formatting..."
	@find src tests -type f \( -name "*.cpp" -o -name "*.h" \) ! -path "*/build/*" | xargs $(CLANG_FORMAT) --dry-run --Werror
	@echo "Format check passed!"

# Check code with clang-tidy
lint: format build
	@bash support/dev/run-clang-tidy.sh

# Check only changed files with clang-tidy (fast)
lint-diff: format build
	@bash support/dev/run-clang-tidy.sh --diff

# Check files changed from main branch with clang-tidy
lint-diff-main: format build
	@bash support/dev/run-clang-tidy.sh --diff main

# Build and run mygramdb
run: build
	@echo "Running MygramDB..."
	$(BUILD_DIR)/bin/mygramdb

# Regenerate the external surface golden from the built server binary
surface-snapshot: build
	@echo "Regenerating spec/surface.snapshot.txt..."
	$(BUILD_DIR)/bin/mygramdb --print-surface > spec/surface.snapshot.txt
	@echo "Done. Review the diff before committing."

# Verify that every source citation in spec/ still resolves
spec-check:
	@python3 support/dev/check-spec-citations.py

# Quick test (useful during development)
quick-test: build
	@echo "Running quick test..."
	cd $(BUILD_DIR) && ctest --output-on-failure --parallel $$(nproc) -R "StringUtils|Config"

# ============================================================================
# E2E Integration Tests
# ============================================================================

.PHONY: e2e-test e2e-test-smoke e2e-test-load e2e-matrix e2e-test-cleanup e2e-lint e2e-format e2e-fix e2e-benchmark e2e-benchmark-full e2e-benchmark-saturation

# Run full e2e test suite (requires Docker)
e2e-test:
	@echo "Running E2E test suite..."
	@bash e2e/run-all.sh

# Run only smoke tests
e2e-test-smoke:
	@echo "Running E2E smoke tests..."
	@bash e2e/run-all.sh -m smoke

# Run only load tests
e2e-test-load:
	@echo "Running E2E load tests..."
	@bash e2e/run-all.sh -m load

# Run the MySQL/MariaDB version matrix. The default e2e-test target skips
# mariadb_only tests because it uses the MySQL fixture.
e2e-matrix:
	@echo "Running MySQL/MariaDB E2E matrix..."
	@bash e2e/run-matrix.sh

# Clean up e2e test environment
e2e-test-cleanup:
	@echo "Cleaning up E2E test environment..."
	docker compose -p mygramdb-e2e -f e2e/docker/docker-compose.yml down -v 2>/dev/null || true
	@echo "E2E cleanup complete!"

# Lint e2e Python code
e2e-lint:
	@echo "Linting E2E Python code..."
	cd e2e && $(E2E_PY_RUN) ruff check . && $(E2E_PY_RUN) mypy .

# Format e2e Python code
e2e-format:
	@echo "Formatting E2E Python code..."
	cd e2e && $(E2E_PY_RUN) ruff format .

# Fix e2e Python code
e2e-fix:
	@echo "Fixing E2E Python code..."
	cd e2e && $(E2E_PY_RUN) ruff check --fix . && $(E2E_PY_RUN) ruff format .

# Benchmark suite: quick comparison (1, 4, 16 concurrency x 5s)
e2e-benchmark:
	@echo "Running benchmark suite (quick mode)..."
	cd e2e && $(E2E_PYTHON) benchmark_suite.py --mode quick --compare

# Benchmark suite: full comparison (7 levels x 15s)
e2e-benchmark-full:
	@echo "Running full benchmark suite..."
	cd e2e && $(E2E_PYTHON) benchmark_suite.py --mode standard --compare --json-output results/benchmark.json

# Benchmark suite: saturation test
e2e-benchmark-saturation:
	@echo "Running saturation benchmark..."
	cd e2e && $(E2E_PYTHON) benchmark_suite.py --mode saturation --target mygramdb

# Docker targets
docker-build:
	@echo "Building Docker image..."
	docker build -t mygramdb:latest .
	@echo "Docker image built successfully!"

docker-up:
	@echo "Starting Docker services..."
	docker-compose up -d
	@echo "Services started!"
	@echo "Run 'make docker-logs' to view logs"

docker-down:
	@echo "Stopping Docker services..."
	docker-compose down
	@echo "Services stopped!"

docker-logs:
	@echo "Viewing Docker logs (Ctrl+C to exit)..."
	docker-compose logs -f

docker-test:
	@echo "Testing Docker environment..."
	@echo ""
	@echo "1. Checking if .env file exists..."
	@if [ ! -f .env ]; then \
		echo "   WARNING: .env file not found. Copying from .env.example..."; \
		cp .env.example .env; \
		echo "   Please edit .env and update passwords before running docker-up"; \
	else \
		echo "   OK: .env file found"; \
	fi
	@echo ""
	@echo "2. Building Docker image..."
	docker build -t mygramdb:test .
	@echo ""
	@echo "3. Testing entrypoint script..."
	docker run --rm -e MYSQL_HOST=testhost -e MYSQL_PASSWORD=entrypoint-smoke-test mygramdb:test test-config
	@echo ""
	@echo "Docker environment test completed!"
	@echo "Run 'make docker-up' to start the full environment"

# ============================================================================
# Benchmark Environment (1.1M Wikipedia dataset)
# ============================================================================

bench-up:
	@docker compose version >/dev/null 2>&1 || { echo "Error: 'docker compose' is required. Install Docker Desktop: https://docs.docker.com/get-docker/"; exit 1; }
	@echo "Pulling the latest benchmark images..."
	@# An overridden image may exist only locally, so only the default one is pulled.
	$(BENCH_COMPOSE) pull $(if $(filter $(BENCH_MYGRAMDB_IMAGE_DEFAULT),$(BENCH_MYGRAMDB_IMAGE)),,mysql)
	@echo "Starting benchmark environment (1.1M Wikipedia dataset)..."
	@echo "First run downloads a 225MB seed file. This may take a few minutes."
	@echo ""
	$(BENCH_COMPOSE) up -d
	@echo ""
	@echo "MySQL is loading seed data in the background."
	@echo "Run 'make bench-logs' to monitor progress."

# The password reaches benchmark.py through the environment, never argv.
bench-run: export MYSQL_PWD = $(MYSQL_PASSWORD)
bench-run:
	@command -v rye >/dev/null 2>&1 || { echo "Error: 'rye' is required. Install via: curl -sSf https://rye.astral.sh/get | bash"; exit 1; }
	@echo "Running benchmark (MygramDB vs MySQL FULLTEXT)..."
	@cd support/seed && rye sync --no-lock -q && rye run python benchmark.py \
		--mysql-host 127.0.0.1 --mysql-port $(BENCH_MYSQL_PORT) \
		--mysql-user root --mysql-db mydb \
		--mygramdb-host 127.0.0.1 --mygramdb-port $(BENCH_MYGRAMDB_PORT) \
		$(if $(BENCH_CONCURRENCY_LEVELS),--concurrency-levels $(BENCH_CONCURRENCY_LEVELS)) \
		$(if $(BENCH_JSON_OUTPUT),--json-output $(abspath $(BENCH_JSON_OUTPUT)))

bench-down:
	@echo "Stopping benchmark environment..."
	$(BENCH_COMPOSE) down -v
	@echo "Benchmark environment stopped and volumes removed."

bench-logs:
	$(BENCH_COMPOSE) logs -f mysql

# ============================================================================
# Linux CI Testing (Docker-based)
# ============================================================================
# These targets allow you to test your code in the same Linux environment
# used by GitHub Actions CI, catching platform-specific issues before pushing.

# Image name for development container
DOCKER_DEV_IMAGE := mygramdb-dev:latest

# Build the Linux development Docker image
docker-dev-build:
	@echo "Building Linux development Docker image..."
	@echo "This may take a few minutes on first run (installing LLVM, etc.)"
	docker build -f support/dev/Dockerfile -t $(DOCKER_DEV_IMAGE) .
	@echo ""
	@echo "Development image built successfully!"
	@echo "Run 'make docker-dev-shell' to start an interactive shell"
	@echo "Run 'make docker-ci-check' to run full CI checks"

# Start an interactive shell in the Linux development container
docker-dev-shell: docker-dev-build
	@echo "Starting interactive shell in Linux development container..."
	@echo "Type 'exit' to leave the container"
	docker run --rm -it -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) bash

# Build the project in Linux container (mimics CI environment)
docker-build-linux: docker-dev-build
	@echo "Building project in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "mkdir -p build && cd build && \
		cmake -DCMAKE_BUILD_TYPE=Debug \
		      -DBUILD_TESTS=ON \
		      -DENABLE_COVERAGE=ON \
		      -DUSE_ICU=ON \
		      -DUSE_MYSQL=ON \
		      .. && \
		make -j\$$(nproc)"
	@echo "Linux build completed successfully!"

# Run tests in Linux container
docker-test-linux: docker-build-linux
	@echo "Running tests in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "cd build && ctest --output-on-failure --parallel \$$(nproc) --label-exclude 'SLOW|LOAD'"
	@echo "Linux tests completed successfully!"

# Run clang-tidy in Linux container
docker-lint-linux: docker-build-linux
	@echo "Running clang-tidy in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "bash support/dev/run-clang-tidy.sh"
	@echo "Linux lint completed successfully!"

# Run clang-tidy on changed files only in Linux container (fast)
docker-lint-diff-linux: docker-build-linux
	@echo "Running clang-tidy (diff mode) in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "bash support/dev/run-clang-tidy.sh --diff main"
	@echo "Linux lint (diff) completed successfully!"

# Check code formatting in Linux container
docker-format-check-linux: docker-dev-build
	@echo "Checking code formatting in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "find src tests -type f \( -name '*.cpp' -o -name '*.h' \) ! -path '*/build/*' | xargs clang-format --dry-run --Werror"
	@echo "Format check passed!"

# Clean build directory in Linux container
docker-clean-linux:
	@echo "Cleaning build directory in Linux container..."
	docker run --rm -v $$(pwd):/workspace -w /workspace $(DOCKER_DEV_IMAGE) \
		bash -c "rm -rf build"
	@echo "Clean completed!"

# Run full CI checks (format + build + lint + test) - recommended before git push
docker-ci-check: docker-dev-build
	@echo "=========================================="
	@echo "Running full CI checks in Linux container"
	@echo "=========================================="
	@echo ""
	@echo "Step 1/4: Checking code formatting..."
	@$(MAKE) docker-format-check-linux
	@echo ""
	@echo "Step 2/4: Building project..."
	@$(MAKE) docker-build-linux
	@echo ""
	@echo "Step 3/4: Running clang-tidy..."
	@$(MAKE) docker-lint-linux
	@echo ""
	@echo "Step 4/4: Running tests..."
	@$(MAKE) docker-test-linux
	@echo ""
	@echo "=========================================="
	@echo "✓ All CI checks passed!"
	@echo "=========================================="
	@echo "Your code should pass GitHub Actions CI"

# ============================================================================
# Package Building (RPM and DEB)
# ============================================================================
# Build packages locally using Docker. Requires Docker with buildx.
# Packages are output to dist/rpm/ and dist/deb/.

# --- RPM ---

pkg-rpm-el9:
	@bash support/rpm/test-rpm-build.sh --el-version 9

pkg-rpm-el10:
	@bash support/rpm/test-rpm-build.sh --el-version 10

pkg-rpm-all: pkg-rpm-el9 pkg-rpm-el10

# --- DEB ---

pkg-deb-jammy:
	@bash support/deb/test-deb-build.sh --ubuntu-version 22.04

pkg-deb-noble:
	@bash support/deb/test-deb-build.sh --ubuntu-version 24.04

pkg-deb-all: pkg-deb-jammy pkg-deb-noble

# --- All packages ---

pkg-all: pkg-rpm-all pkg-deb-all

# --- Installation tests ---

PKG_VERSION ?= $(shell git describe --tags --abbrev=0 2>/dev/null | sed 's/^v//' || echo "0.0.0")

pkg-test-rpm-el9:
	@echo "Testing RPM installation on AlmaLinux 9..."
	@docker run --rm \
		-v $$(pwd)/dist:/dist \
		almalinux:9 bash -c "\
		set -e && \
		dnf install -y https://dev.mysql.com/get/mysql84-community-release-el9-1.noarch.rpm && \
		dnf module disable -y mysql && \
		dnf install -y /dist/rpm/mygramdb-$(PKG_VERSION)-1.el9.$$(uname -m).rpm && \
		echo '=== Verifying installation ===' && \
		test -x /usr/bin/mygramdb && echo 'mygramdb: OK' && \
		test -x /usr/bin/mygram-cli && echo 'mygram-cli: OK' && \
		! ldd /usr/bin/mygramdb | grep 'not found' && echo 'Dependencies: OK' && \
		echo '=== Installation test passed! ==='"

pkg-test-rpm-el10:
	@echo "Testing RPM installation on AlmaLinux 10..."
	@docker run --rm \
		-v $$(pwd)/dist:/dist \
		almalinux:10 bash -c "\
		set -e && \
		dnf install -y https://dev.mysql.com/get/mysql84-community-release-el10-1.noarch.rpm && \
		dnf module disable -y mysql 2>/dev/null || true && \
		dnf install -y /dist/rpm/mygramdb-$(PKG_VERSION)-1.el10.$$(uname -m).rpm && \
		echo '=== Verifying installation ===' && \
		test -x /usr/bin/mygramdb && echo 'mygramdb: OK' && \
		test -x /usr/bin/mygram-cli && echo 'mygram-cli: OK' && \
		! ldd /usr/bin/mygramdb | grep 'not found' && echo 'Dependencies: OK' && \
		echo '=== Installation test passed! ==='"

pkg-test-deb-jammy:
	@echo "Testing DEB installation on Ubuntu 22.04..."
	@docker run --rm \
		-v $$(pwd)/dist:/dist \
		ubuntu:22.04 bash -c "\
		set -e && \
		apt-get update && \
		apt-get install -y /dist/deb/mygramdb_$(PKG_VERSION)-1~jammy_$$(dpkg --print-architecture).deb && \
		echo '=== Verifying installation ===' && \
		test -x /usr/bin/mygramdb && echo 'mygramdb: OK' && \
		test -x /usr/bin/mygram-cli && echo 'mygram-cli: OK' && \
		! ldd /usr/bin/mygramdb | grep 'not found' && echo 'Dependencies: OK' && \
		echo '=== Installation test passed! ==='"

pkg-test-deb-noble:
	@echo "Testing DEB installation on Ubuntu 24.04..."
	@docker run --rm \
		-v $$(pwd)/dist:/dist \
		ubuntu:24.04 bash -c "\
		set -e && \
		apt-get update && \
		apt-get install -y /dist/deb/mygramdb_$(PKG_VERSION)-1~noble_$$(dpkg --print-architecture).deb && \
		echo '=== Verifying installation ===' && \
		test -x /usr/bin/mygramdb && echo 'mygramdb: OK' && \
		test -x /usr/bin/mygram-cli && echo 'mygram-cli: OK' && \
		! ldd /usr/bin/mygramdb | grep 'not found' && echo 'Dependencies: OK' && \
		echo '=== Installation test passed! ==='"

# --- Full verification (install + start + MySQL + search) ---

pkg-verify-rpm-el9:
	@bash support/testing/test-pkg-verify.sh --type rpm --distro el9 --integration

pkg-verify-rpm-el10:
	@bash support/testing/test-pkg-verify.sh --type rpm --distro el10 --integration

pkg-verify-deb-jammy:
	@bash support/testing/test-pkg-verify.sh --type deb --distro jammy --integration

pkg-verify-deb-noble:
	@bash support/testing/test-pkg-verify.sh --type deb --distro noble --integration

pkg-verify-all: pkg-verify-rpm-el9 pkg-verify-rpm-el10 pkg-verify-deb-jammy pkg-verify-deb-noble
