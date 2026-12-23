# DataCore Makefile
# Rust build, test, and release automation

VERSION ?= $(shell sed -n 's/^version = "\(.*\)"/\1/p' crates/datacore/Cargo.toml | head -1)
BINARY_NAME = datacore
BUILD_DIR = bin
RELEASE_DIR = release

.PHONY: all build build-dev clean test test-e2e test-perf test-compat fmt lint run run-dev release docker tag help

all: build

## Build production binary
build:
	@echo "Building $(BINARY_NAME) v$(VERSION)..."
	cargo build --release --workspace
	@mkdir -p $(BUILD_DIR)
	@cp target/release/$(BINARY_NAME) $(BUILD_DIR)/$(BINARY_NAME)
	@echo "Built: $(BUILD_DIR)/$(BINARY_NAME)"

## Build development binary (debug info)
build-dev:
	@echo "Building $(BINARY_NAME) (dev)..."
	cargo build --workspace
	@mkdir -p $(BUILD_DIR)
	@cp target/debug/$(BINARY_NAME) $(BUILD_DIR)/$(BINARY_NAME)
	@echo "Built: $(BUILD_DIR)/$(BINARY_NAME)"

## Run Rust tests
test:
	cargo test --workspace

## Run Rust broker E2E test (spawns real broker binary)
test-e2e:
	cargo test --workspace --test e2e -- --nocapture

## Run Rust broker performance test (release build)
PERF_MESSAGES ?= 10000
PERF_MESSAGE_SIZE ?= 1024
test-perf:
	PERF_MESSAGES=$(PERF_MESSAGES) PERF_MESSAGE_SIZE=$(PERF_MESSAGE_SIZE) cargo test --release --workspace --test performance -- --nocapture

## Run Kafka CLI compatibility tests (requires Kafka CLI tools)
test-compat:
	@./scripts/run_compat_test.sh

## Format code
fmt:
	cargo fmt --all

## Check format and lint
lint:
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets

## Clean build artifacts
clean:
	cargo clean
	rm -rf $(BUILD_DIR) $(RELEASE_DIR)

## Run the broker
run: build
	./$(BUILD_DIR)/$(BINARY_NAME) broker start --config=config.toml

## Run with dev build
run-dev: build-dev
	./$(BUILD_DIR)/$(BINARY_NAME) broker start --config=config.toml

## Create release archive
release: build
	@echo "Creating release v$(VERSION)..."
	@mkdir -p $(RELEASE_DIR)
	@cp $(BUILD_DIR)/$(BINARY_NAME) $(RELEASE_DIR)/
	@cp config.toml $(RELEASE_DIR)/
	@cp -r docs $(RELEASE_DIR)/ 2>/dev/null || true
	@cp README.md $(RELEASE_DIR)/ 2>/dev/null || true
	@cp LICENSE $(RELEASE_DIR)/ 2>/dev/null || true
	@cd $(RELEASE_DIR) && tar -czvf ../$(BINARY_NAME)-$(VERSION).tar.gz .
	@shasum -a 256 $(BINARY_NAME)-$(VERSION).tar.gz > $(BINARY_NAME)-$(VERSION).tar.gz.sha256 2>/dev/null || \
		sha256sum $(BINARY_NAME)-$(VERSION).tar.gz > $(BINARY_NAME)-$(VERSION).tar.gz.sha256
	@echo "Created: $(BINARY_NAME)-$(VERSION).tar.gz"

## Build Docker image locally
docker:
	docker build -t $(BINARY_NAME):$(VERSION) -t $(BINARY_NAME):latest -t $(BINARY_NAME):local .

## Create and push a release tag
tag:
	@if [ -z "$(TAG)" ]; then echo "Usage: make tag TAG=v0.1.0"; exit 1; fi
	git tag -a $(TAG) -m "Release $(TAG)"
	git push origin $(TAG)

help:
	@echo "DataCore Build System (Rust)"
	@echo "  build / build-dev / clean / release / docker / tag"
	@echo "  test / test-e2e / test-perf / test-compat"
	@echo "  fmt / lint"
	@echo "  run / run-dev"
	@echo "  VERSION=$(VERSION)"
