# DataCore Product Requirements Document (Rust)

## Overview
DataCore is an Apache Kafka-compatible message broker implemented in Rust.

## Current Product Scope
- Single-binary broker with Kafka wire protocol compatibility
- In-memory storage engine with topic/partition lifecycle and record batch storage
- Producer/consumer support including consumer groups and offset management
- Built-in compression codec support
- Structured logging, metrics, tracing, and OTLP-ready observability
- Rust CLI for broker administration and produce/consume workflows

## Planned Capabilities
- Schema registry, transactions, REST/SSE/WebSocket, gRPC gateway
- S3 and PostgreSQL storage adapters, replication
- Expanded protocol versions and performance benchmarks

## Compatibility Target
Kafka clients using Kafka protocol versions advertised by ApiVersions; verified against
Kafka 4.4.0 CLI for metadata, produce, consume, topic admin, and consumer groups.
