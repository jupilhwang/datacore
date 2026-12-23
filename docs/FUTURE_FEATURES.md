# DataCore Future Features (Rust Roadmap)

## Planned
- Complete port of remaining service modules: schema registry, transactions, share groups
- REST/SSE/WebSocket and gRPC gateway interfaces
- S3 and PostgreSQL storage adapters with replication
- Expanded Kafka protocol version support (flexible versions, modern APIs)
- Performance engine and benchmark suite
- ACL/SASL authentication and audit logging
- Kafka CLI compatibility suite and long-running reliability tests

## Current Limitations
- Some legacy Rust modules still contain `todo!()` stubs
- Runtime broker currently uses the in-memory storage engine
- REST/gRPC and external storage adapters are not wired into the broker yet
