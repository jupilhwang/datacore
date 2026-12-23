# DataCore Changelog

## [Unreleased] -- 2026-12-23

### Rust Compression & Observability Core
- Implemented gzip/snappy/lz4/zstd/noop compression, factory, service, metrics
- Implemented structured logger, metrics registry/Prometheus export, protocol metrics, logger adapter, log fields
- Reduced non-test `todo!()` stubs to 2,610; added 10 compression/observability tests

### Rust Foundation Implementation
- Implemented common utilities (binary utils, config utils, CRC32 IEEE/C, UUID v4)
- Implemented domain models (errors, ACL, auth, consumer group, transaction, schema, cluster, share group, streaming, gRPC, replication metrics)
- Reduced non-test `todo!()` stubs from 2,910 to 2,774; added 7 domain/common tests

### Kafka 4.4 CLI E2E Compatibility
- Fixed ApiVersions v5 request/header parsing and InitProducerId for idempotent producers
- Added DescribeConfigs and fixed DescribeGroups v4 response fields
- Verified full Kafka 4.4 CLI workflow: api-versions, topics CRUD, produce, consume, consumer groups

### Rust Core Broker (Phase 2)
- Added consumer group coordinator APIs (JoinGroup/SyncGroup/Heartbeat/LeaveGroup/ListGroups/DescribeGroups/DeleteGroups)
- Added CLI Kafka client and `topic`, `produce`, `consume`, `health` commands
- Verified end-to-end CLI smoke test against the Rust broker

### Rust Core Broker (Phase 1)
- Implemented real Rust config loading, memory storage, Kafka protocol handlers, TCP server, and `broker start` CLI
- Supported APIs: ApiVersions, Metadata, Produce, Fetch, ListOffsets, FindCoordinator, OffsetCommit, OffsetFetch, CreateTopics, DeleteTopics
- Added 4 Rust integration tests; V code/tests retained until Rust parity

### V 0.5.3 Compatibility
- Migrated `json` usages to `x.json2` (`json2.decode[T](s)` / `json2.encode`)
- Updated PostgreSQL adapter and tests to the new `db.pg.DB` API
- Replaced deprecated `usize`/`isize` with `uint`/`int` and `os.execute` with `os.exec`
- Fixed V 0.5.3 compiler strictness issues (`@[heap]`, `or {}` unwraps, empty `or` block, `init` name, `inc_by` type)
- Fixed Avro zigzag varint encoding for negative i64 and TCP error-response codegen workaround
- Verified `make build` and `make test` (85/85 pass)
- Synced Rust skeleton with V 0.5.3 integer widths (`int` -> `isize`, `uint` -> `usize`) and `init_crc` rename

### Rust Skeleton Port
- Added Cargo workspace (`Cargo.toml`) and `crates/datacore` crate mirroring `src/` layers
- Added `scripts/v_to_rust_skeleton.py` to convert all 435 V files into Rust modules
- Generated 882 structs, 62 enums, 54 traits, 17 type aliases, 234 constants, and 5560 `todo!()` stubs
- Added minimal Rust CLI (`main.rs`) with `--help` and `--version`
- V sources, tests, and Makefile kept intact until Rust parity
- Verified with `cargo check --workspace` and `cargo test --workspace --no-run`

## [v0.55.0] -- 2026-03-29

### Performance
- Eliminated unnecessary `raw_records.clone()` in produce hot path
- Fixed double record batch encoding in fetch path (schema check before encode)
- Removed pipeline mutex (single-coroutine per-connection design)
- Removed replica_nodes/isr_nodes clone per partition in metadata responses
- Optimized pipeline: O(1) timeout check, eliminated response array clone
- Inline bit-shift in BinaryReader (no temp slice creation)
- Added read_uuid_view() ByteView for zero-copy UUID access
- Increased BinaryWriter default capacity 256->1024
- Worker pool metrics: mutex replaced with stdatomic operations
- Pre-allocated TCP size buffer (per-connection, not per-request)
- Cached client IP on connection accept (eliminate repeated string parsing)
- Added request-level topic metadata cache (eliminate repeated storage lookups)

### Architecture (DIP)
- Created GrpcServicePort, WebSocketServicePort, SSEServicePort -- infra no longer imports concrete streaming services
- Created SchemaEncoderPort + schema_encoding_factory.v (composition root pattern)
- Moved IcebergCatalog interface from s3 to service/port/iceberg_catalog_port.v
- Created SSEHandlerPort/WebSocketHandlerPort for RestServer DIP compliance
- Moved CRC32C utility from infra.protocol.kafka to common/crc32c.v
- Handler factory accepts port.CompressionPort (eliminated startup's infra.compression import)
- Replaced cli.print_progress/done/failed with observability.log_with_context in startup helpers

### Refactoring
- Deduplicated SCRAM SHA-256/512 into generic ScramAuthCore with ScramHashType enum (-85 lines)
- Extracted UUID v4 generation to common/uuid.v (eliminated 2 duplicate implementations)
- Added GroupState.str() method (eliminated inline match duplication)
- Introduced domain.StorageError typed error codes with StorageErrorCode enum
- Extracted 15 magic numbers to named constants across 10 files
- Added context to 21 error messages (topic name, group_id, client_addr)
- Fixed 38 doc comments (dash style -> direct style, removed 11 duplicate lines)
- Removed dead code: generate_salt(), commented protobuf code

### Fixed
- Fixed store_with_auto_create() misrouting partition_not_found as topic auto-create trigger
- Added error logging to 4 previously silent or{} patterns (mmap flush, io_uring submit, gRPC send, WebSocket send)
- Applied defer conn.close() pattern in REST handlers (~30 manual close calls removed)
- Fixed flaky rate_limiter_test.v: reduced refill rate to prevent timing-dependent token refill during exhaust loop
- Fixed broker_startup_helpers.v: added domain. prefix to SSEConfig/WebSocketConfig type references

## [v0.54.1] -- 2026-03-26

### Fixed
- schema_encoding.v: sync.Mutex on encoder cache init (race condition on concurrent encode)
- writer_pool.v/provider.v/manager.v: Mutex on global singleton init (TOCTOU on first access)
- endpoint_validation.v: SSRF bypass on non-IPv4 hosts (or{return} changed to propagated error)
- memory_user_store.v: SHA-256+salt password hashing (was plaintext storage)
- sse_handler.v: Configurable CORS allowed_origins via SseConfig (was wildcard *)
- schema_api.v: SchemaRegistryRestPort interface for DIP compliance (was concrete import)
- scram.v: Separate ScramCredentialStore for PBKDF2 compatibility (was shared UserStore)

### Added
- password_hasher.v: Dedicated hash/verify utility module (SHA-256+salt, constant-time compare)
- password_hasher_test.v, sse_handler_test.v, schema_api_test.v: Regression tests for all fixes

## [v0.54.0] -- 2026-03-26

### Added
- ObjectStoreReaderPort/ObjectStoreWriterPort/ObjectStorePort ISP interfaces (service/port)
- S3 topic_id persistent reverse index (cold start O(1) lookup)
- Config CAS with ETag-based compare-and-swap (3-retry, exponential backoff)
- RecordIndex generation on all S3 append and compaction paths
- 70+ new regression tests (JSON parser, CAS, RecordIndex, ObjectStore)

### Changed
- JSON manual parsing -> V stdlib json2.decode migration (-550 lines)
- S3Object -> port.ObjectInfo domain abstraction
- S3TransactionClient -> port.ObjectStorePort (DIP)
- Iceberg ObjectStore -> port.ObjectStorePort (DIP)
- cluster_metadata: update/lock operations use conditional PUT (If-Match/If-None-Match)

### Removed
- 4 dead JSON parsing functions (extract_json_object, unescape_json_bytes, hex_to_int, read_json_value)
- S3Object struct (replaced by port.ObjectInfo)
- S3TransactionClient interface (replaced by ObjectStorePort)
- Iceberg-local ObjectStore interface (replaced by port-layer version)

## [v0.53.0] -- 2026-03-25

### Added
- S3TransactionStore and PostgresTransactionStore implementations
- S3 key path traversal validation (validate_identifier at 25+ entry points)
- S3 signing key daily caching (CachedSigningKey)
- IoUring resource cleanup (close/munmap/fd_close)
- OTLP HTTP actual implementation (POST with retry)
- DMA fallback real POSIX I/O (sendfile/scatter/gather)
- CLI topic partition details display
- Glob pattern matching for subscriptions (*, ?, [abc], [a-z], [!abc])
- client_ip propagation to audit logs via AuthConnection.remote_addr
- PerformanceEngine.close() interface method
- CRC32-IEEE in common module
- Compression port constants and utilities

### Fixed
- S3 append() TOCTOU race condition in partition_index
- S3 compaction merge order (channel -> indexed array)
- S3 atomic flags (worker_start_mu, is_flushing_flag)
- TOML injection (escape \b, \f)
- WebSocket JSON parsing (manual -> json.decode)
- handler compression DIP bypass (infra.compression import removed)

### Removed
- 8 dead SubHandler files + HandlerContext (-125 lines)
- 4 duplicate code groups consolidated
- simple_match() replaced by glob_match()

## [v0.52.1] -- 2026-03-25

### Fixed
- handler 파일 DIP 일관성: observability.field_* -> port.field_* 통일 (309건)
- port.field_duration/field_bytes/field_float 포맷을 observability 버전과 동일하게 수정
- Sub-handler 미사용 필드 18개 제거 (7 SubHandler struct 정리, net -64줄)
- startup 시 인증 미설정 경고 로그 추가
- handler_offset_test.dSYM macOS 디버그 심볼 git에서 제거

## [v0.52.0] -- 2026-03-25

### Added
- 8 new Port interfaces for Handler DIP compliance: ProtocolMetricsPort, OffsetManagerPort, CompressionPort, AuditLoggerPort, SchemaRegistryPort, TransactionCoordinatorPort, PartitionAssignerPort, ShareGroupCoordinatorPort
- ISP split: BrokerRegistryPort (query-only) + BrokerLifecyclePort (lifecycle mutations)
- CompressionPortAdapter for bridging compression types via Port layer
- handler_factory.v: Composition Root pattern isolating all concrete dependencies

### Removed
- 8 concrete imports from handler.v (infra.auth, infra.compression, infra.observability, service.cluster, service.group, service.offset, service.schema, service.transaction)
- ~624 unnecessary pub fn converted to fn (module-internal visibility)
- `-enable-globals` flag from Makefile (no global variables in codebase)

### Fixed
- BrokerRegistryPort ISP split resolving interface mismatch with BrokerRegistry concrete
- Offset test type references updated for port module migration

## [v0.51.0] -- 2026-03-25

### Refactored
- `tcp.v`: `handle_connection` 240 -> 73 lines (6 private helpers extracted)
- `handler_metadata.v`: `process_metadata` 193 -> 63 lines, `MetadataResponse.encode` 151 -> 47 lines (6 helpers)
- `handler_produce.v`: `process_produce` 188 -> 62 lines (3 helpers)
- `handler_config.v`: `process_describe_configs` 185 -> 26 lines (4 helpers, DRY: config entry builder)
- `handler_fetch.v`: 3 God Functions split into 9 helpers
- `handler_offset.v`: `handle_offset_fetch` 133 -> 15 lines (3 helpers)

### Removed
- Dead functions: `init_telemetry`, `get_telemetry`, `shutdown_telemetry`, `compression_type_from_u8`

### Fixed
- DRY: Partition metadata generation duplicated 2x in process_metadata -> consolidated
- DRY: DescribeConfigsEntry struct literal repeated 7x -> build_config_entry() helper

## [Unreleased]

### Fixed
- Service 계층 CRITICAL `or {}` 에러 삼키기 17건 수정 (share_partition, kip848_coordinator, controller_election, broker_registry_heartbeat, tcp, rest/server, mmap, s3/cluster_metadata, s3/adapter_topic, handler_share_group)
- Domain 계층 Clean Architecture 위반 해소: grpc.v (`import common` 제거), replication.v (`import sync`/`import json` 제거), streaming.v (`import common` 제거)
- infra/replication/*.v: stdlib `import log` -> Logger Port 주입으로 교체

### Removed
- Stateless 설계에 불필요한 dead code 삭제: `trigger_rebalance_for_topic`, `generate_reassignment_plan`
- `SqliteStorageConfig` 완전 제거 (struct, parse, validate, save, config.toml)
- `TelemetryRootConfig` 트리 4개 구조체 + 파싱/저장 로직 제거
- 미구현 인터페이스 제거: `LockableStorage`, `Lock`, `MessageConsumerPort`
- Dead code 함수: `extract_json_field`, `extract_json_number`
- config.toml: `[profiles.*]` 3개 섹션, `resource_attributes` 필드

### Refactored
- 중복 코드 ~600줄 제거/통합: binary I/O, varint, escape_json, CRC32C, hex utilities
- `infra/performance/core/utils.v` 14개 함수를 `common` 위임 thin wrapper로 전환 (-110줄)
- CLI 로컬 함수 -> `common.*` import로 통합 (~120줄)
- `domain/replication.v`에서 `sync.Mutex` 제거, 스레드 안전성을 infra 계층으로 위임
- `domain/replication.v`의 `to_json()` -> `infra/replication/protocol.v`의 `serialize_replication_message()`로 이동

## v0.50.8 - 2026-03-23

### Refactoring (God Class Decomposition)
- Handler: Introduced HandlerContext + 7 sub-handler structs (ProduceSubHandler, FetchSubHandler, AuthSubHandler, TransactionSubHandler, GroupSubHandler, AdminSubHandler, ShareGroupSubHandler)
- Replication Manager: Extracted BrokerHealthTracker (92L), ReplicationStatsCollector (141L), ReplicaAssignmentStore (129L) from 586L Manager
- BrokerRegistry: Split into broker_registry.v (233L), broker_registry_heartbeat.v (133L), broker_registry_queries.v (119L)
- 13 new focused files created, all under 200 lines

## v0.50.7 - 2026-03-23

### ISP Consumer Migration
- controller_election.v: ClusterMetadataPort -> DistributedLockPort + ClusterStatePort
- partition_assigner.v: ClusterMetadataPort -> PartitionAssignmentPort + BrokerRegistryPort
- broker_registry.v: ClusterMetadataPort -> BrokerRegistryPort + ClusterStatePort + BrokerHealthPort
- New: cluster_port_adapter.v for V interface bridging

### Bug Fixes
- rate_limiter.v: Fixed token non-rollback in allow_request_with_bytes() via pre-check pattern
- Added can_consume() non-mutating method to TokenBucket
- New test: test_allow_request_with_bytes_no_token_leak

## v0.50.6 (2026-03-22) - Performance & ISP Optimization

### Performance
- connection_pool close_all(): TCP close moved outside lock (prevents shutdown stall)
- binary_helpers write_i16/i32/i64: zero-alloc bit-shift pattern (eliminates temp buffer allocation)
- rate_limiter: combined allow_request_with_bytes() reduces lock acquisition from 2x to 1x per request

### Architecture
- ClusterMetadataPort (15 methods) split into 5 ISP-compliant sub-interfaces: BrokerRegistryPort(6), ClusterStatePort(2), PartitionAssignmentPort(3), DistributedLockPort(3), BrokerHealthPort(2)

## v0.50.5 (2026-03-22)

### Bug Fixes
- Fixed binary protocol DoS vulnerability: added bounds checks to read_i16/i32/i64 in binary_helpers.v and binary_utils.v (prevents crash from truncated replication messages)
- Fixed config file permissions: saved config now set to 0600 (owner-only) to protect credentials

### Architecture
- Extracted port.LoggerPort interface: removed all 6 service-layer imports of infra.observability (Clean Architecture compliance)
- Created port.LogField, port.CounterMetric, port.HistogramMetric abstractions for service layer
- Added infra/observability/logger_adapter.v for DIP compliance

### Refactoring
- Split PostgreSQL adapter: 1367 lines -> 7 files (adapter, topic, record, group, offset, share, schema)
- Split Memory adapter: 1059 lines -> 6 files (adapter, topic, record, group, offset, share)
- Decomposed process_produce: 505-line function -> 170-line orchestrator + 6 focused helpers in handler_produce_helpers.v

## v0.50.4 (2026-03-22)
### Refactoring
- config.v God File split: 969 lines -> 5 files (config.v 218, config_parse.v 300, config_save.v 259, config_validate.v 76, config_cli.v 92)
- metrics_helpers.v: decomposed 296-line new_datacore_metrics() into 12 sub-functions (largest: 47 lines)
- Fixed Clean Architecture violation: domain/grpc.v no longer imports infra layer; extracted common/binary_utils.v

### Bug Fixes
- Fixed i16 producer_epoch overflow in TransactionCoordinator (wraps at 32767 -> 0)
- Added sync.Mutex to TransactionCoordinator for thread-safe state transitions
- Fixed recovery handler in ReplicationManager to return buffered data (was returning empty ACK)

## v0.50.3 (2026-03-22) - Post-Merge Refactoring

### Refactoring
- Split manager.v God Class into manager.v + manager_workers.v + manager_buffers.v
- Split metrics.v into metrics.v + metrics_types.v + metrics_helpers.v
- Extracted magic numbers to named constants in binary_protocol.v, coordinator.v
- Extracted contains_topic_partition() helper for DRY compliance
- Fixed stale hardcoded version in health_handler.v

### Bug Fixes
- Fixed TOCTOU race in connection_pool.v acquire() with post-dial limit re-check
- Fixed cleanup_idle() holding mutex during I/O operations

### Performance
- Replaced O(n) buffer size scan with O(1) incremental counter in replication manager

## v0.50.2 (2026-03-22) - Code Review Fixes

### Bug Fixes
- fix: binary protocol negative length validation (CRITICAL - C1, C2)
- fix: connection pool TOCTOU race condition (H1)
- fix: connection pool leak on send failure (H2)
- fix: replication server/manager data race with stdatomic (H3, H5)
- fix: manager cluster_broker_refs data race (H4)
- fix: binary protocol i16 overflow guard (H6)
- fix: SASL handler internal error message leak (H10)

### Refactoring
- refactor: extract broker_startup_helpers.v from broker_startup.v (269 lines, was 400)
- refactor: extract binary_helpers.v from binary_protocol.v (145 lines, was 311)
- refactor: DRY extraction in handler_transaction.v (-58 lines)

### Performance
- perf: replace O(n^2) string concatenation with strings.Builder in metrics export

## v0.50.1 (2026-03-22)

### Removed
- ISR Manager, Rebalance Trigger, Partition Leader Election -- incompatible with stateless architecture

### Changed
- Replication protocol migrated from JSON to compact binary format (reduced wire size, improved throughput)
- `infra/performance/io/` renamed to `sysio/` to resolve V 0.5 stdlib module name collision

### Added
- `[broker.rate_limit]` configuration section in config.toml (disabled by default)
- Audit logger wired into SASL authentication handlers
- Binary replication integration tests (client-server roundtrip, wire format verification)

### Fixed
- infra/performance V 0.5 compatibility: all 8 test files now pass (previously 5 failures)
- http_exporter.v adapted to V 0.5 stdlib (removed io.new_buffered_reader usage)

## v0.50.0 (2026-03-22) - Comprehensive Architecture Improvement

### Test Coverage
- Added 36+ test files covering ALL Kafka protocol handlers (produce, fetch, metadata, topic, offset, group, sasl, acl, transaction, consumer, share_group, config, describe_cluster, log_dirs, admin, incremental_alter_configs, api_versions, find_coordinator, list_offsets)
- Added service layer tests (produce, fetch, topic_manager, transaction_coordinator)
- Added infra tests (replication protocol/client/server, s3_client, SCRAM-SHA-512)
- Total: 125 test files, 1,704 test functions (from ~89 files)

### Breaking Changes
- Removed all `__global` variable declarations (replaced with const holder pattern)
- Requires V 0.5+ (no longer needs `-enable-globals` flag)

### High Availability
- ISR Manager: tracks replica offsets, shrinks/expands ISR set, validates min.insync.replicas, calculates high watermark
- Partition Rebalancing: RebalanceTrigger with debounce, wired into BrokerRegistry
- Partition-Level Leader Election: elect from ISR, unclean election option, preferred leader election, broker failure handling

### Performance
- Replication Connection Pooling: reusable TCP connections per host, idle cleanup
- Binary Replication Protocol: compact binary serialization (smaller than JSON)
- Rate Limiting: token bucket algorithm, global + per-IP limits, Kafka error 55 throttle response

### Security
- SCRAM-SHA-512: comprehensive test coverage (17 tests)
- Audit Logger: buffered event logging with type filtering

### Structural Improvements
- REST server.v split: 907 -> 375 lines (+health_handler, topic_handler, message_handler, metrics_handler)
- main.v split: 700 -> 112 lines (+broker_startup, cli_commands)
- WriteTxnMarkers: fully implemented (was TODO)

## v0.49.0 (2026-03-22)

### Breaking Changes
- StoragePort interface split into 6 sub-interfaces (TopicStoragePort, RecordStoragePort, GroupStoragePort, OffsetStoragePort, SharePartitionPort, StorageHealthPort). Composite StoragePort preserved for backward compatibility.

### New Features
- Confluent wire format schema encode/decode (Avro, JSON, Protobuf)
- LinuxPerformanceEngine with io_uring integration and fd caching
- S3 segment record index for Range request optimization
- S3 share partition state persistence (was stub)
- WebSocket continuation frame handling
- CLI consume: ListOffsets v7 parsing and RecordBatch v2 decoding
- DescribeConfigs: broker config entries returned
- SSRF endpoint validation with IPv4/IPv6 coverage
- S3 path traversal prevention via identifier validation

### Bug Fixes
- CRITICAL: append() offset race condition (per-partition exclusive lock)
- CRITICAL: compaction merge order (indexed results array)
- CRITICAL: S3 key path traversal via unvalidated group_id/topic
- Data races: compactor_running/is_flushing converted to stdatomic
- Config validation bypassed when file missing
- TOML injection in config.save() via unescaped strings
- AWS credentials with '=' silently dropped (split_nth fix)
- CLI parse_cli_args value skip after consuming args[i+1]
- Iceberg metadata filename bounds check
- delete_topic lock scope reduced (S3 I/O outside lock)
- create_topic TOCTOU removed (atomic conditional PUT)

### Performance
- S3 SigV4 signing key cached per UTC day
- buffer_lock changed from Mutex to RwMutex (concurrent fetch)
- url_decode rewritten from O(n*k) to O(n)
- Encoder instances cached globally
- io_uring FdCache with LRU eviction
- topic_id reverse cache for O(1) lookups

### Refactoring
- config.v split into config_types.v, config_identity.v, endpoint_validation.v
- adapter.v split into adapter_topic.v, adapter_record.v, adapter_group.v, adapter_share_partition.v
- s3_client.v split into s3_signing.v (922->658 lines)
- S3StorageAdapter decomposed into 5 sub-structs
- Custom JSON parser replaced with V stdlib json.decode + @[json:] attributes
- XML parser replaced with encoding.xml
- Config save() expanded to serialize all fields
- Dead code removed (CachedSignature, get_env_value, get_config_i64, unused imports)
- Magic numbers replaced with 23 named constants
- Shell commands replaced with file reads (config_identity.v)
- HadoopCatalog DIP fix (ObjectStore interface)
- Typed errors (S3NetworkError, S3ETagMismatchError)
- print_env_mapping rewritten data-driven
- ConfigSource struct reduces parameter count
- S3Config from_storage_config factory

### Architecture
- StoragePort ISP split (6 sub-interfaces + composite)
- StorageSubPorts delegation wrapper for V interface narrowing limitation
- CoordMockStorage simplified (23->4 methods)
- AlterConfigs logs changes instead of silent drop
- S3 auth downgrade warning log added
