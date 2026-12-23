# DataCore Compression (Rust)

Implemented in `crates/datacore/src/infra/compression/`:

| Codec | Implementation | Kafka compatibility |
|-------|----------------|---------------------|
| gzip | `flate2` | standard gzip + 4-byte Kafka length prefix detection |
| snappy | pure Rust raw snappy | raw blocks + xerial and PPY framing |
| lz4 | pure Rust LZ4 frame | frame header checksum (xxh32) + compressed/uncompressed blocks |
| zstd | `zstd` crate | standard zstd frames |
| none | no-op | pass-through |

`CompressionService` provides `compress`/`decompress`, default codec selection, and metrics.
Tests: `crates/datacore/tests/compression.rs`.
