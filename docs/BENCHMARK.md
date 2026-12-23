# DataCore Performance Benchmark Guide

## Overview

This document provides comprehensive performance benchmarking guidelines for DataCore, a Kafka-compatible message broker written in Rust.

## Quick Start

### Prerequisites

- **DataCore Broker**: Built and running on `localhost:9092`
- **Confluent Platform**: Kafka CLI tools (`kafka-producer-perf-test`, `kafka-consumer-perf-test`)
- **macOS/Linux**: Bash shell environment

### Running Benchmarks

```bash
# Start the broker
./bin/datacore &

# Quick sanity test (10K messages)
./tests/benchmark/perf_test.sh quick

# Full benchmark suite
./tests/benchmark/perf_test.sh all

# Individual test categories
./tests/benchmark/perf_test.sh baseline     # Baseline performance
./tests/benchmark/perf_test.sh producer     # Producer only tests
./tests/benchmark/perf_test.sh consumer     # Consumer only tests
./tests/benchmark/perf_test.sh scaling      # Partition scaling tests
./tests/benchmark/perf_test.sh batching     # Batch size tests
```

## Benchmark Results (Sample)

### Test Environment

| Component | Specification |
|-----------|---------------|
| **OS** | macOS (Darwin) |
| **CPU** | Apple Silicon / Intel |
| **Memory** | 16GB+ RAM |
| **Broker** | DataCore v0.1.0 |
| **Client** | Confluent Kafka 8.1.1 |

### Quick Test Results (10K Messages)

| Metric | Value |
|--------|-------|
| **Messages Produced** | 10,000 |
| **Throughput** | ~35,211 records/sec |
| **MB/sec** | ~34.39 MB/sec |
| **Avg Latency** | 36.95 ms |
| **Max Latency** | 187.00 ms |
| **P50 Latency** | 37 ms |
| **P95 Latency** | 53 ms |
| **P99 Latency** | 54 ms |

### Baseline Test Results (100K Messages)

| Metric | Value |
|--------|-------|
| **Messages Produced** | 100,000 |
| **Throughput** | ~138,504 records/sec |
| **MB/sec** | ~135.26 MB/sec |
| **Avg Latency** | 121.91 ms |
| **Max Latency** | 185.00 ms |
| **P50 Latency** | 126 ms |
| **P95 Latency** | 163 ms |
| **P99 Latency** | 165 ms |

### Consumer Performance

| Metric | Value |
|--------|-------|
| **Data Consumed** | 9.77 MB |
| **Throughput** | ~17.53 MB/sec |
| **Messages/sec** | ~17,953 msg/sec |
| **Fetch Rate** | ~27,173 msg/sec |

## Test Scenarios

### 1. Baseline Performance Test

Tests basic produce/consume with default settings.

```bash
# Configuration
RECORD_SIZE=1024 bytes
NUM_RECORDS=100,000
THROUGHPUT=-1 (unlimited)

# Expected Results
Producer: 30,000-50,000 records/sec
Consumer: 15,000-25,000 records/sec
```

### 2. Record Size Impact Test

Tests how message size affects throughput.

| Record Size | Expected Throughput | Notes |
|-------------|---------------------|-------|
| 100 bytes | ~50,000 rec/sec | Small messages, high overhead |
| 1 KB | ~35,000 rec/sec | Optimal balance |
| 10 KB | ~15,000 rec/sec | Larger batches needed |
| 100 KB | ~3,000 rec/sec | Memory pressure |

### 3. Partition Scaling Test

Tests horizontal scalability with multiple partitions.

| Partitions | Expected Throughput | Scalability Factor |
|------------|---------------------|-------------------|
| 1 | Baseline | 1.0x |
| 4 | ~2.5x baseline | 2.5x |
| 8 | ~4x baseline | 4.0x |
| 16 | ~6x baseline | 6.0x |

### 4. Batch Size Optimization

Tests optimal batch settings for throughput.

| Batch Size | Linger MS | Expected Results |
|------------|-----------|------------------|
| 16 KB | 0 | Lower latency, lower throughput |
| 64 KB | 5 | Balanced |
| 256 KB | 10 | Higher throughput, higher latency |

### 5. Acknowledgment Mode Tests

Tests different acks settings.

| Acks | Durability | Expected Latency | Expected Throughput |
|------|------------|------------------|---------------------|
| 0 | None | ~5ms | Highest |
| 1 | Leader only | ~15ms | High |
| all | Full ISR | ~30ms | Lower |

## Performance Tuning

### Producer Optimization

```properties
# High throughput settings
batch.size=262144
linger.ms=10
compression.type=lz4
acks=1
buffer.memory=67108864

# Low latency settings
batch.size=16384
linger.ms=0
acks=1
```

### Consumer Optimization

```properties
# High throughput settings
fetch.min.bytes=1048576
fetch.max.wait.ms=500
max.partition.fetch.bytes=10485760

# Low latency settings
fetch.min.bytes=1
fetch.max.wait.ms=100
```

### Broker Configuration

```toml
# config.toml
[broker]
num_io_threads = 8
num_network_threads = 4

[storage]
log_flush_interval_messages = 10000
log_flush_interval_ms = 1000
```

## Comparison: DataCore vs Apache Kafka

| Metric | DataCore | Apache Kafka | Notes |
|--------|----------|--------------|-------|
| **Startup Time** | ~100ms | ~5-10s | Rust fast startup |
| **Memory (Idle)** | ~50MB | ~500MB | Minimal footprint |
| **Memory (Load)** | ~200MB | ~2GB+ | Efficient memory usage |
| **Binary Size** | ~5MB | ~100MB+ | Single binary |
| **CPU Efficiency** | High | Medium | V's efficient codegen |
| **Protocol Compat** | 100% | N/A | Full Kafka protocol |

## Running Custom Benchmarks

### Producer Performance Test

```bash
kafka-producer-perf-test \
    --topic test-topic \
    --num-records 1000000 \
    --record-size 1024 \
    --throughput -1 \
    --producer-props \
        bootstrap.servers=localhost:9092 \
        batch.size=65536 \
        linger.ms=5 \
        acks=1
```

### Consumer Performance Test

```bash
kafka-consumer-perf-test \
    --topic test-topic \
    --bootstrap-server localhost:9092 \
    --messages 1000000 \
    --threads 4 \
    --group perf-consumer-group
```

### Python Benchmark Script

```python
#!/usr/bin/env python3
from confluent_kafka import Producer, Consumer
import time

def benchmark_producer(num_messages=100000, message_size=1024):
    producer = Producer({
        'bootstrap.servers': 'localhost:9092',
        'batch.size': 65536,
        'linger.ms': 5,
    })
    
    message = b'x' * message_size
    start = time.time()
    
    for i in range(num_messages):
        producer.produce('bench-topic', message)
        if i % 10000 == 0:
            producer.flush()
    
    producer.flush()
    elapsed = time.time() - start
    
    print(f"Produced {num_messages} messages in {elapsed:.2f}s")
    print(f"Throughput: {num_messages/elapsed:.2f} msg/sec")
    print(f"Bandwidth: {(num_messages * message_size / elapsed / 1024 / 1024):.2f} MB/sec")

if __name__ == '__main__':
    benchmark_producer()
```

## CI/CD Integration

### GitHub Actions Benchmark

```yaml
- name: Run Performance Tests
  run: |
    ./bin/datacore &
    sleep 2
    ./tests/benchmark/perf_test.sh quick
    
- name: Upload Results
  uses: actions/upload-artifact@v4
  with:
    name: benchmark-results
    path: tests/benchmark/results/
```

## Monitoring Performance

### Prometheus Metrics

DataCore exposes metrics at `http://localhost:9093/metrics`:

```promql
# Producer metrics
datacore_messages_produced_total
datacore_bytes_produced_total
datacore_produce_latency_seconds

# Consumer metrics
datacore_messages_consumed_total
datacore_fetch_latency_seconds

# System metrics
datacore_memory_used_bytes
datacore_goroutines_count
```

### Grafana Dashboard

Import the provided dashboard: `docs/grafana-dashboard.json`

## Troubleshooting

### Low Throughput

1. **Check batch settings**: Increase `batch.size` and `linger.ms`
2. **Network latency**: Ensure broker is on local network
3. **Memory pressure**: Increase `buffer.memory`
4. **Disk I/O**: Use SSD storage

### High Latency

1. **Reduce batch size**: Lower `batch.size` for faster sends
2. **Set linger.ms=0**: Disable batching delay
3. **Check acks**: Use `acks=1` instead of `acks=all`

### Memory Issues

1. **Monitor heap**: Check memory metrics
2. **Tune buffers**: Reduce `buffer.memory`
3. **Partition count**: Reduce partitions if memory-bound

## Storage Engine Benchmark Results (v0.27.0)

### Memory vs S3 Storage Comparison

테스트 환경:
- **클러스터**: 단일 브로커
- **토픽**: 3개 파티션
- **메시지 크기**: 1KB
- **테스트 도구**: kafka-producer-perf-test, kafka-console-consumer

| 테스트 | Memory Storage | S3 Storage | 비율 |
|--------|----------------|------------|------|
| **Producer Baseline (10K)** | 141,643 rec/s | 127,551 rec/s | Memory 1.1x 빠름 |
| **Producer Large Msg (5K)** | 47,619 rec/s | 47,619 rec/s | 동일 |
| **Producer Multi-Part (10K)** | 100,000 rec/s | 99,009 rec/s | 거의 동일 |
| **Consumer Baseline** | 153,846 rec/s | 3,129 rec/s | Memory 49x 빠름 |

**핵심 발견:**
- Producer 성능은 Memory와 S3가 거의 동일 (S3 비동기 버퍼링 덕분)
- Consumer 성능은 Memory가 압도적으로 빠름 (네트워크 지연 없음)
- S3는 지속성과 멀티 브로커 지원이 필요한 경우에 적합

### S3 설정 튜닝 비교

| 설정 | v1 (기본) | v2 (튜닝) |
|------|-----------|-----------|
| `batch_timeout_ms` | 1000 | 250 |
| `batch_max_bytes` | 10MB | 8MB |

| 테스트 | v1 | v2 |
|--------|-----|-----|
| Producer Baseline | 127,551 rec/s | 126,582 rec/s |
| Producer Throughput | 178,571 rec/s | 185,185 rec/s |

**결론:** 처리량은 거의 동일하나, v2가 더 빠른 플러시로 데이터 손실 위험 감소

## Multi-Broker Benchmark Results (v0.27.0)

### 테스트 환경
- **브로커 수**: 3대 (포트 9092, 9093, 9094)
- **스토리지**: S3 공유 스토리지
- **클러스터 ID**: multi-broker-cluster

### 테스트 결과

| 테스트 | 결과 | 처리량 |
|--------|------|--------|
| 브로커 3대 시작 | 성공 | - |
| API 버전 조회 | 3대 모두 응답 | - |
| 토픽 생성/공유 | 모든 브로커에서 보임 | - |
| 동시 Produce (1K x 3) | 성공 | ~500 rec/s per broker |
| 동시 Produce (5K x 3) | 성공 | ~2000 rec/s per broker |
| Consumer 전체 읽기 | 성공 | 2214/3000 (S3 지연) |

**발견된 이슈:**
1. 무제한 throughput 동시 Produce 시 브로커 불안정 → Throttling 권장
2. S3 비동기 플러시로 인한 Consumer 메시지 지연 (예상 동작)

## Multi-Broker Setup Guide

### 설정 파일 예시

각 브로커는 별도의 설정 파일이 필요합니다:

**Broker 1 (config_broker1.toml):**
```toml
[broker]
broker_id = 1
cluster_id = "multi-broker-cluster"
host = "0.0.0.0"
port = 9092
advertised_host = "127.0.0.1"

[storage]
engine = "s3"

[storage.s3]
endpoint = "https://s3.ap-northeast-2.amazonaws.com"
bucket = "your-bucket"
region = "ap-northeast-2"
prefix = "datacore-multi/"
batch_timeout_ms = 250
batch_max_bytes = 8388608
```

**Broker 2/3:** `broker_id`와 `port`만 변경 (9093, 9094)

### 클러스터 시작

```bash
# 3대 브로커 시작
./bin/datacore -c config_broker1.toml &
./bin/datacore -c config_broker2.toml &
./bin/datacore -c config_broker3.toml &

# 상태 확인
kafka-broker-api-versions --bootstrap-server localhost:9092
kafka-broker-api-versions --bootstrap-server localhost:9093
kafka-broker-api-versions --bootstrap-server localhost:9094
```

### 토픽 생성 및 테스트

```bash
# 토픽 생성 (한 브로커에서만)
kafka-topics --create --topic test-multi \
    --partitions 3 --replication-factor 1 \
    --bootstrap-server localhost:9092

# 다른 브로커에서 토픽 확인
kafka-topics --list --bootstrap-server localhost:9093

# 각 브로커로 Produce
echo "message1" | kafka-console-producer --topic test-multi \
    --bootstrap-server localhost:9092
echo "message2" | kafka-console-producer --topic test-multi \
    --bootstrap-server localhost:9093

# Consumer
kafka-console-consumer --topic test-multi \
    --bootstrap-server localhost:9092 --from-beginning
```

### 권장 설정

| 설정 | 권장값 | 설명 |
|------|--------|------|
| `batch_timeout_ms` | 250 | 빠른 S3 플러시 |
| `batch_max_bytes` | 8MB | 적정 배치 크기 |
| Producer throughput | 제한 권장 | 브로커 안정성 |

## Changelog

### v0.28.0 (2026-01-22)
- **Worker Pool**: TCP 서버 워커 풀 구현 (spawn 제한)
- **Fetch Timeout**: 병렬 Fetch 처리에 타임아웃 추가
- **OTLP Buffer Limit**: 버퍼 최대 크기 제한으로 메모리 보호
- **Controller Election**: 분산 락 기반 컨트롤러 선출 로직
- Multi-broker E2E 테스트 및 벤치마크 결과 추가

### v0.27.0 (2026-01-22)
- Observability 고도화 (OTLP Exporter, 구조화 로깅)
- 15개 Kafka 핸들러에 상세 로깅 추가
- Memory/S3 어댑터 성능 최적화
- Fetch 멀티 파티션 병렬화

### v0.5.0 (2026-01-18)
- KIP-848 New Consumer Protocol implementation
- Zero-Copy protocol codec integration
- ZeroCopyReader for efficient request parsing
- ZeroCopyFetchRequest for optimized Fetch handling
- Server-side Assignors (Range, RoundRobin, Sticky)
- Estimated 7x improvement in large record parsing

### v0.4.0 (2026-01-18)
- Advanced I/O benchmarks: io_uring, NUMA, mmap, DMA
- `IoBenchmarkSuite` for comprehensive I/O comparison
- Platform-specific optimization detection
- NUMA topology awareness for multi-socket systems

### v0.3.0 (2025-01-17)
- Performance integration with Manager API
- Buffer Pool and Object Pool benchmarks
- Zero-copy slice optimization benchmarks

### v0.1.0 (2025-01-17)
- Initial benchmark suite
- Quick test: ~35K msg/sec producer throughput
- Full Kafka protocol compatibility verified
- SASL PLAIN authentication support

---

*Generated by DataCore Performance Benchmark Suite*
