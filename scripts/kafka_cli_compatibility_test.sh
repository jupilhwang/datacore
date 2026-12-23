#!/bin/bash

# Kafka CLI Compatibility Test Script
# 표준 Kafka CLI 도구로 DataCore 호환성 테스트

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
RESULTS_DIR="$PROJECT_DIR/benchmark_results"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

mkdir -p "$RESULTS_DIR"

# 색상
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

log_info() { echo -e "${BLUE}[INFO]${NC} $1"; }
log_success() { echo -e "${GREEN}[SUCCESS]${NC} $1"; }
log_error() { echo -e "${RED}[ERROR]${NC} $1"; }

SERVER_PID=""

cleanup() {
    if [ ! -z "$SERVER_PID" ]; then
        log_info "Stopping DataCore server..."
        kill $SERVER_PID 2>/dev/null || true
        wait $SERVER_PID 2>/dev/null || true
    fi
}

trap cleanup EXIT

echo -e "${BLUE}=== Kafka CLI Compatibility Test ===${NC}"
echo "Testing DataCore with standard Kafka CLI tools"
echo ""

# DataCore 서버 시작
log_info "Starting DataCore server..."
cat > "$RESULTS_DIR/config_compat.toml" << CONFIG
[broker]
host = "0.0.0.0"
port = 9092
broker_id = 1
cluster_id = "compat-test"

[storage]
engine = "memory"

[logging]
level = "info"
output = "stdout"
CONFIG

"$PROJECT_DIR/bin/datacore" broker start --config="$RESULTS_DIR/config_compat.toml" > "$RESULTS_DIR/compat_server.log" 2>&1 &
SERVER_PID=$!

log_info "Waiting for server to be ready..."
for i in {1..30}; do
    if nc -z localhost 9092 2>/dev/null; then
        log_success "Server is ready (PID: $SERVER_PID)"
        sleep 2
        break
    fi
    sleep 1
done

# Kafka CLI 도구 경로 확인
KAFKA_HOME="${KAFKA_HOME:-/opt/homebrew/opt/kafka}"
KAFKA_BIN="$KAFKA_HOME/bin"

if [ ! -d "$KAFKA_BIN" ]; then
    log_error "Kafka CLI tools not found at $KAFKA_BIN"
    log_info "Please set KAFKA_HOME environment variable"
    log_info "Example: export KAFKA_HOME=/opt/homebrew/opt/kafka"
    exit 1
fi

# Kafka 4.x ships tools without the legacy .sh suffix; support both layouts.
kafka_tool() {
    local tool="$1"
    if [ -x "$KAFKA_BIN/${tool}.sh" ]; then
        printf '%s\n' "$KAFKA_BIN/${tool}.sh"
        return 0
    fi
    if [ -x "$KAFKA_BIN/${tool}" ]; then
        printf '%s\n' "$KAFKA_BIN/${tool}"
        return 0
    fi
    if command -v "${tool}" >/dev/null 2>&1; then
        command -v "${tool}"
        return 0
    fi
    if command -v "${tool}.sh" >/dev/null 2>&1; then
        command -v "${tool}.sh"
        return 0
    fi
    return 1
}

require_kafka_tool() {
    local tool="$1"
    local resolved
    if ! resolved=$(kafka_tool "$tool"); then
        log_error "Kafka CLI tool not found: $tool (KAFKA_HOME=$KAFKA_HOME)"
        exit 1
    fi
    printf '%s\n' "$resolved"
}

KAFKA_TOPICS=$(require_kafka_tool kafka-topics)
KAFKA_PRODUCER=$(require_kafka_tool kafka-console-producer)
KAFKA_CONSUMER=$(require_kafka_tool kafka-console-consumer)
KAFKA_GROUPS=$(require_kafka_tool kafka-consumer-groups)

PASSED_TESTS=0
FAILED_TESTS=0
SKIPPED_TESTS=0
TOTAL_TESTS=7

pass_test() {
    PASSED_TESTS=$((PASSED_TESTS + 1))
    log_success "✓ $1"
}

fail_test() {
    FAILED_TESTS=$((FAILED_TESTS + 1))
    log_error "✗ $1"
}

skip_test() {
    SKIPPED_TESTS=$((SKIPPED_TESTS + 1))
    log_info "$1"
}

log_success "Found Kafka CLI tools at $KAFKA_BIN"
echo ""

TEST_TOPIC="kafka-cli-test-topic"
TEST_MESSAGES=100

# 테스트 1: kafka-topics - 토픽 생성
log_info "Test 1: Creating topic with kafka-topics..."
"$KAFKA_TOPICS" --create \
    --bootstrap-server localhost:9092 \
    --topic "$TEST_TOPIC" \
    --partitions 3 \
    --replication-factor 1 2>&1 | tee "$RESULTS_DIR/test1_create_topic.log"
status1=("${PIPESTATUS[@]}")
if [ "${status1[0]}" -eq 0 ]; then
    pass_test "Topic creation test passed"
else
    fail_test "Topic creation test failed"
fi
echo ""

# 테스트 2: kafka-topics - 토픽 조회
log_info "Test 2: Listing topics with kafka-topics..."
"$KAFKA_TOPICS" --list \
    --bootstrap-server localhost:9092 2>&1 | tee "$RESULTS_DIR/test2_list_topics.log" | grep -q "$TEST_TOPIC"
status2=("${PIPESTATUS[@]}")
if [ "${status2[0]}" -eq 0 ] && [ "${status2[2]}" -eq 0 ]; then
    pass_test "Topic listing test passed"
else
    fail_test "Topic listing test failed"
fi
echo ""

# 테스트 3: kafka-console-producer - 메시지 전송
log_info "Test 3: Producing messages with kafka-console-producer..."
{
    for i in $(seq 1 $TEST_MESSAGES); do
        echo "test-message-$i"
    done
} | "$KAFKA_PRODUCER" \
    --bootstrap-server localhost:9092 \
    --topic "$TEST_TOPIC" 2>&1 | tee "$RESULTS_DIR/test3_produce.log"
status3=("${PIPESTATUS[@]}")
if [ "${status3[1]}" -eq 0 ]; then
    pass_test "Message production test passed ($TEST_MESSAGES messages)"
else
    fail_test "Message production test failed"
fi
echo ""

# 테스트 4: kafka-console-consumer - 메시지 소비
log_info "Test 4: Consuming messages with kafka-console-consumer..."
timeout 10 "$KAFKA_CONSUMER" \
    --bootstrap-server localhost:9092 \
    --topic "$TEST_TOPIC" \
    --from-beginning \
    --max-messages $TEST_MESSAGES 2>&1 | tee "$RESULTS_DIR/test4_consume.log"
status4=("${PIPESTATUS[@]}")
consumed_count=$(grep -c "test-message" "$RESULTS_DIR/test4_consume.log" || true)
consumed_count=${consumed_count:-0}
if [ "$consumed_count" -ge "$TEST_MESSAGES" ]; then
    pass_test "Message consumption test passed ($consumed_count/$TEST_MESSAGES messages)"
else
    fail_test "Message consumption test failed ($consumed_count/$TEST_MESSAGES messages, exit=${status4[0]})"
fi
echo ""

# 테스트 5: kafka-consumer-groups - Consumer Group 조회
log_info "Test 5: Listing consumer groups with kafka-consumer-groups..."
"$KAFKA_GROUPS" --list \
    --bootstrap-server localhost:9092 2>&1 | tee "$RESULTS_DIR/test5_groups.log"
status5=("${PIPESTATUS[@]}")
if [ "${status5[0]}" -eq 0 ]; then
    pass_test "Consumer group listing test passed"
else
    fail_test "Consumer group listing test failed"
fi
echo ""

# 테스트 6: kcat (kafkacat) - 호환성 테스트
if command -v kcat &> /dev/null; then
    log_info "Test 6: Testing with kcat..."
    kcat_ok=1

    # kcat으로 메타데이터 조회
    kcat -b localhost:9092 -L 2>&1 | tee "$RESULTS_DIR/test6_kcat_metadata.log" | grep -q "topic"
    kstatus=("${PIPESTATUS[@]}")
    if [ "${kstatus[0]}" -ne 0 ] || [ "${kstatus[2]}" -ne 0 ]; then
        kcat_ok=0
    fi

    # kcat으로 메시지 전송
    echo "kcat-test-message" | kcat -b localhost:9092 -t "$TEST_TOPIC" -P 2>&1 | tee "$RESULTS_DIR/test6_kcat_produce.log"
    kstatus=("${PIPESTATUS[@]}")
    if [ "${kstatus[1]}" -ne 0 ]; then
        kcat_ok=0
    fi

    # kcat으로 메시지 소비
    kcat -b localhost:9092 -t "$TEST_TOPIC" -C -c 1 -o -1 2>&1 | tee "$RESULTS_DIR/test6_kcat_consume.log"
    kstatus=("${PIPESTATUS[@]}")
    if [ "${kstatus[0]}" -ne 0 ]; then
        kcat_ok=0
    fi

    if [ "$kcat_ok" -eq 1 ]; then
        pass_test "kcat compatibility test passed"
    else
        fail_test "kcat compatibility test failed"
    fi
else
    skip_test "Test 6: kcat not installed, skipping"
fi
echo ""

# 압축 테스트
log_info "Test 7: Testing compression with kafka-console-producer..."
compression_failed=0
for compression in "snappy" "gzip" "lz4" "zstd"; do
    log_info "  Testing $compression compression..."
    echo "compressed-message-$compression" | "$KAFKA_PRODUCER" \
        --bootstrap-server localhost:9092 \
        --topic "${TEST_TOPIC}-${compression}" \
        --compression-codec "$compression" 2>&1 | tee "$RESULTS_DIR/test7_${compression}.log"
    cstatus=("${PIPESTATUS[@]}")
    if [ "${cstatus[1]}" -eq 0 ]; then
        log_success "  ✓ $compression compression test passed"
    else
        log_error "  ✗ $compression compression test failed"
        compression_failed=$((compression_failed + 1))
    fi
done
if [ "$compression_failed" -eq 0 ]; then
    pass_test "Compression test passed"
else
    fail_test "Compression test failed ($compression_failed/4 codecs failed)"
fi
echo ""

# 최종 리포트
log_info "=== Test Summary ==="
echo ""
echo -e "Passed: $PASSED_TESTS, Failed: $FAILED_TESTS, Skipped: $SKIPPED_TESTS (Total: $TOTAL_TESTS)"
echo ""
if [ "$FAILED_TESTS" -eq 0 ]; then
    log_success "Kafka CLI compatibility test completed!"
    log_info "Detailed logs saved in: $RESULTS_DIR"
    exit 0
else
    log_error "Kafka CLI compatibility test completed with failures"
    log_info "Detailed logs saved in: $RESULTS_DIR"
    exit 1
fi
