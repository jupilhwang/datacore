# Lessons Learned

<!-- Entry format:
## ErrorPattern_YYYY-MM-DD_<short-description>
- **Trigger**: When this mistake occurs
- **Mistake**: What went wrong
- **Rule**: Prevention rule going forward
- **Project**: Project name or 'global'
-->

## Pattern_2026-03-29_hot-path-clone-elimination

- **Category**: Performance / V lang
- **Pattern**: V lang의 `[]u8.clone()`은 hot path에서 가장 큰 성능 저하 원인. `raw_records.clone()` 제거만으로 produce 요청당 수 MB 할당 제거.
- **Rule**: hot path에서 clone이 필요한지 "downstream에서 mutation하는가?"로 판단. Read-only면 reference copy 충분.
- **Prevention**: hot path에서 `clone()` 호출 발견 시 downstream 코드 경로 전체를 추적하여 실제 mutation 여부를 확인. Read-only 경로면 clone 제거. 의심 시 `mut` 파라미터 유무로 판별.
- **Project**: DataCore

## Pattern_2026-03-29_typed-error-auto-create-trap

- **Category**: Error Handling / Side Effects
- **Pattern**: `is_not_found()`가 여러 에러 코드를 묶을 때, auto-create 같은 side-effect가 있는 분기에서 의도치 않은 코드가 트리거됨. `partition_not_found`가 topic auto-create를 유발하는 버그.
- **Rule**: side-effect 있는 에러 분기에서는 항상 가장 구체적인 에러 코드를 체크할 것. 범용 is_*() 메서드 사용 금지.
- **Prevention**: 에러 분기에서 side-effect(create, delete, modify) 동작이 있으면 구체적 에러 코드(예: `topic_not_found`)만 매칭. `is_not_found()` 같은 범용 그룹 메서드는 read-only 분기에서만 사용.
- **Project**: DataCore

## Pattern_2026-03-29_streaming-port-isp

- **Category**: Architecture / ISP / Clean Architecture
- **Pattern**: gRPC/WebSocket/SSE 핸들러가 concrete streaming service를 직접 import하면 infra->service 역방향 의존. 프로토콜별 Port 인터페이스 분리가 Clean Architecture 해결책.
- **Rule**: infra handler가 service 구현체를 직접 참조하면 ISP Port를 만들어 service/port에 정의하고, composition root(interface layer)에서 주입.
- **Prevention**: 새 infra handler 작성 시 service 직접 import 여부를 즉시 확인. import가 있으면 Port 인터페이스를 service/port에 정의하고, handler는 Port만 의존하도록 리팩토링. composition root(startup.v 또는 factory)에서 concrete를 주입.
- **Project**: DataCore

---

## Pattern_2026-03-26_ObjectStore-ISP-ReaderWriter

- **Category**: Architecture / ISP
- **Pattern**: ObjectStorePort를 Reader(get_object, list_objects) / Writer(put_object, delete_object, delete_objects) / Composite(Reader+Writer) 3단계로 분리. S3TransactionClient(3 메서드)가 ObjectStorePort(5 메서드)를 만족시키지만, 실제 소비자(iceberg_catalog)는 ObjectStoreReaderPort(2 메서드)만 요구.
- **Root cause**: 단일 ObjectStore 인터페이스에 read/write가 혼재하여, read-only 소비자도 write 의존성을 강제 수용.
- **Fix**: ISP split -- ObjectStoreReaderPort, ObjectStoreWriterPort, ObjectStorePort(=Reader+Writer). 각 소비자가 최소 인터페이스만 의존.
- **Prevention**: 새 Port 인터페이스 설계 시 CQS(Command/Query Separation) 관점에서 read-only, write-only, full 3계층 분리를 기본으로 적용. 소비자가 실제로 호출하는 메서드만 인터페이스에 포함(ISP).
- **Project**: DataCore

## Pattern_2026-03-26_JSON-stdlib-migration

- **Category**: Refactoring / Performance
- **Pattern**: json2.decode[json2.Any](raw) + as_map()/arr() 패턴으로 수동 character-scanning JSON 파서 550줄 제거. 핵심: 한 번 decode -> map[string]json2.Any 순회 vs 반복 extract_json_string() 호출(매번 전체 re-parse).
- **Root cause**: 프로젝트 초기 x.json2가 experimental 단계일 때 수동 파서를 작성. stdlib 안정화 이후에도 마이그레이션이 지연됨.
- **Fix**: decode-once-access-map 패턴으로 hot-path 전환. legacy extract_* 함수는 단일 필드 추출 전용으로 유지하되, hot-path에서는 사용 금지.
- **Prevention**: stdlib에 동등 기능이 존재하면 수동 구현 대신 stdlib 우선 사용. 마이그레이션 시 hot-path(다수 필드 접근)와 cold-path(단일 필드 추출)를 구분하여 패턴 선택.
- **Project**: DataCore

## Pattern_2026-03-26_ETag-CAS-retry

- **Category**: Concurrency / Distributed Systems
- **Pattern**: S3 conditional PUT(If-Match/If-None-Match)로 lock-free 낙관적 동시성 제어. retry 시 data conflict(version mismatch)와 CAS conflict(etag mismatch)를 구분하여 처리. backoff는 지수적(100ms, 200ms, 400ms) + jitter.
- **Root cause**: cluster_metadata의 read-modify-write가 락 없이 수행되어 last-write-wins 경합 발생.
- **Fix**: CasResult enum(success/etag_mismatch/data_conflict/max_retries), cas_put 헬퍼, is_etag_mismatch_error 판별, 3-retry + exponential backoff.
- **Prevention**: 분산 스토리지의 read-modify-write는 항상 CAS(Compare-And-Swap)를 기본으로 적용. retry 로직에서 conflict 유형(version vs etag vs transient)을 구분하여 각기 다른 복구 전략 사용.
- **Project**: DataCore

---

## ErrorPattern_2026-03-25_TOCTOU-cache-refresh
- Pattern: Read cache under rlock, fetch external data, write back stale value under write lock
- Root cause: Lock downgrade gap allows concurrent writes to be lost
- Fix: Re-read cache under write lock before merging external data
- Prevention: Always re-read shared state under exclusive lock before modify-write

## Pattern_2026-03-25_validate-at-boundary
- Pattern: S3 key path traversal via user-supplied identifiers
- Root cause: Validation applied at internal functions, not at public API boundary
- Fix: validate_identifier() at every public entry point (25+ sites)
- Prevention: Always validate user input at the outermost boundary of storage adapters

## Pattern_2026-03-25_indexed-parallel-results
- Pattern: Channel-based collection loses ordering in parallel downloads
- Root cause: Channel receive order != spawn order
- Fix: Pre-allocated indexed array, each goroutine writes to its index slot
- Prevention: Never rely on channel ordering for parallel results; use indexed arrays

---

## ErrorPattern_2026-03-25_pub-removal-external-caller-check

**Category**: Refactoring  
**Problem**: 대규모 pub fn -> fn 전환 시 V 언어의 모듈 시스템과 테스트 파일 특성을 고려하지 않으면 컴파일 실패 발생.  
**Pattern**:
1. V lang에서 _test.v 파일은 별도 module (module xxx_test)로 취급 -- pub 필요 여부가 달라짐
2. startup.v 등 진입점에서 호출하는 메서드는 반드시 pub 유지 (make build로 검증)
3. 모듈 내부의 cross-file 호출은 fn으로 충분 (같은 directory = 같은 module)
4. Port 인터페이스 구현 메서드는 반드시 pub (V duck typing 요구)
5. 순서: (1) 제거 후 (2) v test로 컴파일 검증 (3) make build로 full 검증 -- 3단계 모두 필요

**Prevention**: pub 제거 전 해당 함수의 호출자를 모듈 경계 기준으로 분류. 테스트 파일과 바이너리 진입점을 반드시 확인. 단계별 검증(v test -> make build)으로 regression 탐지.

---

## ErrorPattern_2026-03-25_handler-dip-port-design

**Category**: Architecture / DIP  
**Problem**: Handler의 concrete 의존성을 Port 인터페이스로 전환할 때 인터페이스 설계 원칙(ISP)을 위반하기 쉬움.  
**Pattern**:
1. Port 인터페이스는 concrete 구현체의 메서드를 그대로 복사하지 말 것 -- handler가 실제로 사용하는 메서드만 포함 (ISP)
2. BrokerRegistryPort 사례: concrete는 register/deregister/heartbeat + query를 모두 포함하나, handler는 query만 필요 -> ISP split
3. CompressionType 같은 infra enum은 Port에서 primitive(i16)로 변환하고, Adapter에서 bridge
4. Factory 패턴(Composition Root)으로 concrete wiring을 handler.v에서 완전히 격리
5. Sub-handler 패턴 도입 시 Handler 필드와 Sub-handler 필드의 중복 주의 -- 하나만 유지할 것

**Prevention**: Port 인터페이스 설계 시 consumer(handler)가 실제로 호출하는 메서드만 나열. CQS 원칙(Command/Query 분리)을 적용하여 lifecycle(Command)과 query를 별도 Port로 분리. Composition Root에서만 concrete를 조립.

---

## ErrorPattern_2026-03-25_god-function-extract-pattern

**Category**: Refactoring  
**Problem**: Extracting helpers from God Functions in V language requires careful handling of `mut` parameters, `!` Result type propagation, and V's struct method receiver semantics.  
**Pattern**: When splitting a V method `fn (h Handler) process_x(...)`, extracted helpers must receive the Handler reference explicitly: `fn (h Handler) helper(...)` or be standalone `fn helper(h Handler, ...)`. Use `mut` parameters only when mutation is needed. Propagate `!` with `result_fn()!` call syntax.  
**Prevention**: Before extracting, catalog all local variables the block reads/writes. Pass reads as parameters, writes as `mut` parameters or return values. Never change function behavior -- pure structural extraction.

---

## ErrorPattern_2026-03-25_dry-consolidation-with-tests

**Category**: Refactoring  
**Problem**: Consolidating duplicated code (metadata partition generation 2x, config entry 7x) risks changing behavior if the duplicates had subtle differences.  
**Pattern**: Before consolidating, diff the duplicated blocks character-by-character. Create the shared helper, then replace ONE call site first and run tests. Only then replace remaining call sites. If tests break, the duplicates were NOT identical.  
**Prevention**: Always verify duplicate equivalence before consolidation. Use tests as safety net for each replacement.

---

## ErrorPattern_2026-03-25_domain-import-contamination

- **Trigger**: 아키텍처 경계를 넘는 중복 코드를 제거할 때
- **Mistake**: domain/streaming.v의 `escape_json_str`을 `common.escape_json_string`으로 교체하면서 domain 레이어에 `import common`을 도입. Clean Architecture의 domain 순수성 위반.
- **Rule**: 중복 제거 시 import 방향이 Clean Architecture를 위반하지 않는지 반드시 검증. domain 레이어에서 외부 모듈 import가 필요하면, domain-private 인라인 헬퍼를 생성하여 domain 순수성 유지. 변경 후 `grep -r "import" domain/` 으로 외부 의존성 확인 필수.
- **Project**: DataCore

## ErrorPattern_2026-03-25_stateless-todo-revaluation

- **Trigger**: 코드베이스 건강성 감사에서 TODO/FIXME의 심각도를 평가할 때
- **Mistake**: 리밸런싱 관련 TODO를 CRITICAL로 분류했으나, 실제로는 stateless broker 설계 전환과 KIP-848 consumer group 프로토콜로 이미 해결된 문제였음.
- **Rule**: TODO 심각도를 평가할 때 반드시 현재 아키텍처 결정사항을 기준으로 재평가. 과거 설계의 잔재(vestigial code)는 아키텍처 전환으로 불필요해졌을 수 있음. 현재 설계 문서와 대조하여 실제 영향도를 판단할 것.
- **Project**: DataCore

## ErrorPattern_2026-03-25_vlang-or-empty-distinction

- **Trigger**: V 언어 `or {}` 패턴을 일괄 감사할 때
- **Mistake**: 169개 `or {}` 패턴을 모두 에러 삼키기로 간주하려 했으나, 92개는 cleanup 코드(`conn.close() or {}`)로 idiomatic V 패턴이었음. 실제 에러 삼키기는 17개뿐.
- **Rule**: V 언어 `or {}` 패턴은 두 가지로 구분: (1) Cleanup 코드 (close/defer/cleanup 함수) = 허용, (2) 비즈니스 로직 (상태 저장, 할당, 쓰기) = 반드시 수정. 감사 시 함수 컨텍스트를 확인하여 cleanup과 business logic을 분리할 것.
- **Project**: DataCore

## ErrorPattern_2026-03-25_thin-wrapper-dedup

- **Trigger**: 많은 외부 호출자를 가진 모듈의 중복 코드를 제거할 때
- **Mistake**: 276+ 호출자가 있는 infra/performance/core/utils.v의 함수들을 직접 삭제하고 import를 일괄 변경하려 했음. 대규모 변경은 regression 위험이 높음.
- **Rule**: 외부 호출자가 많은 모듈의 중복 제거 시, thin wrapper 패턴 사용. 기존 함수 시그니처를 유지하면서 내부 구현만 canonical 구현체(common.*)로 위임. API 안정성을 보장하면서 구현 중복을 제거. 호출자 수가 50+ 이면 wrapper 우선 고려.
- **Project**: DataCore

## ErrorPattern_2026-03-25_check-regression-detection

- **Trigger**: 다중 병렬 작업(G1: 4 tasks)이 각각 테스트를 통과했지만 통합 후 아키텍처 위반이 존재할 때
- **Mistake**: 개별 task 레벨 테스트 통과를 전체 품질 보장으로 오인. G1-Task D에서 도입된 domain 오염이 개별 테스트에서는 미검출.
- **Rule**: 병렬 작업 통합 후 반드시 전체 CHECK 수행. 개별 task 테스트 통과 != 전체 아키텍처 무결성. CHECK에서 아키텍처 제약 조건(domain 순수성, 의존성 방향, SOLID 원칙)을 자동 검증하여 개별 작업 간 간섭을 탐지할 것.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-recordbatch-header-size

- **Trigger**: RecordBatch를 파싱할 때 헤더 오프셋 계산
- **Mistake**: `header_size = 65` 잘못된 값 사용. records_count를 헤더 크기에 포함했거나 잘못 계산함.
- **Rule**: Kafka RecordBatch 헤더는 정확히 61바이트: baseOffset(8) + batchLength(4) + partitionLeaderEpoch(4) + magic(1) + crc(4) + attributes(2) + lastOffsetDelta(4) + baseTimestamp(8) + maxTimestamp(8) + producerId(8) + producerEpoch(2) + baseSequence(4) + recordCount(4) = 61. records_count는 헤더 이후 명시적으로 read해야 함.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-snappy-xerial-format

- **Trigger**: Snappy 압축 해제 시 Confluent/Java Kafka 클라이언트가 생성한 데이터 처리
- **Mistake**: 표준 snappy 형식만 지원하고 xerial snappy-java format을 미지원
- **Rule**: Kafka 클라이언트(특히 Confluent/Java)는 xerial snappy-java format 사용. magic bytes: PPY\0 (0x50 0x50 0x59 0x00) + version 1 + compat version 1 구조. 이후 4바이트 BE chunk_size -> snappy decompress 청크 루프 처리. 새 형식(일반 snappy stream)도 함께 지원해야 함.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-nullable-compact-array

- **Trigger**: nullable compact array를 응답에 쓸 때
- **Mistake**: 빈 배열(0x01)과 null(0x00)을 혼용하거나 null을 빈 배열로 잘못 인코딩
- **Rule**: Kafka nullable compact array 인코딩 규칙: null = 0x00 (`write_compact_array_len(-1)`), 빈 배열 = 0x01 (`write_compact_array_len(0)`), N개 원소 = N+1 (`write_compact_array_len(N)`). null과 빈 배열은 의미가 다름.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-nullable-struct-encoding

- **Trigger**: nullable struct(cursor 등)을 응답에 쓸 때
- **Mistake**: uvarint 또는 compact array 길이 방식으로 nullable struct presence byte를 인코딩
- **Rule**: Kafka nullable struct는 `write_i8(-1)` = 0xFF (null 표시), `write_i8(1)` = 0x01 (present 표시) 컨벤션 사용. compact array 길이 인코딩과 혼동하지 말 것.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-cursor-parsing

- **Trigger**: DescribeTopicPartitions request의 cursor 필드 파싱
- **Mistake**: uvarint로 cursor presence byte를 읽어 잘못된 값 해석
- **Rule**: cursor 파싱은 `read_i8()` 사용. -1(0xFF)이면 null cursor, 그 외 값이면 present cursor로 처리.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-fetch-recompression

- **Trigger**: Fetch handler에서 `compress_records_for_fetch()` 호출
- **Mistake**: RecordBatch 전체(헤더 포함)를 Fetch 응답 시 재압축하여 Consumer 파싱 오류 및 타임아웃 발생
- **Rule**: Fetch 응답 시 이미 저장된 RecordBatch를 그대로 반환해야 함. `compress_records_for_fetch`는 produce 경로에서만 사용. Fetch 경로에서는 재압축 금지, compression_type을 `.none`으로 고정.
- **Project**: DataCore

## ErrorPattern_2026-02-28_kafka-compression-length-prefix

- **Trigger**: gzip, lz4 압축 해제 시 Kafka가 생성한 데이터 처리
- **Mistake**: Kafka 특유의 4바이트 big-endian length prefix를 처리하지 않고 압축 해제 시도
- **Rule**: Kafka는 gzip/lz4 압축 데이터 앞에 4바이트 big-endian length prefix를 추가. 해제 전 `has_kafka_gzip_prefix()` / `has_kafka_lz4_prefix()` 로 확인 후 prefix 4바이트를 skip하고 실제 압축 데이터 전달.
- **Project**: DataCore

## ErrorPattern_2026-02-28_zstd-content-size-overflow

- **Trigger**: zstd 압축 해제 시 `ZSTD_getFrameContentSize()` 반환값을 int로 변환
- **Mistake**: u64 content_size를 int로 직접 캐스팅하여 ZSTD_CONTENTSIZE_UNKNOWN (u64 max = 0xFFFFFFFFFFFFFFFF) 처리 시 오버플로우 크래시
- **Rule**: `ZSTD_CONTENTSIZE_UNKNOWN` (u64 max)인 경우 streaming 분기로 처리. `content_size > max_int`이면 오버플로우 가드 적용. u64를 int로 직접 캐스팅하지 말 것.
- **Project**: DataCore

## ErrorPattern_2612230903_verify-v-and-rust-tests-before-done

- **Trigger**: V 코드를 Rust 스켈레톤으로 변환한 뒤 완료를 보고할 때
- **Mistake**: cargo check만 실행하고 기존 V 테스트/빌드와 Rust 전체 build/test를 실행하지 않은 채 완료로 보고함
- **Rule**: 변환 작업 완료 보고 전 기존 V 테스트(make test 또는 v test)와 Rust build/test(cargo build, cargo test, cargo clippy, cargo fmt --check)를 모두 실행하고 결과를 기록한다.
- **Project**: DataCore

## ErrorPattern_2612230929_check-kafka-client-before-skipping-e2e

- **Trigger**: 외부 Kafka 클라이언트로 E2E 검증이 필요한 상황
- **Mistake**: kcat/kafka-console-*만 찾고 없다고 판단해 Kafka 클라이언트 E2E 검증을 생략함
- **Rule**: E2E 검증 전 kcat, kafka-* CLI, Python kafka 모듈, 컨테이너 등 사용 가능한 Kafka 클라이언트를 모두 탐색하고 실제 produce/consume/metadata를 검증한다.
- **Project**: DataCore
