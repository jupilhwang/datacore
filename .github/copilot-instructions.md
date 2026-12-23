# DataCore 개발 가이드라인 (Rust)

DataCore는 Apache Kafka 호환 메시지 브로커이며 Rust로 구현됩니다.

## 빌드 및 테스트
- 빌드: `cargo build --workspace` / 릴리즈: `make build`
- 테스트: `cargo test --workspace`
- 포맷/린트: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets`
- Kafka CLI 호환성: `make test-compat`

## 코드 규칙
- Rust 표준 스타일(`cargo fmt`)과 `snake_case`(함수/변수/모듈), `PascalCase`(타입/트레이트)를 사용합니다.
- 레이어 의존성: Interface -> Infra -> Service -> Domain.
- 에러는 `Result`/`Option`으로 전파하고 라이브러리 코드에서 panic을 피합니다.
- 새 기능에는 통합/단위 테스트를 추가합니다.

## 브랜치/커밋
- `feature/`, `bugfix/`, `refactor/`, `docs/` 브랜치를 사용합니다.
- Conventional Commits: `feat(scope): description`, `fix(scope): description`.
- 버전은 `crates/datacore/Cargo.toml`의 `version`을 갱신합니다.
