// @generated from src/infra/protocol/kafka/handler_produce_test.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub fn create_produce_test_handler() -> (
    Box<crate::infra::storage::plugins::memory::MemoryStorageAdapter>,
    crate::infra::protocol::kafka::Handler,
) {
    todo!()
}

pub fn make_record_batch_bytes(key: Vec<u8>, value: Vec<u8>) -> Vec<u8> {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_process_produce_basic() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_process_produce_auto_create_topic() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_process_produce_empty_records() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_process_produce_multiple_partitions() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_produce_response_encode_v0() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_produce_response_encode_v9_flexible() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_build_produce_error_response_typed() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_build_produce_error_response_legacy() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_produce_partition_not_found_returns_partition_error() {
    todo!()
}

#[test]
#[ignore = "V test pending Rust port"]
pub fn test_produce_auto_create_still_works_for_missing_topic() {
    todo!()
}
