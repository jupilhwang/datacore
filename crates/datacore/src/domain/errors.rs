// @generated from src/domain/errors.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl StorageError {
    pub fn msg(&self) -> String {
        todo!()
    }
    pub fn code(&self) -> isize {
        todo!()
    }
    pub fn is_not_found(&self) -> bool {
        todo!()
    }
    pub fn is_out_of_range(&self) -> bool {
        todo!()
    }
}

pub enum StorageErrorCode {
    topic_not_found,
    partition_not_found,
    offset_out_of_range,
    storage_error,
    unauthorized,
    invalid_argument,
}

pub struct StorageError {
    pub error_code: StorageErrorCode,
    pub message: String,
}

pub fn new_storage_error(
    code: StorageErrorCode,
    message: String,
) -> Box<dyn std::error::Error + Send + Sync> {
    todo!()
}
