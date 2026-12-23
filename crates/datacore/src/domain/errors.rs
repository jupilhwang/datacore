// Typed storage layer errors.

use std::fmt;

impl StorageError {
    pub fn msg(&self) -> String {
        self.message.clone()
    }
    pub fn code(&self) -> isize {
        match self.error_code {
            StorageErrorCode::topic_not_found => 0,
            StorageErrorCode::partition_not_found => 1,
            StorageErrorCode::offset_out_of_range => 2,
            StorageErrorCode::storage_error => 3,
            StorageErrorCode::unauthorized => 4,
            StorageErrorCode::invalid_argument => 5,
        }
    }
    pub fn is_not_found(&self) -> bool {
        matches!(
            self.error_code,
            StorageErrorCode::topic_not_found | StorageErrorCode::partition_not_found
        )
    }
    pub fn is_out_of_range(&self) -> bool {
        matches!(self.error_code, StorageErrorCode::offset_out_of_range)
    }
}

impl fmt::Display for StorageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for StorageError {}

#[derive(Debug)]
pub enum StorageErrorCode {
    topic_not_found,
    partition_not_found,
    offset_out_of_range,
    storage_error,
    unauthorized,
    invalid_argument,
}

#[derive(Debug)]
pub struct StorageError {
    pub error_code: StorageErrorCode,
    pub message: String,
}

pub fn new_storage_error(
    code: StorageErrorCode,
    message: String,
) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(StorageError {
        error_code: code,
        message,
    })
}
