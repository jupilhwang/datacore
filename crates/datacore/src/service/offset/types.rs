// Offset error types.

impl OffsetError {
    pub fn to_error_code(&self) -> i16 {
        match self {
            OffsetError::none => 0,
            OffsetError::invalid_group_id => crate::domain::ErrorCode::invalid_group_id as i16,
            OffsetError::group_not_found => crate::domain::ErrorCode::group_id_not_found as i16,
            OffsetError::invalid_topic => crate::domain::ErrorCode::invalid_topic_exception as i16,
            OffsetError::topic_not_found => {
                crate::domain::ErrorCode::unknown_topic_or_partition as i16
            }
            OffsetError::partition_out_of_range => {
                crate::domain::ErrorCode::unknown_topic_or_partition as i16
            }
            OffsetError::storage_error => crate::domain::ErrorCode::unknown_server_error as i16,
            OffsetError::unknown_error => crate::domain::ErrorCode::unknown_server_error as i16,
        }
    }
}

pub enum OffsetError {
    none,
    invalid_group_id,
    group_not_found,
    invalid_topic,
    topic_not_found,
    partition_out_of_range,
    storage_error,
    unknown_error,
}
