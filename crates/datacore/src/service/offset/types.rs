// DataCore Rust implementation.

impl OffsetError {
    pub fn to_error_code(&self) -> i16 {
        todo!()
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
