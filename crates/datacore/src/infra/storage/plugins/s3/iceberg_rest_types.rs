// @generated from src/infra/storage/plugins/s3/iceberg_rest_types.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct IcebergDeleteFile {
    pub content_type: String,
    pub file_path: String,
    pub file_format: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub referenced_data_file: String,
    pub equality_ids: Vec<isize>,
    pub partition: std::collections::HashMap<String, String>,
}

pub struct IcebergDeletionVector {
    pub storage_type: String,
    pub data: String,
    pub path: String,
    pub offset: i64,
    pub length: i64,
    pub cardinality: i64,
}
