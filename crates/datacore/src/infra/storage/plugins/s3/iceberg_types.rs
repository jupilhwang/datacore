// Iceberg type helpers.

use std::sync::atomic::{AtomicI64, Ordering};

static SNAPSHOT_COUNTER: AtomicI64 = AtomicI64::new(1);

#[derive(Clone, Debug)]
pub struct IcebergManifest {
    pub manifest_path: String,
    pub manifest_length: i64,
    pub snapshot_id: i64,
    pub added_files: isize,
    pub deleted_files: isize,
    pub added_rows: i64,
    pub deleted_rows: i64,
}

#[derive(Clone, Debug)]
pub struct IcebergDataFile {
    pub file_path: String,
    pub file_format: String,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    pub column_sizes: std::collections::HashMap<isize, i64>,
    pub value_counts: std::collections::HashMap<isize, i64>,
    pub null_value_counts: std::collections::HashMap<isize, i64>,
    pub lower_bounds: std::collections::HashMap<isize, Vec<u8>>,
    pub upper_bounds: std::collections::HashMap<isize, Vec<u8>>,
    pub partition: std::collections::HashMap<String, String>,
    pub row_lineage_first: i64,
    pub row_lineage_last: i64,
}

#[derive(Clone, Debug)]
pub struct IcebergCatalogConfig {
    pub catalog_type: String,
    pub warehouse: String,
    pub region: String,
    pub endpoint: String,
    pub format_version: isize,
}

pub fn generate_snapshot_id() -> i64 {
    let c = SNAPSHOT_COUNTER.fetch_add(1, Ordering::Relaxed);
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    (millis << 20) ^ (c & 0xfffff)
}

#[derive(Clone, Debug)]
pub struct IcebergConfig {
    pub enabled: bool,
    pub format: String,
    pub compression: String,
    pub write_mode: String,
    pub partition_by: Vec<String>,
    pub max_rows_per_file: isize,
    pub max_file_size_mb: isize,
    pub schema_evolution: bool,
    pub format_version: isize,
}

pub fn create_partition_spec_from_config(
    partition_by: Vec<String>,
) -> crate::service::port::IcebergPartitionSpec {
    let fields = partition_by
        .into_iter()
        .enumerate()
        .map(|(i, name)| crate::service::port::IcebergPartitionField {
            source_id: i as isize + 1,
            field_id: i as isize + 1000,
            name,
            transform: "identity".to_string(),
            transform_args: Vec::new(),
        })
        .collect();
    crate::service::port::IcebergPartitionSpec { spec_id: 0, fields }
}
