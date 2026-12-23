// Iceberg writer buffering and flushing.

use crate::infra::encoding::{ParquetMetadata, ParquetRecord};
use crate::infra::storage::plugins::s3::iceberg_catalog::metadata_to_json_str;
use crate::infra::storage::plugins::s3::{
    create_partition_spec_from_config, IcebergConfig, IcebergDataFile,
};
use crate::service::port::{
    generate_table_uuid, IcebergField, IcebergMetadata, IcebergPartitionSpec, IcebergSchema,
    IcebergTableIdentifier,
};
use std::collections::HashMap;

fn now_ms_iw() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl IcebergWriter {
    pub fn append_records(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<crate::domain::Record>,
        start_offset: i64,
    ) -> Result<(), String> {
        for (i, rec) in records.into_iter().enumerate() {
            let values = self.compute_partition_values(rec.clone());
            let key = self.partition_values_to_key(values);
            let headers = rec
                .headers
                .iter()
                .map(|(k, v)| format!("{}={}", k, String::from_utf8_lossy(v)))
                .collect::<Vec<_>>()
                .join(",");
            let pr = ParquetRecord {
                offset: start_offset + i as i64,
                timestamp: rec.timestamp,
                topic: topic.clone(),
                partition,
                key: rec.key,
                value: rec.value,
                headers,
            };
            self.partition_buffers.entry(key).or_default().push(pr);
        }
        Ok(())
    }
    pub fn compute_partition_values(
        &self,
        record: crate::domain::Record,
    ) -> HashMap<String, String> {
        let mut out = HashMap::new();
        for field in &self.partition_spec.fields {
            let val = match field.name.as_str() {
                "key" => String::from_utf8_lossy(&record.key).to_string(),
                "value" => String::from_utf8_lossy(&record.value).to_string(),
                "timestamp" => record.timestamp.to_string(),
                _ => String::new(),
            };
            out.insert(field.name.clone(), val);
        }
        out
    }
    pub fn partition_values_to_key(&self, values: HashMap<String, String>) -> String {
        if values.is_empty() {
            return "default".to_string();
        }
        let mut pairs: Vec<(String, String)> = values.into_iter().collect();
        pairs.sort();
        pairs
            .into_iter()
            .map(|(k, v)| format!("{}={}", k, v))
            .collect::<Vec<_>>()
            .join(",")
    }
    pub fn should_flush(&mut self) -> bool {
        let total: usize = self.partition_buffers.values().map(|v| v.len()).sum();
        let max = self.config.max_rows_per_file.max(1) as usize;
        total >= max
    }
    pub fn flush_all_partitions(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<Vec<IcebergDataFile>, String> {
        let keys: Vec<String> = self.partition_buffers.keys().cloned().collect();
        let mut data_files = Vec::new();
        for key in keys {
            let records = self.partition_buffers.remove(&key).unwrap_or_default();
            if records.is_empty() {
                continue;
            }
            let path = self.generate_data_file_path(topic.clone(), partition, key.clone());
            let mut data = Vec::new();
            let mut min_offset = i64::MAX;
            let mut max_offset = i64::MIN;
            for r in &records {
                min_offset = min_offset.min(r.offset);
                max_offset = max_offset.max(r.offset);
                data.extend_from_slice(
                    format!(
                        "{},{},{},{},{},{}\n",
                        r.offset,
                        r.timestamp,
                        r.topic,
                        r.partition,
                        String::from_utf8_lossy(&r.key),
                        String::from_utf8_lossy(&r.value)
                    )
                    .as_bytes(),
                );
            }
            let size = data.len() as i64;
            self.adapter.put_object(path.clone(), data)?;
            let mut value_counts = HashMap::new();
            value_counts.insert(1isize, records.len() as i64);
            data_files.push(IcebergDataFile {
                file_path: path,
                file_format: self.config.format.clone(),
                record_count: records.len() as i64,
                file_size_in_bytes: size,
                column_sizes: HashMap::new(),
                value_counts,
                null_value_counts: HashMap::new(),
                lower_bounds: HashMap::new(),
                upper_bounds: HashMap::new(),
                partition: self.parse_partition_key(key),
                row_lineage_first: if min_offset == i64::MAX {
                    0
                } else {
                    min_offset
                },
                row_lineage_last: if max_offset == i64::MIN {
                    0
                } else {
                    max_offset
                },
            });
        }
        if !data_files.is_empty() {
            self.create_snapshot(data_files.clone(), topic)?;
        }
        Ok(data_files)
    }
    pub fn collect_column_stats(&self, _data_file: IcebergDataFile, _metadata: ParquetMetadata) {}
    pub fn parse_partition_key(&self, key: String) -> HashMap<String, String> {
        let mut out = HashMap::new();
        if key == "default" || key.is_empty() {
            return out;
        }
        for pair in key.split(',') {
            if let Some((k, v)) = pair.split_once('=') {
                out.insert(k.to_string(), v.to_string());
            }
        }
        out
    }
    pub fn generate_data_file_path(
        &mut self,
        topic: String,
        partition: isize,
        partition_key: String,
    ) -> String {
        self.file_counter += 1;
        let safe_key = partition_key.replace(',', "_").replace('=', "-");
        format!(
            "{}/data/{}-{}-{}-{}.{}",
            self.table_metadata.location.trim_end_matches('/'),
            topic,
            partition,
            self.file_counter,
            if safe_key.is_empty() {
                "default"
            } else {
                &safe_key
            },
            self.config.format
        )
    }
}

pub struct IcebergWriter {
    pub adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
    pub config: IcebergConfig,
    pub table_metadata: IcebergMetadata,
    pub partition_buffers: HashMap<String, Vec<ParquetRecord>>,
    pub buffer_lock: std::sync::Mutex<()>,
    pub current_schema: IcebergSchema,
    pub partition_spec: IcebergPartitionSpec,
    pub file_counter: isize,
    pub table_identifier: IcebergTableIdentifier,
}

pub fn create_writer_metadata(
    config: IcebergConfig,
    table_location: String,
) -> (IcebergMetadata, IcebergSchema, IcebergPartitionSpec) {
    let location = normalize_s3_location(table_location);
    let schema = IcebergSchema {
        schema_id: 0,
        fields: vec![
            IcebergField {
                id: 1,
                name: "offset".to_string(),
                typ: "long".to_string(),
                required: true,
                default_value: String::new(),
            },
            IcebergField {
                id: 2,
                name: "timestamp".to_string(),
                typ: "long".to_string(),
                required: true,
                default_value: String::new(),
            },
            IcebergField {
                id: 3,
                name: "key".to_string(),
                typ: "binary".to_string(),
                required: false,
                default_value: String::new(),
            },
            IcebergField {
                id: 4,
                name: "value".to_string(),
                typ: "binary".to_string(),
                required: false,
                default_value: String::new(),
            },
            IcebergField {
                id: 5,
                name: "headers".to_string(),
                typ: "string".to_string(),
                required: false,
                default_value: String::new(),
            },
        ],
        identifier_field_ids: Vec::new(),
    };
    let spec = create_partition_spec_from_config(config.partition_by.clone());
    let metadata = IcebergMetadata {
        format_version: config.format_version,
        table_uuid: generate_table_uuid(location.clone()),
        location,
        last_updated_ms: now_ms_iw(),
        schemas: vec![schema.clone()],
        current_schema_id: 0,
        partition_specs: vec![spec.clone()],
        default_spec_id: 0,
        snapshots: Vec::new(),
        current_snapshot_id: -1,
        properties: HashMap::new(),
    };
    (metadata, schema, spec)
}

pub fn new_iceberg_writer(
    adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
    config: IcebergConfig,
    table_location: String,
) -> Result<Box<IcebergWriter>, String> {
    let (metadata, schema, spec) = create_writer_metadata(config.clone(), table_location);
    Ok(Box::new(IcebergWriter {
        adapter,
        config,
        table_metadata: metadata,
        partition_buffers: HashMap::new(),
        buffer_lock: std::sync::Mutex::new(()),
        current_schema: schema,
        partition_spec: spec,
        file_counter: 0,
        table_identifier: IcebergTableIdentifier {
            namespace: vec!["default".to_string()],
            name: "events".to_string(),
        },
    }))
}

pub fn new_iceberg_writer_with_catalog(
    adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
    config: IcebergConfig,
    table_location: String,
    mut catalog: Box<dyn crate::service::port::IcebergCatalog>,
    identifier: IcebergTableIdentifier,
) -> Result<Box<IcebergWriter>, String> {
    let (fallback_meta, schema, spec) =
        create_writer_metadata(config.clone(), table_location.clone());
    let metadata = match catalog.create_table(
        identifier.clone(),
        schema.clone(),
        spec.clone(),
        table_location,
    ) {
        Ok(m) => m,
        Err(_) => catalog
            .load_table(identifier.clone())
            .unwrap_or(fallback_meta),
    };
    Ok(Box::new(IcebergWriter {
        adapter,
        config,
        table_metadata: metadata,
        partition_buffers: HashMap::new(),
        buffer_lock: std::sync::Mutex::new(()),
        current_schema: schema,
        partition_spec: spec,
        file_counter: 0,
        table_identifier: identifier,
    }))
}

pub fn normalize_s3_location(location: String) -> String {
    let trimmed = location.trim_end_matches('/').to_string();
    if trimmed.is_empty() {
        "s3://warehouse".to_string()
    } else {
        trimmed
    }
}

#[allow(dead_code)]
fn _use_meta(_: fn(&IcebergMetadata) -> String) {
    let _ = metadata_to_json_str;
}
