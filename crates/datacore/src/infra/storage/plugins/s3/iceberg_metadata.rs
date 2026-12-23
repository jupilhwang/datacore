// Iceberg snapshot and metadata file helpers.

use crate::infra::storage::plugins::s3::iceberg_catalog::metadata_to_json_str;
use crate::infra::storage::plugins::s3::{IcebergDataFile, IcebergManifest};
use crate::service::port::IcebergSnapshot;
use std::collections::HashMap;

fn now_ms_im() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::IcebergWriter {
    pub fn encode_metadata_json(&self) -> String {
        metadata_to_json_str(&self.table_metadata)
    }
    pub fn write_metadata_file(&mut self) -> Result<String, String> {
        let loc = self
            .table_metadata
            .location
            .trim_end_matches('/')
            .to_string();
        let path = format!(
            "{}/metadata/{:05}-{}.json",
            loc,
            self.table_metadata.snapshots.len(),
            self.table_metadata.table_uuid
        );
        let data = self.encode_metadata_json().into_bytes();
        self.adapter.put_object(path.clone(), data)?;
        Ok(path)
    }
    pub fn create_snapshot(
        &mut self,
        data_files: Vec<IcebergDataFile>,
        topic: String,
    ) -> Result<IcebergSnapshot, String> {
        let snapshot_id = crate::infra::storage::plugins::s3::generate_snapshot_id();
        let manifest_path = self.generate_manifest_path(snapshot_id);
        let added_rows: i64 = data_files.iter().map(|f| f.record_count).sum();
        let manifest = IcebergManifest {
            manifest_path: manifest_path.clone(),
            manifest_length: 0,
            snapshot_id,
            added_files: data_files.len() as isize,
            deleted_files: 0,
            added_rows,
            deleted_rows: 0,
        };
        let manifest_data = self.encode_manifest(data_files)?;
        self.adapter.put_object(manifest_path, manifest_data)?;
        let manifest_list_path = self.generate_manifest_list_path(snapshot_id);
        let list_data = self.encode_manifest_list(manifest)?;
        self.adapter
            .put_object(manifest_list_path.clone(), list_data)?;
        let mut summary = HashMap::new();
        summary.insert("operation".to_string(), "append".to_string());
        summary.insert("added-files".to_string(), "1".to_string());
        summary.insert("added-records".to_string(), added_rows.to_string());
        summary.insert("topic".to_string(), topic);
        let snapshot = IcebergSnapshot {
            snapshot_id,
            timestamp_ms: now_ms_im(),
            manifest_list: manifest_list_path,
            schema_id: self.current_schema.schema_id,
            summary,
        };
        self.table_metadata.snapshots.push(snapshot.clone());
        self.table_metadata.current_snapshot_id = snapshot_id;
        self.table_metadata.last_updated_ms = snapshot.timestamp_ms;
        let _ = self.write_metadata_file();
        Ok(snapshot)
    }
    pub fn generate_manifest_path(&self, snapshot_id: i64) -> String {
        format!(
            "{}/metadata/snap-{}-{}.avro",
            self.table_metadata.location.trim_end_matches('/'),
            snapshot_id,
            self.table_metadata.table_uuid
        )
    }
    pub fn generate_manifest_list_path(&self, snapshot_id: i64) -> String {
        format!(
            "{}/metadata/snap-{}-{}-manifest-list.avro",
            self.table_metadata.location.trim_end_matches('/'),
            snapshot_id,
            self.table_metadata.table_uuid
        )
    }
    pub fn time_travel(&mut self, snapshot_id: i64) -> bool {
        if self
            .table_metadata
            .snapshots
            .iter()
            .any(|s| s.snapshot_id == snapshot_id)
        {
            self.table_metadata.current_snapshot_id = snapshot_id;
            true
        } else {
            false
        }
    }
    pub fn list_snapshots(&self) -> Vec<IcebergSnapshot> {
        self.table_metadata.snapshots.clone()
    }
}
