// Hadoop-style Iceberg catalog backed by an object store.

use crate::service::port::{
    IcebergField, IcebergMetadata, IcebergPartitionField, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot, IcebergTableIdentifier, ObjectInfo, ObjectStorePort, ObjectStoreReaderPort,
    ObjectStoreWriterPort,
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn now_ms_ic() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn metadata_to_json_str(m: &IcebergMetadata) -> String {
    json!({
        "format_version": m.format_version,
        "table_uuid": m.table_uuid,
        "location": m.location,
        "last_updated_ms": m.last_updated_ms,
        "current_schema_id": m.current_schema_id,
        "default_spec_id": m.default_spec_id,
        "current_snapshot_id": m.current_snapshot_id,
        "properties": m.properties,
        "schemas": m.schemas.iter().map(|s| json!({
            "schema_id": s.schema_id,
            "identifier_field_ids": s.identifier_field_ids,
            "fields": s.fields.iter().map(|f| json!({
                "id": f.id, "name": f.name, "type": f.typ, "required": f.required, "default_value": f.default_value
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "partition_specs": m.partition_specs.iter().map(|s| json!({
            "spec_id": s.spec_id,
            "fields": s.fields.iter().map(|f| json!({
                "source_id": f.source_id, "field_id": f.field_id, "name": f.name,
                "transform": f.transform, "transform_args": f.transform_args
            })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "snapshots": m.snapshots.iter().map(|s| json!({
            "snapshot_id": s.snapshot_id, "timestamp_ms": s.timestamp_ms,
            "manifest_list": s.manifest_list, "schema_id": s.schema_id, "summary": s.summary
        })).collect::<Vec<_>>(),
    })
    .to_string()
}

pub(crate) fn metadata_from_json_str(s: &str) -> Result<IcebergMetadata, String> {
    let v: Value = serde_json::from_str(s).map_err(|e| e.to_string())?;
    let schemas = v
        .get("schemas")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .map(|s| IcebergSchema {
                    schema_id: s.get("schema_id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                    identifier_field_ids: s
                        .get("identifier_field_ids")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .filter_map(|x| x.as_i64().map(|n| n as isize))
                                .collect()
                        })
                        .unwrap_or_default(),
                    fields: s
                        .get("fields")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .map(|f| IcebergField {
                                    id: f.get("id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                                    name: f
                                        .get("name")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    typ: f
                                        .get("type")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("string")
                                        .to_string(),
                                    required: f
                                        .get("required")
                                        .and_then(|x| x.as_bool())
                                        .unwrap_or(false),
                                    default_value: f
                                        .get("default_value")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let specs = v
        .get("partition_specs")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .map(|s| IcebergPartitionSpec {
                    spec_id: s.get("spec_id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                    fields: s
                        .get("fields")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .map(|f| IcebergPartitionField {
                                    source_id: f
                                        .get("source_id")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0)
                                        as isize,
                                    field_id: f
                                        .get("field_id")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0)
                                        as isize,
                                    name: f
                                        .get("name")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("")
                                        .to_string(),
                                    transform: f
                                        .get("transform")
                                        .and_then(|x| x.as_str())
                                        .unwrap_or("identity")
                                        .to_string(),
                                    transform_args: f
                                        .get("transform_args")
                                        .and_then(|x| x.as_array())
                                        .map(|a| {
                                            a.iter()
                                                .filter_map(|x| x.as_str().map(str::to_string))
                                                .collect()
                                        })
                                        .unwrap_or_default(),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let snapshots = v
        .get("snapshots")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .map(|s| IcebergSnapshot {
                    snapshot_id: s.get("snapshot_id").and_then(|x| x.as_i64()).unwrap_or(0),
                    timestamp_ms: s.get("timestamp_ms").and_then(|x| x.as_i64()).unwrap_or(0),
                    manifest_list: s
                        .get("manifest_list")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    schema_id: s.get("schema_id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                    summary: s
                        .get("summary")
                        .and_then(|x| x.as_object())
                        .map(|o| {
                            o.iter()
                                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    let properties = v
        .get("properties")
        .and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                .collect()
        })
        .unwrap_or_default();
    Ok(IcebergMetadata {
        format_version: v
            .get("format_version")
            .and_then(|x| x.as_i64())
            .unwrap_or(2) as isize,
        table_uuid: v
            .get("table_uuid")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        location: v
            .get("location")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        last_updated_ms: v
            .get("last_updated_ms")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        schemas,
        current_schema_id: v
            .get("current_schema_id")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as isize,
        partition_specs: specs,
        default_spec_id: v
            .get("default_spec_id")
            .and_then(|x| x.as_i64())
            .unwrap_or(0) as isize,
        snapshots,
        current_snapshot_id: v
            .get("current_snapshot_id")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1),
        properties,
    })
}

impl HadoopCatalog {
    pub fn cache_put(&mut self, cache_key: String, metadata: IcebergMetadata) {
        self.metadata_cache.insert(
            cache_key,
            CachedIcebergMetadata {
                metadata,
                cached_at: now_ms_ic(),
            },
        );
    }
    pub fn invalidate_cache(&mut self, key: String) {
        self.metadata_cache.remove(&key);
    }
    pub fn create_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        schema: IcebergSchema,
        spec: IcebergPartitionSpec,
        location: String,
    ) -> Result<IcebergMetadata, String> {
        let path = self.table_path(identifier.clone());
        let loc = if location.is_empty() {
            path.clone()
        } else {
            location
        };
        let uuid = crate::service::port::generate_table_uuid(path.clone());
        let metadata = IcebergMetadata {
            format_version: 2,
            table_uuid: uuid.clone(),
            location: loc.clone(),
            last_updated_ms: now_ms_ic(),
            schemas: vec![schema.clone()],
            current_schema_id: schema.schema_id,
            partition_specs: vec![spec.clone()],
            default_spec_id: spec.spec_id,
            snapshots: Vec::new(),
            current_snapshot_id: -1,
            properties: HashMap::new(),
        };
        let metadata_location =
            format!("{}/metadata/00000-{}.json", loc.trim_end_matches('/'), uuid);
        let data = encode_metadata(metadata.clone()).into_bytes();
        self.adapter.put_object(metadata_location.clone(), data)?;
        self.cache_put(path, metadata.clone());
        self.cache_put(metadata_location, metadata.clone());
        Ok(metadata)
    }
    pub fn load_table(
        &mut self,
        identifier: IcebergTableIdentifier,
    ) -> Result<IcebergMetadata, String> {
        let path = self.table_path(identifier);
        self.metadata_cache
            .get(&path)
            .map(|c| c.metadata.clone())
            .ok_or_else(|| format!("table not found: {}", path))
    }
    pub fn update_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        mut metadata: IcebergMetadata,
    ) -> Result<(), String> {
        let path = self.table_path(identifier);
        metadata.last_updated_ms = now_ms_ic();
        let metadata_location = format!(
            "{}/metadata/{:05}-{}.json",
            metadata.location.trim_end_matches('/'),
            metadata.snapshots.len(),
            metadata.table_uuid
        );
        let data = encode_metadata(metadata.clone()).into_bytes();
        self.adapter.put_object(metadata_location.clone(), data)?;
        self.cache_put(path, metadata.clone());
        self.cache_put(metadata_location, metadata);
        Ok(())
    }
    pub fn drop_table(&mut self, identifier: IcebergTableIdentifier) -> Result<(), String> {
        let path = self.table_path(identifier);
        if self.metadata_cache.remove(&path).is_none() {
            return Err(format!("table not found: {}", path));
        }
        Ok(())
    }
    pub fn list_tables(
        &mut self,
        namespace: Vec<String>,
    ) -> Result<Vec<IcebergTableIdentifier>, String> {
        let ns_path = self.namespace_path(namespace.clone());
        let prefix = format!("{}/", ns_path.trim_end_matches('/'));
        let mut out = Vec::new();
        for key in self.metadata_cache.keys() {
            if key.starts_with(&prefix)
                && !key.ends_with(".json")
                && !key[prefix.len()..].contains('/')
            {
                let name = key[prefix.len()..].to_string();
                out.push(IcebergTableIdentifier {
                    namespace: namespace.clone(),
                    name,
                });
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }
    pub fn namespace_exists(&mut self, namespace: Vec<String>) -> bool {
        let ns_path = self.namespace_path(namespace);
        if self.metadata_cache.contains_key(&ns_path) {
            return true;
        }
        let prefix = format!("{}/", ns_path.trim_end_matches('/'));
        self.metadata_cache.keys().any(|k| k.starts_with(&prefix))
    }
    pub fn create_namespace(&mut self, namespace: Vec<String>) -> Result<(), String> {
        let ns_path = self.namespace_path(namespace);
        let metadata = IcebergMetadata {
            format_version: 2,
            table_uuid: String::new(),
            location: ns_path.clone(),
            last_updated_ms: now_ms_ic(),
            schemas: Vec::new(),
            current_schema_id: 0,
            partition_specs: Vec::new(),
            default_spec_id: 0,
            snapshots: Vec::new(),
            current_snapshot_id: -1,
            properties: HashMap::new(),
        };
        self.cache_put(ns_path, metadata);
        Ok(())
    }
    pub fn load_metadata_at(
        &mut self,
        metadata_location: String,
    ) -> Result<IcebergMetadata, String> {
        self.metadata_cache
            .get(&metadata_location)
            .map(|c| c.metadata.clone())
            .ok_or_else(|| format!("metadata not found: {}", metadata_location))
    }
    pub fn commit_metadata(
        &mut self,
        identifier: IcebergTableIdentifier,
        metadata: IcebergMetadata,
    ) -> Result<(), String> {
        self.update_table(identifier, metadata)
    }
    pub fn table_exists(&mut self, identifier: IcebergTableIdentifier) -> bool {
        let path = self.table_path(identifier);
        self.metadata_cache.contains_key(&path)
    }
    pub fn table_path(&mut self, identifier: IcebergTableIdentifier) -> String {
        format!(
            "{}/{}/{}",
            self.warehouse.trim_end_matches('/'),
            identifier.namespace.join("/"),
            identifier.name
        )
    }
    pub fn namespace_path(&mut self, namespace: Vec<String>) -> String {
        format!(
            "{}/{}",
            self.warehouse.trim_end_matches('/'),
            namespace.join("/")
        )
    }
    pub fn decode_metadata(&mut self, json_str: String) -> Result<IcebergMetadata, String> {
        metadata_from_json_str(&json_str)
    }
}

pub struct CachedIcebergMetadata {
    pub metadata: IcebergMetadata,
    pub cached_at: i64,
}

pub struct HadoopCatalog {
    pub adapter: Box<dyn ObjectStorePort>,
    pub warehouse: String,
    pub properties: HashMap<String, String>,
    pub metadata_cache: HashMap<String, CachedIcebergMetadata>,
    pub metadata_lock: std::sync::RwLock<()>,
}

pub fn new_hadoop_catalog(
    adapter: Box<dyn ObjectStorePort>,
    warehouse: String,
) -> Box<HadoopCatalog> {
    Box::new(HadoopCatalog {
        adapter,
        warehouse,
        properties: HashMap::new(),
        metadata_cache: HashMap::new(),
        metadata_lock: std::sync::RwLock::new(()),
    })
}

pub fn encode_metadata(metadata: IcebergMetadata) -> String {
    metadata_to_json_str(&metadata)
}

impl ObjectStoreReaderPort for crate::infra::storage::plugins::s3::S3StorageAdapter {
    fn get_object(
        &mut self,
        key: String,
        range_start: i64,
        range_end: serde_json::Value,
        _arg3: String,
    ) {
        let end = range_end.as_i64().unwrap_or(-1);
        let _ = crate::infra::storage::plugins::s3::S3StorageAdapter::get_object(
            self,
            key,
            range_start,
            end,
        );
    }
    fn list_objects(&mut self, prefix: String) -> Result<Vec<ObjectInfo>, String> {
        crate::infra::storage::plugins::s3::S3StorageAdapter::list_objects(self, prefix)
    }
    fn read_object(&mut self, key: String) -> Result<Vec<u8>, String> {
        let (data, _etag) =
            crate::infra::storage::plugins::s3::S3StorageAdapter::get_object(self, key, 0, -1)?;
        Ok(data)
    }
}

impl ObjectStoreWriterPort for crate::infra::storage::plugins::s3::S3StorageAdapter {
    fn put_object(&mut self, key: String, data: Vec<u8>) -> Result<(), String> {
        crate::infra::storage::plugins::s3::S3StorageAdapter::put_object(self, key, data)
    }
    fn delete_object(&mut self, key: String) -> Result<(), String> {
        crate::infra::storage::plugins::s3::S3StorageAdapter::delete_object(self, key)
    }
    fn delete_objects_with_prefix(&mut self, prefix: String) -> Result<(), String> {
        crate::infra::storage::plugins::s3::S3StorageAdapter::delete_objects_with_prefix(
            self, prefix,
        )
    }
}

impl ObjectStorePort for crate::infra::storage::plugins::s3::S3StorageAdapter {}
