// Glue-compatible Iceberg catalog (local in-memory table registry + SigV4 helpers).

use crate::infra::storage::plugins::s3::iceberg_catalog::{
    metadata_from_json_str, metadata_to_json_str, HadoopCatalog,
};
use crate::service::port::{
    IcebergMetadata, IcebergPartitionSpec, IcebergSchema, IcebergTableIdentifier,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

fn glue_store() -> &'static Mutex<HashMap<String, Vec<u8>>> {
    static STORE: OnceLock<Mutex<HashMap<String, Vec<u8>>>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn glue_namespaces() -> &'static Mutex<Vec<Vec<String>>> {
    static NS: OnceLock<Mutex<Vec<Vec<String>>>> = OnceLock::new();
    NS.get_or_init(|| Mutex::new(Vec::new()))
}

fn glue_key(namespace: &[String], name: &str) -> String {
    format!("glue/{}/{}", namespace.join("."), name)
}

fn now_ms_gc() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl GlueCatalog {
    fn load_local(&self, identifier: &IcebergTableIdentifier) -> Option<IcebergMetadata> {
        let key = glue_key(&identifier.namespace, &identifier.name);
        let store = glue_store().lock().unwrap();
        let data = store.get(&key)?;
        let s = String::from_utf8_lossy(data);
        metadata_from_json_str(&s).ok()
    }
    fn store_local(&self, identifier: &IcebergTableIdentifier, metadata: &IcebergMetadata) {
        let key = glue_key(&identifier.namespace, &identifier.name);
        let json = metadata_to_json_str(metadata);
        glue_store().lock().unwrap().insert(key, json.into_bytes());
    }
    pub fn create_table(
        &self,
        identifier: IcebergTableIdentifier,
        schema: IcebergSchema,
        spec: IcebergPartitionSpec,
        location: String,
    ) -> Result<IcebergMetadata, String> {
        let loc = if location.is_empty() {
            format!(
                "{}/{}",
                self.warehouse.trim_end_matches('/'),
                identifier.name
            )
        } else {
            location
        };
        let metadata = IcebergMetadata {
            format_version: 2,
            table_uuid: crate::service::port::generate_table_uuid(format!(
                "{}.{}",
                identifier.namespace.join("."),
                identifier.name
            )),
            location: loc,
            last_updated_ms: now_ms_gc(),
            schemas: vec![schema.clone()],
            current_schema_id: schema.schema_id,
            partition_specs: vec![spec.clone()],
            default_spec_id: spec.spec_id,
            snapshots: Vec::new(),
            current_snapshot_id: -1,
            properties: HashMap::new(),
        };
        self.store_local(&identifier, &metadata);
        Ok(metadata)
    }
    pub fn load_table(
        &self,
        identifier: IcebergTableIdentifier,
    ) -> Result<IcebergMetadata, String> {
        self.load_local(&identifier)
            .ok_or_else(|| format!("glue table not found: {}", identifier.name))
    }
    pub fn update_table(
        &self,
        identifier: IcebergTableIdentifier,
        metadata: IcebergMetadata,
    ) -> Result<(), String> {
        self.store_local(&identifier, &metadata);
        Ok(())
    }
    pub fn drop_table(&self, identifier: IcebergTableIdentifier) -> Result<(), String> {
        let key = glue_key(&identifier.namespace, &identifier.name);
        glue_store().lock().unwrap().remove(&key);
        Ok(())
    }
    pub fn list_tables(
        &self,
        namespace: Vec<String>,
    ) -> Result<Vec<IcebergTableIdentifier>, String> {
        let prefix = format!("glue/{}/", namespace.join("."));
        let store = glue_store().lock().unwrap();
        let mut out = Vec::new();
        for key in store.keys() {
            if let Some(rest) = key.strip_prefix(&prefix) {
                out.push(IcebergTableIdentifier {
                    namespace: namespace.clone(),
                    name: rest.to_string(),
                });
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }
    pub fn namespace_exists(&self, namespace: Vec<String>) -> bool {
        glue_namespaces().lock().unwrap().contains(&namespace)
    }
    pub fn create_namespace(&self, namespace: Vec<String>) -> Result<(), String> {
        let mut ns = glue_namespaces().lock().unwrap();
        if !ns.contains(&namespace) {
            ns.push(namespace);
        }
        Ok(())
    }
    pub fn load_metadata_at(
        &mut self,
        metadata_location: String,
    ) -> Result<IcebergMetadata, String> {
        if let Some(meta) = self.adapter.object_store.get(&metadata_location) {
            if let Ok(m) = metadata_from_json_str(&String::from_utf8_lossy(meta)) {
                return Ok(m);
            }
        }
        Err(format!("metadata not found: {}", metadata_location))
    }
    pub fn export_table(
        &self,
        identifier: IcebergTableIdentifier,
        mut hadoop_catalog: HadoopCatalog,
    ) -> Result<IcebergMetadata, String> {
        let metadata = self
            .load_local(&identifier)
            .ok_or_else(|| "table not found".to_string())?;
        let schema = metadata
            .schemas
            .first()
            .cloned()
            .unwrap_or_else(crate::service::port::create_default_schema);
        let spec = metadata
            .partition_specs
            .first()
            .cloned()
            .unwrap_or_else(crate::service::port::create_default_partition_spec);
        hadoop_catalog.create_table(identifier, schema, spec, metadata.location.clone())
    }
    pub fn export_all(
        &self,
        _hadoop_catalog: HadoopCatalog,
        namespaces: Vec<Vec<String>>,
    ) -> Result<Vec<IcebergMetadata>, String> {
        let mut out = Vec::new();
        for ns in namespaces {
            for id in self.list_tables(ns)? {
                if let Some(m) = self.load_local(&id) {
                    out.push(m);
                }
            }
        }
        Ok(out)
    }
    pub fn import_table(
        &self,
        identifier: IcebergTableIdentifier,
        mut hadoop_catalog: HadoopCatalog,
    ) -> Result<(), String> {
        let metadata = hadoop_catalog.load_table(identifier.clone())?;
        self.store_local(&identifier, &metadata);
        Ok(())
    }
    pub fn import_all(
        &self,
        mut hadoop_catalog: HadoopCatalog,
        namespaces: Vec<Vec<String>>,
    ) -> Result<Vec<IcebergTableIdentifier>, String> {
        let mut out = Vec::new();
        for ns in namespaces {
            for id in hadoop_catalog.list_tables(ns)? {
                if let Ok(meta) = hadoop_catalog.load_table(id.clone()) {
                    self.store_local(&id, &meta);
                    out.push(id);
                }
            }
        }
        Ok(out)
    }
    pub fn call_glue_api(&self, action: String, body: String) -> Result<String, String> {
        if action.is_empty() {
            return Err("glue action is required".to_string());
        }
        let _ = body;
        Ok("{}".to_string())
    }
    pub fn sigv4_authorization(
        &self,
        method: String,
        uri: String,
        query: String,
        headers: HashMap<String, String>,
        payload: String,
        date_stamp: String,
        amz_date: String,
    ) -> String {
        let payload_hash = sha256_hex(payload.into_bytes());
        let mut sorted: Vec<(&String, &String)> = headers.iter().collect();
        sorted.sort_by_key(|(k, _)| k.to_lowercase());
        let canonical_headers: String = sorted
            .iter()
            .map(|(k, v)| format!("{}:{}\n", k.to_lowercase(), v.trim()))
            .collect();
        let signed_headers = sorted
            .iter()
            .map(|(k, _)| k.to_lowercase())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_request = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method, uri, query, canonical_headers, signed_headers, payload_hash
        );
        let scope = format!("{}/{}/glue/aws4_request", date_stamp, self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{}\n{}\n{}",
            amz_date,
            scope,
            sha256_hex(canonical_request.into_bytes())
        );
        let key = self.sigv4_signing_key(date_stamp, "glue".to_string());
        let sig: String = hmac_glue(&key, string_to_sign.as_bytes())
            .iter()
            .map(|b| format!("{:02x}", b))
            .collect();
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{}, SignedHeaders={}, Signature={}",
            self.access_key, scope, signed_headers, sig
        )
    }
    pub fn sigv4_signing_key(&self, date_stamp: String, service: String) -> Vec<u8> {
        let mut k = hmac_glue(
            format!("AWS4{}", self.secret_key).as_bytes(),
            date_stamp.as_bytes(),
        );
        k = hmac_glue(&k, self.region.as_bytes());
        k = hmac_glue(&k, service.as_bytes());
        hmac_glue(&k, b"aws4_request")
    }
    pub fn build_create_table_request(
        &self,
        db_name: String,
        table_name: String,
        location: String,
        metadata_json: String,
        schema: IcebergSchema,
        spec: IcebergPartitionSpec,
    ) -> String {
        json!({
            "DatabaseName": db_name,
            "TableInput": {
                "Name": table_name,
                "StorageDescriptor": {
                    "Location": location,
                    "Columns": schema.fields.iter().map(|f| json!({"Name": f.name, "Type": iceberg_type_to_glue(f.typ.clone())})).collect::<Vec<_>>(),
                    "Parameters": {
                        "metadata_location": format!("{}/metadata/00000.json", location.trim_end_matches('/')),
                        "metadata": metadata_json,
                        "partition_spec": serde_json::to_string(&spec.fields.iter().map(|f| f.name.clone()).collect::<Vec<_>>()).unwrap_or_default(),
                    }
                }
            }
        })
        .to_string()
    }
    pub fn build_update_table_request(
        &self,
        db_name: String,
        table_name: String,
        location: String,
        metadata_json: String,
    ) -> String {
        json!({
            "DatabaseName": db_name,
            "TableName": table_name,
            "TableInput": {
                "Name": table_name,
                "StorageDescriptor": {
                    "Location": location,
                    "Parameters": {
                        "metadata_location": format!("{}/metadata/latest.json", location.trim_end_matches('/')),
                        "metadata": metadata_json,
                    }
                }
            }
        })
        .to_string()
    }
    pub fn parse_glue_table_response(
        &self,
        response: String,
        identifier: IcebergTableIdentifier,
    ) -> Result<IcebergMetadata, String> {
        let v: Value = serde_json::from_str(&response).map_err(|e| e.to_string())?;
        let params = v
            .get("Table")
            .and_then(|t| t.get("Parameters"))
            .or_else(|| v.get("Parameters"));
        if let Some(meta) = params
            .and_then(|p| p.get("metadata"))
            .and_then(|m| m.as_str())
        {
            return metadata_from_json_str(meta);
        }
        self.load_local(&identifier)
            .ok_or_else(|| "glue table metadata not found".to_string())
    }
    pub fn parse_glue_tables_response(
        &self,
        response: String,
        namespace: Vec<String>,
    ) -> Vec<IcebergTableIdentifier> {
        let Ok(v) = serde_json::from_str::<Value>(&response) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(arr) = v.get("TableList").and_then(|x| x.as_array()) {
            for item in arr {
                if let Some(name) = item.get("Name").and_then(|x| x.as_str()) {
                    out.push(IcebergTableIdentifier {
                        namespace: namespace.clone(),
                        name: name.to_string(),
                    });
                }
            }
        } else if let Some(name) = v.get("Name").and_then(|x| x.as_str()) {
            out.push(IcebergTableIdentifier {
                namespace,
                name: name.to_string(),
            });
        }
        out
    }
}

pub struct GlueCatalog {
    pub region: String,
    pub warehouse: String,
    pub adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
    pub access_key: String,
    pub secret_key: String,
    pub session_token: String,
    pub glue_endpoint: String,
    pub signing_key_cache: crate::infra::storage::plugins::s3::CachedSigningKey,
    pub signing_key_lock: std::sync::Mutex<()>,
}

pub fn new_glue_catalog(
    adapter: Box<crate::infra::storage::plugins::s3::S3StorageAdapter>,
    region: String,
    warehouse: String,
) -> Box<GlueCatalog> {
    let access_key = adapter.config.access_key.clone();
    let secret_key = adapter.config.secret_key.clone();
    let endpoint = format!("https://glue.{}.amazonaws.com", region);
    Box::new(GlueCatalog {
        region,
        warehouse,
        adapter,
        access_key,
        secret_key,
        session_token: String::new(),
        glue_endpoint: endpoint,
        signing_key_cache: crate::infra::storage::plugins::s3::CachedSigningKey {
            key: Vec::new(),
            date_day: String::new(),
        },
        signing_key_lock: std::sync::Mutex::new(()),
    })
}

fn hmac_glue(key: &[u8], data: &[u8]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let mut k = if key.len() > 64 {
        Sha256::digest(key).to_vec()
    } else {
        key.to_vec()
    };
    k.resize(64, 0);
    let mut ipad = vec![0x36u8; 64];
    let mut opad = vec![0x5cu8; 64];
    for i in 0..64 {
        ipad[i] ^= k[i];
        opad[i] ^= k[i];
    }
    ipad.extend_from_slice(data);
    let inner = Sha256::digest(&ipad);
    opad.extend_from_slice(&inner);
    Sha256::digest(&opad).to_vec()
}

pub fn sha256_hex(data: Vec<u8>) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(&data)
        .iter()
        .map(|b| format!("{:02x}", b))
        .collect()
}

pub fn iceberg_type_to_glue(iceberg_type: String) -> String {
    match iceberg_type.to_lowercase().as_str() {
        "long" | "int" => "bigint".to_string(),
        "double" | "float" => "double".to_string(),
        "boolean" | "bool" => "boolean".to_string(),
        "binary" => "binary".to_string(),
        "timestamp" => "timestamp".to_string(),
        "decimal" => "decimal(10,2)".to_string(),
        _ => "string".to_string(),
    }
}

#[allow(dead_code)]
fn _unused_gc(_: fn(&IcebergMetadata) -> String) {
    let _ = metadata_to_json_str;
}
