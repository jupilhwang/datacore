// Iceberg REST catalog API implementation.

use crate::interface::rest::{
    parse_field_rest, parse_identifier_rest, parse_partition_spec_rest, parse_schema_rest,
    parse_snapshot_rest, CommitTableResponse, CommitTransactionResponse, CommittedTableChange,
    CreateNamespaceResponse, GetNamespaceResponse, ListNamespacesResponse, ListTablesResponse,
    LoadTableResponse, TableIdentifierRest, TableMetadataRest, UpdateNamespacePropertiesResponse,
};
use crate::service::port::{
    IcebergField, IcebergMetadata, IcebergPartitionField, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot, IcebergTableIdentifier,
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn parse_json(body: &str) -> Result<Value, String> {
    serde_json::from_str(body).map_err(|e| format!("invalid JSON: {}", e))
}

fn namespace_from_parts(parts: &[String]) -> Vec<String> {
    if parts.len() == 1 && parts[0].contains('.') {
        parts[0].split('.').map(str::to_string).collect()
    } else {
        parts.to_vec()
    }
}

fn parse_properties(v: Option<&Value>) -> HashMap<String, String> {
    v.and_then(|x| x.as_object())
        .map(|o| {
            o.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_str()
                            .map(str::to_string)
                            .unwrap_or_else(|| v.to_string()),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

impl IcebergCatalogAPI {
    pub fn handle_request(
        &mut self,
        method: String,
        path: String,
        body: String,
    ) -> (isize, String) {
        let mut parts: Vec<String> = path
            .split('?')
            .next()
            .unwrap_or("")
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect();
        if parts.first().map(|s| s.as_str()) == Some("v1") {
            parts.remove(0);
        }
        if !self.prefix.is_empty() && parts.first() == Some(&self.prefix) {
            parts.remove(0);
        }
        if parts.is_empty() {
            return self.error_response(404, "not found".to_string());
        }
        match parts[0].as_str() {
            "config" => self.handle_config(method),
            "namespaces" => {
                if parts.len() >= 3 && parts[2] == "tables" {
                    let mut tparts = vec![parts[1].clone(), "tables".to_string()];
                    tparts.extend_from_slice(&parts[3..]);
                    self.handle_tables_root(method, tparts, body)
                } else if parts.len() >= 3 && parts[2] == "register" {
                    self.register_table(parts[1].clone(), body)
                } else {
                    self.handle_namespaces(method, parts[1..].to_vec(), body)
                }
            }
            "tables" => self.handle_tables_root(method, parts, body),
            "transactions" => self.handle_transactions(method, parts, body),
            _ => self.error_response(404, format!("unknown path: {}", path)),
        }
    }

    pub fn handle_config(&mut self, method: String) -> (isize, String) {
        if method != "GET" {
            return self.error_response(405, "method not allowed".to_string());
        }
        let cfg =
            crate::interface::rest::new_catalog_config(self.warehouse.clone(), self.format_version);
        (200, cfg.to_json())
    }

    pub fn handle_namespaces(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        if parts.is_empty() {
            return match method.as_str() {
                "GET" => self.list_namespaces(),
                "POST" => self.create_namespace(body),
                _ => self.error_response(405, "method not allowed".to_string()),
            };
        }
        if parts.len() >= 2 && parts[1] == "properties" {
            if method == "POST" {
                return self.update_namespace_properties(parts[0].clone(), body);
            }
            return self.error_response(405, "method not allowed".to_string());
        }
        let namespace = parts[0].clone();
        match method.as_str() {
            "GET" => self.get_namespace(namespace),
            "DELETE" => self.delete_namespace(namespace),
            _ => self.error_response(405, "method not allowed".to_string()),
        }
    }

    pub fn handle_tables_root(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        let (namespace, rest): (String, Vec<String>) =
            if parts.first().map(|s| s.as_str()) == Some("tables") {
                (String::new(), parts[1..].to_vec())
            } else if parts.len() >= 2 && parts[1] == "tables" {
                (parts[0].clone(), parts[2..].to_vec())
            } else {
                (
                    parts.first().cloned().unwrap_or_default(),
                    parts.get(1..).unwrap_or(&[]).to_vec(),
                )
            };
        if rest.is_empty() {
            return match method.as_str() {
                "GET" => self.list_tables(namespace),
                "POST" => self.create_table(namespace, body),
                _ => self.error_response(405, "method not allowed".to_string()),
            };
        }
        if rest[0] == "rename" {
            return self.rename_table(body);
        }
        if rest[0] == "register" {
            return self.register_table(namespace, body);
        }
        let table = rest[0].clone();
        if rest.len() >= 2 && rest[1] == "metrics" {
            return self.report_metrics(namespace, table, body);
        }
        match method.as_str() {
            "GET" => self.load_table(namespace, table),
            "POST" => self.commit_table(namespace, table, body),
            "DELETE" => self.drop_table(namespace, table),
            _ => self.error_response(405, "method not allowed".to_string()),
        }
    }

    pub fn handle_transactions(
        &mut self,
        method: String,
        parts: Vec<String>,
        body: String,
    ) -> (isize, String) {
        if parts.len() >= 2 && parts[1] == "commit" && method == "POST" {
            return self.commit_transaction(body);
        }
        self.error_response(404, "not found".to_string())
    }

    pub fn list_namespaces(&mut self) -> (isize, String) {
        let response = ListNamespacesResponse {
            namespaces: Vec::new(),
        };
        (200, response.to_json())
    }

    pub fn create_namespace(&mut self, body: String) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let namespace: Vec<String> = v
            .get("namespace")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        if namespace.is_empty() {
            return self.error_response(400, "namespace is required".to_string());
        }
        if let Err(e) = self.catalog.create_namespace(namespace.clone()) {
            return self.error_response(409, e);
        }
        let response = CreateNamespaceResponse {
            namespace,
            properties: parse_properties(v.get("properties")),
        };
        (200, response.to_json())
    }

    pub fn get_namespace(&mut self, namespace: String) -> (isize, String) {
        let ns = namespace_from_parts(&[namespace]);
        if !self.catalog.namespace_exists(ns.clone()) {
            return self.error_response(404, format!("namespace not found: {}", ns.join(".")));
        }
        let response = GetNamespaceResponse {
            namespace: ns,
            properties: HashMap::new(),
        };
        (200, response.to_json())
    }

    pub fn delete_namespace(&mut self, namespace: String) -> (isize, String) {
        let ns = namespace_from_parts(&[namespace]);
        if !self.catalog.namespace_exists(ns.clone()) {
            return self.error_response(404, format!("namespace not found: {}", ns.join(".")));
        }
        (200, "{}".to_string())
    }

    pub fn update_namespace_properties(
        &mut self,
        namespace: String,
        body: String,
    ) -> (isize, String) {
        let ns = namespace_from_parts(&[namespace]);
        if !self.catalog.namespace_exists(ns) {
            return self.error_response(404, "namespace not found".to_string());
        }
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let removals: Vec<String> = v
            .get("removals")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let updates = parse_properties(v.get("updates"));
        let response = UpdateNamespacePropertiesResponse {
            updated: updates.keys().cloned().collect(),
            removed: removals,
            missing: Vec::new(),
        };
        (200, response.to_json())
    }

    pub fn list_tables(&mut self, namespace: String) -> (isize, String) {
        let ns = namespace_from_parts(&[namespace]);
        match self.catalog.list_tables(ns) {
            Ok(ids) => {
                let response = ListTablesResponse {
                    identifiers: ids
                        .into_iter()
                        .map(|i| TableIdentifierRest {
                            namespace: i.namespace,
                            name: i.name,
                        })
                        .collect(),
                };
                (200, response.to_json())
            }
            Err(e) => self.error_response(404, e),
        }
    }

    pub fn create_table(&mut self, namespace: String, body: String) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let name = v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        if name.is_empty() {
            return self.error_response(400, "table name is required".to_string());
        }
        let location = v
            .get("location")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let schema_rest = v.get("schema").map(parse_schema_rest).unwrap_or_else(|| {
            parse_schema_rest(&json!({"type":"struct","schema-id":0,"fields":[]}))
        });
        let spec_rest = v
            .get("partition-spec")
            .map(parse_partition_spec_rest)
            .unwrap_or_else(|| parse_partition_spec_rest(&json!({"spec-id":0,"fields":[]})));
        let schema = self.rest_schema_to_internal(schema_rest);
        let spec = self.rest_partition_spec_to_internal(spec_rest);
        let identifier = IcebergTableIdentifier {
            namespace: namespace_from_parts(&[namespace]),
            name,
        };
        match self
            .catalog
            .create_table(identifier, schema, spec, location)
        {
            Ok(metadata) => {
                let response = LoadTableResponse {
                    metadata_location: metadata.location.clone(),
                    metadata: crate::interface::rest::metadata_to_rest(
                        metadata.clone(),
                        metadata.location.clone(),
                    ),
                    config: parse_properties(v.get("properties")),
                };
                (200, response.to_json())
            }
            Err(e) => self.error_response(409, e),
        }
    }

    pub fn load_table(&mut self, namespace: String, table: String) -> (isize, String) {
        let identifier = IcebergTableIdentifier {
            namespace: namespace_from_parts(&[namespace]),
            name: table,
        };
        match self.catalog.load_table(identifier) {
            Ok(metadata) => {
                let response = LoadTableResponse {
                    metadata_location: metadata.location.clone(),
                    metadata: crate::interface::rest::metadata_to_rest(
                        metadata.clone(),
                        metadata.location.clone(),
                    ),
                    config: HashMap::new(),
                };
                (200, response.to_json())
            }
            Err(e) => self.error_response(404, e),
        }
    }

    pub fn commit_table(
        &mut self,
        namespace: String,
        table: String,
        body: String,
    ) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let identifier = IcebergTableIdentifier {
            namespace: namespace_from_parts(&[namespace]),
            name: table,
        };
        let mut metadata = match self.catalog.load_table(identifier.clone()) {
            Ok(m) => m,
            Err(e) => return self.error_response(404, e),
        };
        if let Some(updates) = v.get("updates").and_then(|u| u.as_array()) {
            for update in updates {
                if let Err(e) = self.apply_update(&mut metadata, update) {
                    return self.error_response(400, e);
                }
            }
        }
        metadata.last_updated_ms = now_ms();
        if let Err(e) = self.catalog.update_table(identifier, metadata.clone()) {
            return self.error_response(500, e);
        }
        let response = CommitTableResponse {
            metadata_location: metadata.location.clone(),
            metadata: crate::interface::rest::metadata_to_rest(
                metadata.clone(),
                metadata.location.clone(),
            ),
        };
        (200, response.to_json())
    }

    fn apply_update(
        &mut self,
        metadata: &mut IcebergMetadata,
        update: &Value,
    ) -> Result<(), String> {
        let action = update.get("action").and_then(|x| x.as_str()).unwrap_or("");
        match action {
            "add-schema" => {
                if let Some(s) = update.get("schema") {
                    let rest = parse_schema_rest(s);
                    let internal = self.rest_schema_to_internal(rest);
                    metadata.current_schema_id = internal.schema_id;
                    metadata.schemas.push(internal);
                }
            }
            "set-current-schema" => {
                if let Some(id) = update.get("schema-id").and_then(|x| x.as_i64()) {
                    metadata.current_schema_id = id as isize;
                }
            }
            "add-spec" => {
                if let Some(s) = update.get("spec") {
                    let rest = parse_partition_spec_rest(s);
                    let internal = self.rest_partition_spec_to_internal(rest);
                    metadata.default_spec_id = internal.spec_id;
                    metadata.partition_specs.push(internal);
                }
            }
            "set-default-spec" => {
                if let Some(id) = update.get("spec-id").and_then(|x| x.as_i64()) {
                    metadata.default_spec_id = id as isize;
                }
            }
            "add-snapshot" => {
                if let Some(s) = update.get("snapshot") {
                    let snap = parse_snapshot_rest(s);
                    metadata.current_snapshot_id = snap.snapshot_id;
                    metadata.snapshots.push(IcebergSnapshot {
                        snapshot_id: snap.snapshot_id,
                        timestamp_ms: snap.timestamp_ms,
                        manifest_list: snap.manifest_list,
                        schema_id: snap.schema_id,
                        summary: snap.summary,
                    });
                }
            }
            "set-current-snapshot" => {
                if let Some(id) = update.get("snapshot-id").and_then(|x| x.as_i64()) {
                    metadata.current_snapshot_id = id;
                }
            }
            "set-location" => {
                if let Some(loc) = update.get("location").and_then(|x| x.as_str()) {
                    metadata.location = loc.to_string();
                }
            }
            "set-properties" => {
                if let Some(props) = update.get("updates").and_then(|x| x.as_object()) {
                    for (k, val) in props {
                        metadata.properties.insert(
                            k.clone(),
                            val.as_str()
                                .map(str::to_string)
                                .unwrap_or_else(|| val.to_string()),
                        );
                    }
                }
            }
            "remove-properties" => {
                if let Some(removals) = update.get("removals").and_then(|x| x.as_array()) {
                    for r in removals {
                        if let Some(k) = r.as_str() {
                            metadata.properties.remove(k);
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub fn drop_table(&mut self, namespace: String, table: String) -> (isize, String) {
        let identifier = IcebergTableIdentifier {
            namespace: namespace_from_parts(&[namespace]),
            name: table,
        };
        match self.catalog.drop_table(identifier) {
            Ok(()) => (200, "{}".to_string()),
            Err(e) => self.error_response(404, e),
        }
    }

    pub fn register_table(&mut self, namespace: String, body: String) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let name = v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let location = v
            .get("metadata-location")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string();
        let metadata = match self.catalog.load_metadata_at(location.clone()) {
            Ok(m) => m,
            Err(e) => return self.error_response(404, e),
        };
        let identifier = IcebergTableIdentifier {
            namespace: namespace_from_parts(&[namespace]),
            name,
        };
        if let Err(e) = self.catalog.update_table(identifier, metadata.clone()) {
            return self.error_response(500, e);
        }
        let response = LoadTableResponse {
            metadata_location: location,
            metadata: crate::interface::rest::metadata_to_rest(
                metadata.clone(),
                metadata.location.clone(),
            ),
            config: HashMap::new(),
        };
        (200, response.to_json())
    }

    pub fn rename_table(&mut self, body: String) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let source = parse_identifier_rest(v.get("source").unwrap_or(&Value::Null));
        let dest = parse_identifier_rest(v.get("destination").unwrap_or(&Value::Null));
        let source_id = IcebergTableIdentifier {
            namespace: source.namespace.clone(),
            name: source.name.clone(),
        };
        let dest_id = IcebergTableIdentifier {
            namespace: dest.namespace.clone(),
            name: dest.name.clone(),
        };
        let metadata = match self.catalog.load_table(source_id.clone()) {
            Ok(m) => m,
            Err(e) => return self.error_response(404, e),
        };
        if let Err(e) = self.catalog.drop_table(source_id) {
            return self.error_response(500, e);
        }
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
        if let Err(e) = self
            .catalog
            .create_table(dest_id, schema, spec, metadata.location.clone())
        {
            return self.error_response(500, e);
        }
        (200, "{}".to_string())
    }

    pub fn report_metrics(
        &mut self,
        _namespace: String,
        _table: String,
        _body: String,
    ) -> (isize, String) {
        (200, "{}".to_string())
    }

    pub fn commit_transaction(&mut self, body: String) -> (isize, String) {
        let v = match parse_json(&body) {
            Ok(v) => v,
            Err(e) => return self.error_response(400, e),
        };
        let changes = v
            .get("table-changes")
            .or_else(|| v.get("table_changes"))
            .and_then(|x| x.as_array())
            .cloned()
            .unwrap_or_default();
        let mut committed = Vec::new();
        for change in changes {
            let identifier =
                parse_identifier_rest(change.get("identifier").unwrap_or(&Value::Null));
            let id = IcebergTableIdentifier {
                namespace: identifier.namespace.clone(),
                name: identifier.name.clone(),
            };
            let mut metadata = match self.catalog.load_table(id.clone()) {
                Ok(m) => m,
                Err(e) => return self.error_response(404, e),
            };
            if let Some(updates) = change.get("updates").and_then(|x| x.as_array()) {
                for update in updates {
                    if let Err(e) = self.apply_update(&mut metadata, update) {
                        return self.error_response(400, e);
                    }
                }
            }
            metadata.last_updated_ms = now_ms();
            if let Err(e) = self.catalog.update_table(id, metadata.clone()) {
                return self.error_response(500, e);
            }
            committed.push(CommittedTableChange {
                identifier: TableIdentifierRest {
                    namespace: identifier.namespace,
                    name: identifier.name,
                },
                metadata_location: metadata.location.clone(),
            });
        }
        let response = CommitTransactionResponse {
            committed_changes: committed,
        };
        (200, response.to_json())
    }

    pub fn rest_schema_to_internal(
        &self,
        schema: crate::interface::rest::SchemaRest,
    ) -> IcebergSchema {
        IcebergSchema {
            schema_id: schema.schema_id,
            fields: schema
                .fields
                .into_iter()
                .map(|f| IcebergField {
                    id: f.id,
                    name: f.name,
                    typ: f.typ,
                    required: f.required,
                    default_value: if f.initial_default.is_empty() {
                        f.write_default
                    } else {
                        f.initial_default
                    },
                })
                .collect(),
            identifier_field_ids: schema.identifier_field_ids,
        }
    }

    pub fn rest_partition_spec_to_internal(
        &self,
        spec: crate::interface::rest::PartitionSpecRest,
    ) -> IcebergPartitionSpec {
        IcebergPartitionSpec {
            spec_id: spec.spec_id,
            fields: spec
                .fields
                .into_iter()
                .map(|f| IcebergPartitionField {
                    source_id: f.source_id,
                    field_id: f.field_id,
                    name: f.name,
                    transform: f.transform,
                    transform_args: f.transform_args,
                })
                .collect(),
        }
    }

    pub fn error_response(&self, code: isize, message: String) -> (isize, String) {
        (
            code,
            crate::interface::rest::iceberg_error(code, message).to_json(),
        )
    }
}

pub struct IcebergCatalogAPI {
    pub catalog: Box<dyn crate::service::port::IcebergCatalog>,
    pub warehouse: String,
    pub prefix: String,
    pub format_version: isize,
}

pub fn new_iceberg_catalog_api(
    catalog: Box<dyn crate::service::port::IcebergCatalog>,
    warehouse: String,
    format_version: isize,
) -> Box<IcebergCatalogAPI> {
    Box::new(IcebergCatalogAPI {
        catalog,
        warehouse,
        prefix: String::new(),
        format_version,
    })
}

#[allow(dead_code)]
fn _use_types(_: TableMetadataRest, _: LoadTableResponse, _: CommitTableResponse) {
    let _ = parse_field_rest;
}
