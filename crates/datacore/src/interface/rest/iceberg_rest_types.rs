// Iceberg REST catalog request/response types and JSON conversions.

use crate::service::port::{
    IcebergField, IcebergMetadata, IcebergPartitionField, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot,
};
use serde_json::{json, Value};
use std::collections::HashMap;

fn field_to_json(f: &FieldRest) -> Value {
    json!({
        "id": f.id,
        "name": f.name,
        "required": f.required,
        "type": f.typ,
        "doc": f.doc,
        "initial-default": f.initial_default,
        "write-default": f.write_default,
    })
}

fn schema_to_json(s: &SchemaRest) -> Value {
    json!({
        "type": s.typ,
        "schema-id": s.schema_id,
        "identifier-field-ids": s.identifier_field_ids,
        "fields": s.fields.iter().map(field_to_json).collect::<Vec<_>>(),
    })
}

fn partition_field_to_json(f: &PartitionFieldRest) -> Value {
    json!({
        "field-id": f.field_id,
        "source-id": f.source_id,
        "name": f.name,
        "transform": f.transform,
        "transform-args": f.transform_args,
    })
}

fn spec_to_json(s: &PartitionSpecRest) -> Value {
    json!({
        "spec-id": s.spec_id,
        "fields": s.fields.iter().map(partition_field_to_json).collect::<Vec<_>>(),
    })
}

fn sort_field_to_json(f: &SortFieldRest) -> Value {
    json!({
        "transform": f.transform,
        "source-id": f.source_id,
        "direction": f.direction,
        "null-order": f.null_order,
    })
}

fn sort_order_to_json(s: &SortOrderRest) -> Value {
    json!({
        "order-id": s.order_id,
        "fields": s.fields.iter().map(sort_field_to_json).collect::<Vec<_>>(),
    })
}

fn snapshot_to_json(s: &SnapshotRest) -> Value {
    json!({
        "snapshot-id": s.snapshot_id,
        "parent-snapshot-id": if s.parent_id < 0 { Value::Null } else { json!(s.parent_id) },
        "sequence-number": s.sequence_number,
        "timestamp-ms": s.timestamp_ms,
        "manifest-list": s.manifest_list,
        "summary": s.summary,
        "schema-id": s.schema_id,
    })
}

fn snapshot_log_to_json(e: &SnapshotLogEntry) -> Value {
    json!({"timestamp-ms": e.timestamp_ms, "snapshot-id": e.snapshot_id})
}

fn metadata_to_json(m: &TableMetadataRest) -> Value {
    json!({
        "format-version": m.format_version,
        "table-uuid": m.table_uuid,
        "location": m.location,
        "last-sequence-number": m.last_sequence_number,
        "last-updated-ms": m.last_updated_ms,
        "last-column-id": m.last_column_id,
        "current-schema-id": m.current_schema_id,
        "schemas": m.schemas.iter().map(schema_to_json).collect::<Vec<_>>(),
        "default-spec-id": m.default_spec_id,
        "partition-specs": m.partition_specs.iter().map(spec_to_json).collect::<Vec<_>>(),
        "default-sort-order-id": m.default_sort_order_id,
        "sort-orders": m.sort_orders.iter().map(sort_order_to_json).collect::<Vec<_>>(),
        "current-snapshot-id": if m.current_snapshot_id < 0 { Value::Null } else { json!(m.current_snapshot_id) },
        "snapshots": m.snapshots.iter().map(snapshot_to_json).collect::<Vec<_>>(),
        "snapshot-log": m.snapshot_log.iter().map(snapshot_log_to_json).collect::<Vec<_>>(),
        "properties": m.properties,
    })
}

fn identifier_to_json(id: &TableIdentifierRest) -> Value {
    json!({"namespace": id.namespace, "name": id.name})
}

impl CatalogConfig {
    pub fn to_json(&self) -> String {
        json!({
            "defaults": self.defaults,
            "overrides": self.overrides,
            "endpoints": self.endpoints,
        })
        .to_string()
    }
}

impl ListNamespacesResponse {
    pub fn to_json(&self) -> String {
        json!({"namespaces": self.namespaces}).to_string()
    }
}

impl CreateNamespaceResponse {
    pub fn to_json(&self) -> String {
        json!({"namespace": self.namespace, "properties": self.properties}).to_string()
    }
}

impl GetNamespaceResponse {
    pub fn to_json(&self) -> String {
        json!({"namespace": self.namespace, "properties": self.properties}).to_string()
    }
}

impl ListTablesResponse {
    pub fn to_json(&self) -> String {
        json!({
            "identifiers": self.identifiers.iter().map(identifier_to_json).collect::<Vec<_>>(),
        })
        .to_string()
    }
}

impl LoadTableResponse {
    pub fn to_json(&self) -> String {
        json!({
            "metadata-location": self.metadata_location,
            "metadata": metadata_to_json(&self.metadata),
            "config": self.config,
        })
        .to_string()
    }
}

impl CommitTableResponse {
    pub fn to_json(&self) -> String {
        json!({
            "metadata-location": self.metadata_location,
            "metadata": metadata_to_json(&self.metadata),
        })
        .to_string()
    }
}

impl IcebergErrorResponse {
    pub fn to_json(&self) -> String {
        json!({
            "error": {
                "message": self.message,
                "type": self.error_type,
                "code": self.code,
                "stack": self.stack,
            }
        })
        .to_string()
    }
}

impl UpdateNamespacePropertiesResponse {
    pub fn to_json(&self) -> String {
        json!({
            "updated": self.updated,
            "removed": self.removed,
            "missing": self.missing,
        })
        .to_string()
    }
}

impl CommitTransactionResponse {
    pub fn to_json(&self) -> String {
        json!({
            "committed_changes": self
                .committed_changes
                .iter()
                .map(|c| json!({
                    "identifier": identifier_to_json(&c.identifier),
                    "metadata-location": c.metadata_location,
                }))
                .collect::<Vec<_>>(),
        })
        .to_string()
    }
}

pub struct CatalogConfig {
    pub defaults: HashMap<String, String>,
    pub overrides: HashMap<String, String>,
    pub endpoints: Vec<String>,
}

pub struct NamespaceIdentifier {
    pub namespace: Vec<String>,
}

pub struct CreateNamespaceRequest {
    pub namespace: Vec<String>,
    pub properties: HashMap<String, String>,
}

pub struct CreateNamespaceResponse {
    pub namespace: Vec<String>,
    pub properties: HashMap<String, String>,
}

pub struct ListNamespacesResponse {
    pub namespaces: Vec<Vec<String>>,
}

pub struct GetNamespaceResponse {
    pub namespace: Vec<String>,
    pub properties: HashMap<String, String>,
}

pub struct UpdateNamespacePropertiesRequest {
    pub removals: Vec<String>,
    pub updates: HashMap<String, String>,
}

pub struct UpdateNamespacePropertiesResponse {
    pub updated: Vec<String>,
    pub removed: Vec<String>,
    pub missing: Vec<String>,
}

pub struct TableIdentifierRest {
    pub namespace: Vec<String>,
    pub name: String,
}

pub struct ListTablesResponse {
    pub identifiers: Vec<TableIdentifierRest>,
}

pub struct CreateTableRequest {
    pub name: String,
    pub location: String,
    pub schema: SchemaRest,
    pub partition_spec: PartitionSpecRest,
    pub write_order: SortOrderRest,
    pub stage_create: bool,
    pub properties: HashMap<String, String>,
}

pub struct SchemaRest {
    pub typ: String,
    pub schema_id: isize,
    pub identifier_field_ids: Vec<isize>,
    pub fields: Vec<FieldRest>,
}

pub struct FieldRest {
    pub id: isize,
    pub name: String,
    pub required: bool,
    pub typ: String,
    pub doc: String,
    pub initial_default: String,
    pub write_default: String,
}

pub struct PartitionSpecRest {
    pub spec_id: isize,
    pub fields: Vec<PartitionFieldRest>,
}

pub struct PartitionFieldRest {
    pub field_id: isize,
    pub source_id: isize,
    pub name: String,
    pub transform: String,
    pub transform_args: Vec<String>,
}

pub struct SortOrderRest {
    pub order_id: isize,
    pub fields: Vec<SortFieldRest>,
}

pub struct SortFieldRest {
    pub transform: String,
    pub source_id: isize,
    pub direction: String,
    pub null_order: String,
}

pub struct LoadTableResponse {
    pub metadata_location: String,
    pub metadata: TableMetadataRest,
    pub config: HashMap<String, String>,
}

pub struct TableMetadataRest {
    pub format_version: isize,
    pub table_uuid: String,
    pub location: String,
    pub last_sequence_number: i64,
    pub last_updated_ms: i64,
    pub last_column_id: isize,
    pub current_schema_id: isize,
    pub schemas: Vec<SchemaRest>,
    pub default_spec_id: isize,
    pub partition_specs: Vec<PartitionSpecRest>,
    pub default_sort_order_id: isize,
    pub sort_orders: Vec<SortOrderRest>,
    pub current_snapshot_id: i64,
    pub snapshots: Vec<SnapshotRest>,
    pub snapshot_log: Vec<SnapshotLogEntry>,
    pub properties: HashMap<String, String>,
}

pub struct SnapshotRest {
    pub snapshot_id: i64,
    pub parent_id: i64,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: HashMap<String, String>,
    pub schema_id: isize,
}

pub struct SnapshotLogEntry {
    pub timestamp_ms: i64,
    pub snapshot_id: i64,
}

pub struct CommitTableRequest {
    pub identifier: TableIdentifierRest,
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
}

pub struct TableRequirement {
    pub typ: String,
    pub ref_: String,
    pub uuid: String,
    pub snapshot_id: i64,
    pub schema_id: isize,
}

pub struct TableUpdate {
    pub action: String,
    pub schema: SchemaRest,
    pub spec: PartitionSpecRest,
    pub sort_order: SortOrderRest,
    pub snapshot: SnapshotRest,
    pub location: String,
    pub properties: HashMap<String, String>,
    pub removals: Vec<String>,
}

pub struct CommitTableResponse {
    pub metadata_location: String,
    pub metadata: TableMetadataRest,
}

pub struct CommitTransactionRequest {
    pub table_changes: Vec<TableChange>,
}

pub struct TableChange {
    pub identifier: TableIdentifierRest,
    pub requirements: Vec<TableRequirement>,
    pub updates: Vec<TableUpdate>,
}

pub struct CommitTransactionResponse {
    pub committed_changes: Vec<CommittedTableChange>,
}

pub struct CommittedTableChange {
    pub identifier: TableIdentifierRest,
    pub metadata_location: String,
}

pub struct RegisterTableRequest {
    pub name: String,
    pub metadata_location: String,
}

pub struct RenameTableRequest {
    pub source: TableIdentifierRest,
    pub destination: TableIdentifierRest,
}

pub struct ReportMetricsRequest {
    pub report_type: String,
    pub table_name: String,
    pub snapshot_id: i64,
    pub filter: String,
    pub schema_id: isize,
    pub projected_field_ids: Vec<isize>,
    pub projected_field_names: Vec<String>,
    pub metrics: HashMap<String, String>,
}

pub struct IcebergErrorResponse {
    pub error_type: String,
    pub code: isize,
    pub message: String,
    pub stack: Vec<String>,
}

pub fn new_catalog_config(warehouse: String, format_version: isize) -> CatalogConfig {
    let mut defaults = HashMap::new();
    defaults.insert("warehouse".to_string(), warehouse);
    defaults.insert("format-version".to_string(), format_version.to_string());
    CatalogConfig {
        defaults,
        overrides: HashMap::new(),
        endpoints: vec![
            "GET /v1/config".to_string(),
            "GET /v1/namespaces".to_string(),
            "POST /v1/namespaces".to_string(),
            "GET /v1/namespaces/{namespace}".to_string(),
            "DELETE /v1/namespaces/{namespace}".to_string(),
            "GET /v1/namespaces/{namespace}/tables".to_string(),
            "POST /v1/namespaces/{namespace}/tables".to_string(),
            "GET /v1/namespaces/{namespace}/tables/{table}".to_string(),
            "POST /v1/namespaces/{namespace}/tables/{table}".to_string(),
            "DELETE /v1/namespaces/{namespace}/tables/{table}".to_string(),
            "POST /v1/transactions/commit".to_string(),
        ],
    }
}

pub fn iceberg_error(code: isize, message: String) -> IcebergErrorResponse {
    let error_type = match code {
        400 => "BadRequestException",
        401 => "NotAuthorizedException",
        403 => "ForbiddenException",
        404 => "NoSuchTableException",
        409 => "AlreadyExistsException",
        422 => "UnprocessableEntityException",
        _ => "InternalServerError",
    }
    .to_string();
    IcebergErrorResponse {
        error_type,
        code,
        message,
        stack: Vec::new(),
    }
}

pub fn schema_to_rest(schema: IcebergSchema) -> SchemaRest {
    SchemaRest {
        typ: "struct".to_string(),
        schema_id: schema.schema_id,
        identifier_field_ids: schema.identifier_field_ids,
        fields: schema
            .fields
            .into_iter()
            .map(|f| FieldRest {
                id: f.id,
                name: f.name,
                required: f.required,
                typ: f.typ,
                doc: String::new(),
                initial_default: f.default_value.clone(),
                write_default: f.default_value,
            })
            .collect(),
    }
}

pub fn partition_spec_to_rest(spec: IcebergPartitionSpec) -> PartitionSpecRest {
    PartitionSpecRest {
        spec_id: spec.spec_id,
        fields: spec
            .fields
            .into_iter()
            .map(|f| PartitionFieldRest {
                field_id: f.field_id,
                source_id: f.source_id,
                name: f.name,
                transform: f.transform,
                transform_args: f.transform_args,
            })
            .collect(),
    }
}

pub fn snapshot_to_rest(snapshot: IcebergSnapshot) -> SnapshotRest {
    SnapshotRest {
        snapshot_id: snapshot.snapshot_id,
        parent_id: -1,
        sequence_number: 0,
        timestamp_ms: snapshot.timestamp_ms,
        manifest_list: snapshot.manifest_list,
        summary: snapshot.summary,
        schema_id: snapshot.schema_id,
    }
}

pub fn metadata_to_rest(metadata: IcebergMetadata, location: String) -> TableMetadataRest {
    let last_column_id = metadata
        .schemas
        .iter()
        .flat_map(|s| s.fields.iter().map(|f| f.id))
        .max()
        .unwrap_or(0);
    TableMetadataRest {
        format_version: metadata.format_version,
        table_uuid: metadata.table_uuid,
        location: location.clone(),
        last_sequence_number: 0,
        last_updated_ms: metadata.last_updated_ms,
        last_column_id,
        current_schema_id: metadata.current_schema_id,
        schemas: metadata.schemas.into_iter().map(schema_to_rest).collect(),
        default_spec_id: metadata.default_spec_id,
        partition_specs: metadata
            .partition_specs
            .into_iter()
            .map(partition_spec_to_rest)
            .collect(),
        default_sort_order_id: 0,
        sort_orders: Vec::new(),
        current_snapshot_id: metadata.current_snapshot_id,
        snapshots: metadata
            .snapshots
            .into_iter()
            .map(snapshot_to_rest)
            .collect(),
        snapshot_log: Vec::new(),
        properties: metadata.properties,
    }
}

// Helpers for parsing REST request bodies used by the catalog API.
pub(crate) fn parse_field_rest(v: &Value) -> FieldRest {
    FieldRest {
        id: v.get("id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
        name: v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        required: v.get("required").and_then(|x| x.as_bool()).unwrap_or(false),
        typ: v
            .get("type")
            .map(|x| {
                x.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| x.to_string())
            })
            .unwrap_or_else(|| "string".to_string()),
        doc: v
            .get("doc")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        initial_default: v
            .get("initial-default")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        write_default: v
            .get("write-default")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
    }
}

pub(crate) fn parse_schema_rest(v: &Value) -> SchemaRest {
    SchemaRest {
        typ: v
            .get("type")
            .and_then(|x| x.as_str())
            .unwrap_or("struct")
            .to_string(),
        schema_id: v.get("schema-id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
        identifier_field_ids: v
            .get("identifier-field-ids")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_i64().map(|n| n as isize))
                    .collect()
            })
            .unwrap_or_default(),
        fields: v
            .get("fields")
            .and_then(|x| x.as_array())
            .map(|a| a.iter().map(parse_field_rest).collect())
            .unwrap_or_default(),
    }
}

pub(crate) fn parse_partition_spec_rest(v: &Value) -> PartitionSpecRest {
    PartitionSpecRest {
        spec_id: v.get("spec-id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
        fields: v
            .get("fields")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .map(|f| PartitionFieldRest {
                        field_id: f.get("field-id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                        source_id: f.get("source-id").and_then(|x| x.as_i64()).unwrap_or(0)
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
                            .get("transform-args")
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
    }
}

pub(crate) fn parse_snapshot_rest(v: &Value) -> SnapshotRest {
    SnapshotRest {
        snapshot_id: v.get("snapshot-id").and_then(|x| x.as_i64()).unwrap_or(0),
        parent_id: v
            .get("parent-snapshot-id")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1),
        sequence_number: v
            .get("sequence-number")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        timestamp_ms: v.get("timestamp-ms").and_then(|x| x.as_i64()).unwrap_or(0),
        manifest_list: v
            .get("manifest-list")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        summary: v
            .get("summary")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.iter()
                    .map(|(k, v)| (k.clone(), v.as_str().unwrap_or("").to_string()))
                    .collect()
            })
            .unwrap_or_default(),
        schema_id: v.get("schema-id").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
    }
}

pub(crate) fn parse_identifier_rest(v: &Value) -> TableIdentifierRest {
    TableIdentifierRest {
        namespace: v
            .get("namespace")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .filter_map(|x| x.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default(),
        name: v
            .get("name")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
    }
}
