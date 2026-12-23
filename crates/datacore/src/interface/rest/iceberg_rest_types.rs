// @generated from src/interface/rest/iceberg_rest_types.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl CatalogConfig {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl ListNamespacesResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl CreateNamespaceResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl GetNamespaceResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl ListTablesResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl LoadTableResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl CommitTableResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl IcebergErrorResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl UpdateNamespacePropertiesResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

impl CommitTransactionResponse {
    pub fn to_json(&self) -> String {
        todo!()
    }
}

pub struct CatalogConfig {
    pub defaults: std::collections::HashMap<String, String>,
    pub overrides: std::collections::HashMap<String, String>,
    pub endpoints: Vec<String>,
}

pub struct NamespaceIdentifier {
    pub namespace: Vec<String>,
}

pub struct CreateNamespaceRequest {
    pub namespace: Vec<String>,
    pub properties: std::collections::HashMap<String, String>,
}

pub struct CreateNamespaceResponse {
    pub namespace: Vec<String>,
    pub properties: std::collections::HashMap<String, String>,
}

pub struct ListNamespacesResponse {
    pub namespaces: Vec<Vec<String>>,
}

pub struct GetNamespaceResponse {
    pub namespace: Vec<String>,
    pub properties: std::collections::HashMap<String, String>,
}

pub struct UpdateNamespacePropertiesRequest {
    pub removals: Vec<String>,
    pub updates: std::collections::HashMap<String, String>,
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
    pub properties: std::collections::HashMap<String, String>,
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
    pub config: std::collections::HashMap<String, String>,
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
    pub properties: std::collections::HashMap<String, String>,
}

pub struct SnapshotRest {
    pub snapshot_id: i64,
    pub parent_id: i64,
    pub sequence_number: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub summary: std::collections::HashMap<String, String>,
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
    pub properties: std::collections::HashMap<String, String>,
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
    pub metrics: std::collections::HashMap<String, String>,
}

pub struct IcebergErrorResponse {
    pub error_type: String,
    pub code: isize,
    pub message: String,
    pub stack: Vec<String>,
}

pub fn new_catalog_config(warehouse: String, format_version: isize) -> CatalogConfig {
    todo!()
}

pub fn iceberg_error(code: isize, message: String) -> IcebergErrorResponse {
    todo!()
}

pub fn schema_to_rest(schema: crate::service::port::IcebergSchema) -> SchemaRest {
    todo!()
}

pub fn partition_spec_to_rest(
    spec: crate::service::port::IcebergPartitionSpec,
) -> PartitionSpecRest {
    todo!()
}

pub fn snapshot_to_rest(snapshot: crate::service::port::IcebergSnapshot) -> SnapshotRest {
    todo!()
}

pub fn metadata_to_rest(
    metadata: crate::service::port::IcebergMetadata,
    location: String,
) -> TableMetadataRest {
    todo!()
}
