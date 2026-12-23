// DataCore Rust implementation.

pub trait IcebergCatalog {
    fn create_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        schema: IcebergSchema,
        spec: IcebergPartitionSpec,
        location: String,
    ) -> Result<IcebergMetadata, String>;
    fn load_table(&mut self, identifier: IcebergTableIdentifier)
        -> Result<IcebergMetadata, String>;
    fn load_metadata_at(&mut self, metadata_location: String) -> Result<IcebergMetadata, String>;
    fn update_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        metadata: IcebergMetadata,
    ) -> Result<(), String>;
    fn drop_table(&mut self, identifier: IcebergTableIdentifier) -> Result<(), String>;
    fn list_tables(
        &mut self,
        namespace: Vec<String>,
    ) -> Result<Vec<IcebergTableIdentifier>, String>;
    fn namespace_exists(&mut self, namespace: Vec<String>) -> bool;
    fn create_namespace(&mut self, namespace: Vec<String>) -> Result<(), String>;
}

#[derive(Clone, Debug)]
pub struct IcebergTableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Clone, Debug)]
pub struct IcebergSchema {
    pub schema_id: isize,
    pub fields: Vec<IcebergField>,
    pub identifier_field_ids: Vec<isize>,
}

#[derive(Clone, Debug)]
pub struct IcebergField {
    pub id: isize,
    pub name: String,
    pub typ: String,
    pub required: bool,
    pub default_value: String,
}

#[derive(Clone, Debug)]
pub struct IcebergPartitionSpec {
    pub spec_id: isize,
    pub fields: Vec<IcebergPartitionField>,
}

#[derive(Clone, Debug)]
pub struct IcebergPartitionField {
    pub source_id: isize,
    pub field_id: isize,
    pub name: String,
    pub transform: String,
    pub transform_args: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct IcebergSnapshot {
    pub snapshot_id: i64,
    pub timestamp_ms: i64,
    pub manifest_list: String,
    pub schema_id: isize,
    pub summary: std::collections::HashMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct IcebergMetadata {
    pub format_version: isize,
    pub table_uuid: String,
    pub location: String,
    pub last_updated_ms: i64,
    pub schemas: Vec<IcebergSchema>,
    pub current_schema_id: isize,
    pub partition_specs: Vec<IcebergPartitionSpec>,
    pub default_spec_id: isize,
    pub snapshots: Vec<IcebergSnapshot>,
    pub current_snapshot_id: i64,
    pub properties: std::collections::HashMap<String, String>,
}

pub fn generate_table_uuid(seed: String) -> String {
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for b in seed.bytes() {
        h1 ^= b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= (b as u64).rotate_left(3);
        h2 = h2.wrapping_mul(0x100000001b3);
    }
    let hex = format!("{:016x}{:016x}", h1, h2);
    format!(
        "{}-{}-4{}-8{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[13..16],
        &hex[17..20],
        &hex[20..32]
    )
}

pub fn create_default_schema() -> IcebergSchema {
    IcebergSchema {
        schema_id: 0,
        fields: Vec::new(),
        identifier_field_ids: Vec::new(),
    }
}

pub fn create_default_partition_spec() -> IcebergPartitionSpec {
    IcebergPartitionSpec {
        spec_id: 0,
        fields: Vec::new(),
    }
}
