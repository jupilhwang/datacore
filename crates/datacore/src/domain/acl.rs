// @generated from src/domain/acl.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ResourceType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl PatternType {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl AclOperation {
    pub fn str(&self) -> String {
        todo!()
    }
}

impl PermissionType {
    pub fn str(&self) -> String {
        todo!()
    }
}

pub enum ResourceType {
    unknown = 0,
    any = 1,
    topic = 2,
    group = 3,
    cluster = 4,
    transactional_id = 5,
    delegation_token = 6,
    user = 7,
}

pub enum PatternType {
    unknown = 0,
    any = 1,
    r#match = 2,
    literal = 3,
    prefixed = 4,
}

pub enum AclOperation {
    unknown = 0,
    any = 1,
    all = 2,
    read = 3,
    write = 4,
    create = 5,
    delete = 6,
    alter = 7,
    describe = 8,
    cluster_action = 9,
    describe_configs = 10,
    alter_configs = 11,
    idempotent_write = 12,
}

pub enum PermissionType {
    unknown = 0,
    any = 1,
    allow = 2,
    deny = 3,
}

pub struct AccessControlEntry {
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: PermissionType,
}

pub struct ResourcePattern {
    pub resource_type: ResourceType,
    pub name: String,
    pub pattern_type: PatternType,
}

pub struct AclBinding {
    pub pattern: ResourcePattern,
    pub entry: AccessControlEntry,
}

pub struct AclBindingFilter {
    pub pattern_filter: ResourcePatternFilter,
    pub entry_filter: AccessControlEntryFilter,
}

pub struct ResourcePatternFilter {
    pub resource_type: ResourceType,
    pub name: Option<String>,
    pub pattern_type: PatternType,
}

pub struct AccessControlEntryFilter {
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission_type: PermissionType,
}

pub struct AclCreateResult {
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub struct AclDeleteResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub deleted_acls: Vec<AclBinding>,
}

pub fn resource_type_from_i8(val: i8) -> ResourceType {
    todo!()
}

pub fn pattern_type_from_i8(val: i8) -> PatternType {
    todo!()
}

pub fn acl_operation_from_i8(val: i8) -> AclOperation {
    todo!()
}

pub fn permission_type_from_i8(val: i8) -> PermissionType {
    todo!()
}
