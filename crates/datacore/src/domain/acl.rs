// ACL domain models.

impl ResourceType {
    pub fn str(&self) -> String {
        match self {
            ResourceType::unknown => "Unknown",
            ResourceType::any => "Any",
            ResourceType::topic => "Topic",
            ResourceType::group => "Group",
            ResourceType::cluster => "Cluster",
            ResourceType::transactional_id => "TransactionalId",
            ResourceType::delegation_token => "DelegationToken",
            ResourceType::user => "User",
        }
        .to_string()
    }
}

impl PatternType {
    pub fn str(&self) -> String {
        match self {
            PatternType::unknown => "Unknown",
            PatternType::any => "Any",
            PatternType::r#match => "Match",
            PatternType::literal => "Literal",
            PatternType::prefixed => "Prefixed",
        }
        .to_string()
    }
}

impl AclOperation {
    pub fn str(&self) -> String {
        match self {
            AclOperation::unknown => "Unknown",
            AclOperation::any => "Any",
            AclOperation::all => "All",
            AclOperation::read => "Read",
            AclOperation::write => "Write",
            AclOperation::create => "Create",
            AclOperation::delete => "Delete",
            AclOperation::alter => "Alter",
            AclOperation::describe => "Describe",
            AclOperation::cluster_action => "ClusterAction",
            AclOperation::describe_configs => "DescribeConfigs",
            AclOperation::alter_configs => "AlterConfigs",
            AclOperation::idempotent_write => "IdempotentWrite",
        }
        .to_string()
    }
}

impl PermissionType {
    pub fn str(&self) -> String {
        match self {
            PermissionType::unknown => "Unknown",
            PermissionType::any => "Any",
            PermissionType::allow => "Allow",
            PermissionType::deny => "Deny",
        }
        .to_string()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PatternType {
    unknown = 0,
    any = 1,
    r#match = 2,
    literal = 3,
    prefixed = 4,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PermissionType {
    unknown = 0,
    any = 1,
    allow = 2,
    deny = 3,
}

#[derive(Clone, Debug)]
pub struct AccessControlEntry {
    pub principal: String,
    pub host: String,
    pub operation: AclOperation,
    pub permission_type: PermissionType,
}

#[derive(Clone, Debug)]
pub struct ResourcePattern {
    pub resource_type: ResourceType,
    pub name: String,
    pub pattern_type: PatternType,
}

#[derive(Clone, Debug)]
pub struct AclBinding {
    pub pattern: ResourcePattern,
    pub entry: AccessControlEntry,
}

#[derive(Clone, Debug)]
pub struct AclBindingFilter {
    pub pattern_filter: ResourcePatternFilter,
    pub entry_filter: AccessControlEntryFilter,
}

#[derive(Clone, Debug)]
pub struct ResourcePatternFilter {
    pub resource_type: ResourceType,
    pub name: Option<String>,
    pub pattern_type: PatternType,
}

#[derive(Clone, Debug)]
pub struct AccessControlEntryFilter {
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: AclOperation,
    pub permission_type: PermissionType,
}

#[derive(Clone, Debug)]
pub struct AclCreateResult {
    pub error_code: i16,
    pub error_message: Option<String>,
}

#[derive(Clone, Debug)]
pub struct AclDeleteResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub deleted_acls: Vec<AclBinding>,
}

pub fn resource_type_from_i8(val: i8) -> ResourceType {
    match val {
        0 => ResourceType::unknown,
        1 => ResourceType::any,
        2 => ResourceType::topic,
        3 => ResourceType::group,
        4 => ResourceType::cluster,
        5 => ResourceType::transactional_id,
        6 => ResourceType::delegation_token,
        7 => ResourceType::user,
        _ => ResourceType::unknown,
    }
}

pub fn pattern_type_from_i8(val: i8) -> PatternType {
    match val {
        0 => PatternType::unknown,
        1 => PatternType::any,
        2 => PatternType::r#match,
        3 => PatternType::literal,
        4 => PatternType::prefixed,
        _ => PatternType::unknown,
    }
}

pub fn acl_operation_from_i8(val: i8) -> AclOperation {
    match val {
        0 => AclOperation::unknown,
        1 => AclOperation::any,
        2 => AclOperation::all,
        3 => AclOperation::read,
        4 => AclOperation::write,
        5 => AclOperation::create,
        6 => AclOperation::delete,
        7 => AclOperation::alter,
        8 => AclOperation::describe,
        9 => AclOperation::cluster_action,
        10 => AclOperation::describe_configs,
        11 => AclOperation::alter_configs,
        12 => AclOperation::idempotent_write,
        _ => AclOperation::unknown,
    }
}

pub fn permission_type_from_i8(val: i8) -> PermissionType {
    match val {
        0 => PermissionType::unknown,
        1 => PermissionType::any,
        2 => PermissionType::allow,
        3 => PermissionType::deny,
        _ => PermissionType::unknown,
    }
}
