// In-memory ACL manager and matching helpers.

use crate::domain::{
    AccessControlEntry, AclBinding, AclBindingFilter, AclCreateResult, AclDeleteResult,
    AclOperation, PermissionType, ResourcePattern, ResourceType,
};

impl MemoryAclManager {
    pub fn create_acls(&mut self, acls: Vec<AclBinding>) -> Result<Vec<AclCreateResult>, String> {
        let mut results = Vec::new();
        for acl in acls {
            if acl.entry.principal.is_empty() {
                results.push(AclCreateResult {
                    error_code: 42,
                    error_message: Some("principal is required".to_string()),
                });
                continue;
            }
            let exists = self.acls.iter().any(|a| {
                a.pattern.resource_type == acl.pattern.resource_type
                    && a.pattern.name == acl.pattern.name
                    && a.pattern.pattern_type == acl.pattern.pattern_type
                    && a.entry.principal == acl.entry.principal
                    && a.entry.host == acl.entry.host
                    && a.entry.operation == acl.entry.operation
                    && a.entry.permission_type == acl.entry.permission_type
            });
            if !exists {
                self.acls.push(acl);
            }
            results.push(AclCreateResult {
                error_code: 0,
                error_message: None,
            });
        }
        Ok(results)
    }

    pub fn delete_acls(
        &mut self,
        filters: Vec<AclBindingFilter>,
    ) -> Result<Vec<AclDeleteResult>, String> {
        let mut results = Vec::new();
        for filter in filters {
            let mut deleted = Vec::new();
            let mut remaining = Vec::new();
            for acl in self.acls.drain(..) {
                if matches_filter(acl.clone(), filter.clone()) {
                    deleted.push(acl);
                } else {
                    remaining.push(acl);
                }
            }
            self.acls = remaining;
            results.push(AclDeleteResult {
                error_code: 0,
                error_message: None,
                deleted_acls: deleted,
            });
        }
        Ok(results)
    }

    pub fn describe_acls(&mut self, filter: AclBindingFilter) -> Result<Vec<AclBinding>, String> {
        Ok(self
            .acls
            .iter()
            .filter(|a| matches_filter((*a).clone(), filter.clone()))
            .cloned()
            .collect())
    }

    pub fn authorize(
        &mut self,
        principal: String,
        host: String,
        operation: AclOperation,
        resource: ResourcePattern,
    ) -> Result<bool, String> {
        let mut allowed = false;
        for acl in &self.acls {
            if !matches_resource(acl.pattern.clone(), resource.clone()) {
                continue;
            }
            if !matches_principal(acl.entry.principal.clone(), principal.clone()) {
                continue;
            }
            if !matches_host(acl.entry.host.clone(), host.clone()) {
                continue;
            }
            if !matches_operation(acl.entry.operation, operation) {
                continue;
            }
            match acl.entry.permission_type {
                PermissionType::deny => return Ok(false),
                PermissionType::allow => allowed = true,
                _ => {}
            }
        }
        Ok(allowed)
    }
}

pub struct MemoryAclManager {
    pub acls: Vec<AclBinding>,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_memory_acl_manager() -> Box<MemoryAclManager> {
    Box::new(MemoryAclManager {
        acls: Vec::new(),
        lock: std::sync::RwLock::new(()),
    })
}

pub fn matches_filter(acl: AclBinding, filter: AclBindingFilter) -> bool {
    let pf = &filter.pattern_filter;
    if pf.resource_type != ResourceType::any && pf.resource_type != acl.pattern.resource_type {
        return false;
    }
    if pf.pattern_type != crate::domain::PatternType::any
        && pf.pattern_type != acl.pattern.pattern_type
    {
        return false;
    }
    if let Some(name) = &pf.name {
        if name != &acl.pattern.name {
            return false;
        }
    }
    let ef = &filter.entry_filter;
    if ef.operation != AclOperation::any && ef.operation != acl.entry.operation {
        return false;
    }
    if ef.permission_type != PermissionType::any && ef.permission_type != acl.entry.permission_type
    {
        return false;
    }
    if let Some(p) = &ef.principal {
        if p != &acl.entry.principal && p != "*" {
            return false;
        }
    }
    if let Some(h) = &ef.host {
        if h != &acl.entry.host && h != "*" {
            return false;
        }
    }
    true
}

pub fn matches_resource(pattern: ResourcePattern, resource: ResourcePattern) -> bool {
    if pattern.resource_type != ResourceType::any && pattern.resource_type != resource.resource_type
    {
        return false;
    }
    match pattern.pattern_type {
        crate::domain::PatternType::any => true,
        crate::domain::PatternType::literal => pattern.name == resource.name,
        crate::domain::PatternType::prefixed => resource.name.starts_with(&pattern.name),
        crate::domain::PatternType::r#match => resource.name == pattern.name || pattern.name == "*",
        crate::domain::PatternType::unknown => pattern.name == resource.name,
    }
}

pub fn matches_principal(acl_principal: String, request_principal: String) -> bool {
    if acl_principal == "*" || acl_principal == request_principal {
        return true;
    }
    if let Some(prefix) = acl_principal.strip_suffix('*') {
        return request_principal.starts_with(prefix);
    }
    false
}

pub fn matches_host(acl_host: String, request_host: String) -> bool {
    acl_host == "*" || acl_host == request_host
}

pub fn matches_operation(acl_operation: AclOperation, request_operation: AclOperation) -> bool {
    acl_operation == AclOperation::any
        || acl_operation == AclOperation::all
        || acl_operation == request_operation
        || request_operation == AclOperation::any
}

#[allow(dead_code)]
fn _use(_: AccessControlEntry) {}
