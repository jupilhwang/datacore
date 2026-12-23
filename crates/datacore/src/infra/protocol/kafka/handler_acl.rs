// ACL protocol handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl DescribeAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::describe_acls, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        w.write_nullable_string(self.error_message.clone());
        if flexible {
            w.write_compact_array_len(self.resources.len() as isize);
        } else {
            w.write_array_len(self.resources.len() as isize);
        }
        for r in &self.resources {
            w.write_i8(r.resource_type);
            if flexible {
                w.write_compact_string(r.resource_name.clone());
            } else {
                w.write_string(r.resource_name.clone());
            }
            w.write_i8(r.pattern_type);
            if flexible {
                w.write_compact_array_len(r.acls.len() as isize);
            } else {
                w.write_array_len(r.acls.len() as isize);
            }
            for a in &r.acls {
                if flexible {
                    w.write_compact_string(a.principal.clone());
                } else {
                    w.write_string(a.principal.clone());
                }
                if flexible {
                    w.write_compact_string(a.host.clone());
                } else {
                    w.write_string(a.host.clone());
                }
                w.write_i8(a.operation);
                w.write_i8(a.permission_type);
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl CreateAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::create_acls, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            w.write_i16(r.error_code);
            w.write_nullable_string(r.error_message.clone());
            if flexible {
                w.write_tagged_fields();
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl DeleteAclsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::delete_acls, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            w.write_i16(r.error_code);
            w.write_nullable_string(r.error_message.clone());
            if flexible {
                w.write_compact_array_len(r.matching_acls.len() as isize);
            } else {
                w.write_array_len(r.matching_acls.len() as isize);
            }
            for m in &r.matching_acls {
                w.write_i16(m.error_code);
                w.write_nullable_string(m.error_message.clone());
                w.write_i8(m.resource_type);
                if flexible {
                    w.write_compact_string(m.resource_name.clone());
                } else {
                    w.write_string(m.resource_name.clone());
                }
                w.write_i8(m.pattern_type);
                if flexible {
                    w.write_compact_string(m.principal.clone());
                } else {
                    w.write_string(m.principal.clone());
                }
                if flexible {
                    w.write_compact_string(m.host.clone());
                } else {
                    w.write_string(m.host.clone());
                }
                w.write_i8(m.operation);
                w.write_i8(m.permission_type);
                if flexible {
                    w.write_tagged_fields();
                }
            }
            if flexible {
                w.write_tagged_fields();
            }
        }
        if flexible {
            w.write_tagged_fields();
        }
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::describe_acls, version);
        let req = parse_describe_acls_request(new_reader(body), version, flexible)?;
        let filter = crate::domain::AclBindingFilter {
            pattern_filter: crate::domain::ResourcePatternFilter {
                resource_type: crate::domain::resource_type_from_i8(req.resource_type),
                name: req.resource_name.clone(),
                pattern_type: crate::domain::pattern_type_from_i8(req.pattern_type),
            },
            entry_filter: crate::domain::AccessControlEntryFilter {
                principal: req.principal.clone(),
                host: req.host.clone(),
                operation: crate::domain::acl_operation_from_i8(req.operation),
                permission_type: crate::domain::permission_type_from_i8(req.permission_type),
            },
        };
        let acls = self
            .acl_manager
            .as_mut()
            .and_then(|m| m.describe_acls(filter).ok())
            .unwrap_or_default();
        let mut resources: Vec<DescribeAclsResource> = Vec::new();
        for acl in acls {
            let rt = acl.pattern.resource_type as i8;
            let pt = acl.pattern.pattern_type as i8;
            let entry = DescribeAclsAcl {
                principal: acl.entry.principal,
                host: acl.entry.host,
                operation: acl.entry.operation as i8,
                permission_type: acl.entry.permission_type as i8,
            };
            if let Some(r) = resources.iter_mut().find(|r| {
                r.resource_type == rt && r.resource_name == acl.pattern.name && r.pattern_type == pt
            }) {
                r.acls.push(entry);
            } else {
                resources.push(DescribeAclsResource {
                    resource_type: rt,
                    resource_name: acl.pattern.name,
                    pattern_type: pt,
                    acls: vec![entry],
                });
            }
        }
        Ok(DescribeAclsResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            resources,
        }
        .encode(version))
    }
    pub fn handle_create_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::create_acls, version);
        let req = parse_create_acls_request(new_reader(body), version, flexible)?;
        let bindings: Vec<crate::domain::AclBinding> = req
            .creations
            .into_iter()
            .map(|c| crate::domain::AclBinding {
                pattern: crate::domain::ResourcePattern {
                    resource_type: crate::domain::resource_type_from_i8(c.resource_type),
                    name: c.resource_name,
                    pattern_type: crate::domain::pattern_type_from_i8(c.pattern_type),
                },
                entry: crate::domain::AccessControlEntry {
                    principal: c.principal,
                    host: c.host,
                    operation: crate::domain::acl_operation_from_i8(c.operation),
                    permission_type: crate::domain::permission_type_from_i8(c.permission_type),
                },
            })
            .collect();
        let results = self
            .acl_manager
            .as_mut()
            .and_then(|m| m.create_acls(bindings).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|r| CreateAclsResult {
                error_code: r.error_code,
                error_message: r.error_message,
            })
            .collect();
        Ok(CreateAclsResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
    pub fn handle_delete_acls(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::delete_acls, version);
        let req = parse_delete_acls_request(new_reader(body), version, flexible)?;
        let filters: Vec<crate::domain::AclBindingFilter> = req
            .filters
            .into_iter()
            .map(|f| crate::domain::AclBindingFilter {
                pattern_filter: crate::domain::ResourcePatternFilter {
                    resource_type: crate::domain::resource_type_from_i8(f.resource_type),
                    name: f.resource_name,
                    pattern_type: crate::domain::pattern_type_from_i8(f.pattern_type),
                },
                entry_filter: crate::domain::AccessControlEntryFilter {
                    principal: f.principal,
                    host: f.host,
                    operation: crate::domain::acl_operation_from_i8(f.operation),
                    permission_type: crate::domain::permission_type_from_i8(f.permission_type),
                },
            })
            .collect();
        let results = self
            .acl_manager
            .as_mut()
            .and_then(|m| m.delete_acls(filters).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|r| DeleteAclsResult {
                error_code: r.error_code,
                error_message: r.error_message,
                matching_acls: r
                    .deleted_acls
                    .into_iter()
                    .map(|a| DeleteAclsMatchingAcl {
                        error_code: 0,
                        error_message: None,
                        resource_type: a.pattern.resource_type as i8,
                        resource_name: a.pattern.name,
                        pattern_type: a.pattern.pattern_type as i8,
                        principal: a.entry.principal,
                        host: a.entry.host,
                        operation: a.entry.operation as i8,
                        permission_type: a.entry.permission_type as i8,
                    })
                    .collect(),
            })
            .collect();
        Ok(DeleteAclsResponse {
            throttle_time_ms: 0,
            results,
        }
        .encode(version))
    }
}

pub struct DescribeAclsRequest {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct DescribeAclsResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resources: Vec<DescribeAclsResource>,
}

pub struct DescribeAclsResource {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub acls: Vec<DescribeAclsAcl>,
}

pub struct DescribeAclsAcl {
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub fn parse_describe_acls_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DescribeAclsRequest, String> {
    let resource_type = reader.read_i8()?;
    let rn = reader.read_flex_nullable_string(is_flexible)?;
    let pattern_type = reader.read_i8()?;
    let principal = reader.read_flex_nullable_string(is_flexible)?;
    let host = reader.read_flex_nullable_string(is_flexible)?;
    let operation = reader.read_i8()?;
    let permission_type = reader.read_i8()?;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DescribeAclsRequest {
        resource_type,
        resource_name: if rn.is_empty() { None } else { Some(rn) },
        pattern_type,
        principal: if principal.is_empty() {
            None
        } else {
            Some(principal)
        },
        host: if host.is_empty() { None } else { Some(host) },
        operation,
        permission_type,
    })
}

pub struct CreateAclsRequest {
    pub creations: Vec<CreateAclsCreation>,
}

pub struct CreateAclsCreation {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct CreateAclsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<CreateAclsResult>,
}

pub struct CreateAclsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
}

pub fn parse_create_acls_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<CreateAclsRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut creations = Vec::new();
    for _ in 0..count {
        let resource_type = reader.read_i8()?;
        let resource_name = reader.read_flex_string(is_flexible)?;
        let pattern_type = reader.read_i8()?;
        let principal = reader.read_flex_string(is_flexible)?;
        let host = reader.read_flex_string(is_flexible)?;
        let operation = reader.read_i8()?;
        let permission_type = reader.read_i8()?;
        reader.skip_flex_tagged_fields(is_flexible)?;
        creations.push(CreateAclsCreation {
            resource_type,
            resource_name,
            pattern_type,
            principal,
            host,
            operation,
            permission_type,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(CreateAclsRequest { creations })
}

pub struct DeleteAclsRequest {
    pub filters: Vec<DeleteAclsFilter>,
}

pub struct DeleteAclsFilter {
    pub resource_type: i8,
    pub resource_name: Option<String>,
    pub pattern_type: i8,
    pub principal: Option<String>,
    pub host: Option<String>,
    pub operation: i8,
    pub permission_type: i8,
}

pub struct DeleteAclsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DeleteAclsResult>,
}

pub struct DeleteAclsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub matching_acls: Vec<DeleteAclsMatchingAcl>,
}

pub struct DeleteAclsMatchingAcl {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

pub fn parse_delete_acls_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DeleteAclsRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut filters = Vec::new();
    for _ in 0..count {
        let resource_type = reader.read_i8()?;
        let rn = reader.read_flex_nullable_string(is_flexible)?;
        let pattern_type = reader.read_i8()?;
        let principal = reader.read_flex_nullable_string(is_flexible)?;
        let host = reader.read_flex_nullable_string(is_flexible)?;
        let operation = reader.read_i8()?;
        let permission_type = reader.read_i8()?;
        reader.skip_flex_tagged_fields(is_flexible)?;
        filters.push(DeleteAclsFilter {
            resource_type,
            resource_name: if rn.is_empty() { None } else { Some(rn) },
            pattern_type,
            principal: if principal.is_empty() {
                None
            } else {
                Some(principal)
            },
            host: if host.is_empty() { None } else { Some(host) },
            operation,
            permission_type,
        });
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DeleteAclsRequest { filters })
}
