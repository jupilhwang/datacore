// ListGroups / DescribeGroups / DeleteGroups request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl ListGroupsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::list_groups, version);
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        w.write_i16(self.error_code);
        if flexible {
            w.write_compact_array_len(self.groups.len() as isize);
        } else {
            w.write_array_len(self.groups.len() as isize);
        }
        for g in &self.groups {
            if flexible {
                w.write_compact_string(g.group_id.clone());
            } else {
                w.write_string(g.group_id.clone());
            }
            if flexible {
                w.write_compact_string(g.protocol_type.clone());
            } else {
                w.write_string(g.protocol_type.clone());
            }
            if version >= 4 {
                if flexible {
                    w.write_compact_string(g.group_state.clone());
                } else {
                    w.write_string(g.group_state.clone());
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

impl DescribeGroupsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::describe_groups, version);
        let mut w = new_writer();
        if version >= 1 {
            w.write_i32(self.throttle_time_ms);
        }
        if flexible {
            w.write_compact_array_len(self.groups.len() as isize);
        } else {
            w.write_array_len(self.groups.len() as isize);
        }
        for g in &self.groups {
            w.write_i16(g.error_code);
            for s in [
                g.group_id.clone(),
                g.group_state.clone(),
                g.protocol_type.clone(),
                g.protocol_data.clone(),
            ] {
                if flexible {
                    w.write_compact_string(s);
                } else {
                    w.write_string(s);
                }
            }
            if flexible {
                w.write_compact_array_len(g.members.len() as isize);
            } else {
                w.write_array_len(g.members.len() as isize);
            }
            for m in &g.members {
                for s in [
                    m.member_id.clone(),
                    m.client_id.clone(),
                    m.client_host.clone(),
                ] {
                    if flexible {
                        w.write_compact_string(s);
                    } else {
                        w.write_string(s);
                    }
                }
                if flexible {
                    w.write_compact_bytes(m.member_metadata.clone());
                    w.write_compact_bytes(m.member_assignment.clone());
                    w.write_tagged_fields();
                } else {
                    w.write_bytes(m.member_metadata.clone());
                    w.write_bytes(m.member_assignment.clone());
                }
            }
            if version >= 3 {
                w.write_i32(-2147483648);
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

impl DeleteGroupsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::delete_groups, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.results.len() as isize);
        } else {
            w.write_array_len(self.results.len() as isize);
        }
        for r in &self.results {
            if flexible {
                w.write_compact_string(r.group_id.clone());
            } else {
                w.write_string(r.group_id.clone());
            }
            w.write_i16(r.error_code);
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
    pub fn handle_list_groups(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::list_groups, version);
        let req = parse_list_groups_request(new_reader(body), version, flexible)?;
        Ok(self.process_list_groups(req, version)?.encode(version))
    }
    pub fn handle_describe_groups(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::describe_groups, version);
        let req = parse_describe_groups_request(new_reader(body), version, flexible)?;
        Ok(self.process_describe_groups(req, version)?.encode(version))
    }
    pub fn process_list_groups(
        &mut self,
        req: ListGroupsRequest,
        _version: i16,
    ) -> Result<ListGroupsResponse, String> {
        let groups = self
            .storage
            .list_groups()
            .unwrap_or_default()
            .into_iter()
            .filter(|g| req.states_filter.is_empty() || req.states_filter.contains(&g.state))
            .map(|g| ListGroupsResponseGroup {
                group_id: g.group_id,
                protocol_type: g.protocol_type,
                group_state: g.state,
            })
            .collect();
        Ok(ListGroupsResponse {
            throttle_time_ms: 0,
            error_code: 0,
            groups,
        })
    }
    pub fn process_describe_groups(
        &mut self,
        req: DescribeGroupsRequest,
        _version: i16,
    ) -> Result<DescribeGroupsResponse, String> {
        let mut groups = Vec::new();
        for group_id in req.groups {
            match self.storage.load_group(group_id.clone()) {
                Ok(g) => {
                    let members = g
                        .members
                        .into_iter()
                        .map(|m| DescribeGroupsResponseMember {
                            member_id: m.member_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            member_metadata: m.metadata,
                            member_assignment: m.assignment,
                        })
                        .collect();
                    groups.push(DescribeGroupsResponseGroup {
                        error_code: 0,
                        group_id,
                        group_state: g.state.str(),
                        protocol_type: g.protocol_type,
                        protocol_data: g.protocol,
                        members,
                    });
                }
                Err(_) => groups.push(DescribeGroupsResponseGroup {
                    error_code: 69,
                    group_id,
                    group_state: "Dead".to_string(),
                    protocol_type: String::new(),
                    protocol_data: String::new(),
                    members: Vec::new(),
                }),
            }
        }
        Ok(DescribeGroupsResponse {
            throttle_time_ms: 0,
            groups,
        })
    }
    pub fn handle_delete_groups(&mut self, body: Vec<u8>, version: i16) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::delete_groups, version);
        let req = parse_delete_groups_request(new_reader(body), version, flexible)?;
        Ok(self.process_delete_groups(req, version)?.encode(version))
    }
    pub fn process_delete_groups(
        &mut self,
        req: DeleteGroupsRequest,
        _version: i16,
    ) -> Result<DeleteGroupsResponse, String> {
        let mut results = Vec::new();
        for group_id in req.groups_names {
            let error_code = match self.storage.delete_group(group_id.clone()) {
                Ok(()) => 0,
                Err(_) => 69,
            };
            results.push(DeletableGroupResult {
                group_id,
                error_code,
            });
        }
        Ok(DeleteGroupsResponse {
            throttle_time_ms: 0,
            results,
        })
    }
}

pub struct ListGroupsRequest {
    pub states_filter: Vec<String>,
}

pub fn parse_list_groups_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<ListGroupsRequest, String> {
    let mut states_filter = Vec::new();
    if version >= 4 {
        let count = reader.read_flex_array_len(is_flexible)?;
        for _ in 0..count {
            states_filter.push(reader.read_flex_string(is_flexible)?);
        }
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(ListGroupsRequest { states_filter })
}

pub struct DescribeGroupsRequest {
    pub groups: Vec<String>,
    pub include_authorized_operations: bool,
}

pub fn parse_describe_groups_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DescribeGroupsRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut groups = Vec::new();
    for _ in 0..count {
        groups.push(reader.read_flex_string(is_flexible)?);
    }
    let include_authorized_operations = if version >= 3 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DescribeGroupsRequest {
        groups,
        include_authorized_operations,
    })
}

pub struct ListGroupsResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub groups: Vec<ListGroupsResponseGroup>,
}

pub struct ListGroupsResponseGroup {
    pub group_id: String,
    pub protocol_type: String,
    pub group_state: String,
}

pub struct DescribeGroupsResponse {
    pub throttle_time_ms: i32,
    pub groups: Vec<DescribeGroupsResponseGroup>,
}

pub struct DescribeGroupsResponseGroup {
    pub error_code: i16,
    pub group_id: String,
    pub group_state: String,
    pub protocol_type: String,
    pub protocol_data: String,
    pub members: Vec<DescribeGroupsResponseMember>,
}

pub struct DescribeGroupsResponseMember {
    pub member_id: String,
    pub client_id: String,
    pub client_host: String,
    pub member_metadata: Vec<u8>,
    pub member_assignment: Vec<u8>,
}

pub struct DeleteGroupsRequest {
    pub groups_names: Vec<String>,
}

pub fn parse_delete_groups_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DeleteGroupsRequest, String> {
    let count = reader.read_flex_array_len(is_flexible)?;
    let mut groups_names = Vec::new();
    for _ in 0..count {
        groups_names.push(reader.read_flex_string(is_flexible)?);
    }
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DeleteGroupsRequest { groups_names })
}

pub struct DeleteGroupsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DeletableGroupResult>,
}

pub struct DeletableGroupResult {
    pub group_id: String,
    pub error_code: i16,
}
