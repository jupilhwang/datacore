// IncrementalAlterConfigs handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl IncrementalAlterConfigsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::incremental_alter_configs, version);
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        if flexible {
            w.write_compact_array_len(self.responses.len() as isize);
        } else {
            w.write_array_len(self.responses.len() as isize);
        }
        for r in &self.responses {
            w.write_i16(r.error_code);
            w.write_nullable_string(r.error_message.clone());
            w.write_i8(r.resource_type);
            if flexible {
                w.write_compact_string(r.resource_name.clone());
            } else {
                w.write_string(r.resource_name.clone());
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
    pub fn handle_incremental_alter_configs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::incremental_alter_configs, version);
        let req = parse_incremental_alter_configs_request(new_reader(body), version, flexible)?;
        let mut responses = Vec::new();
        for r in req.resources {
            let error_code = if r.resource_type == 2
                && self.storage.get_topic(r.resource_name.clone()).is_err()
            {
                3
            } else {
                0
            };
            responses.push(IncrementalAlterConfigsResourceResponse {
                error_code,
                error_message: if error_code == 0 {
                    None
                } else {
                    Some("resource not found".to_string())
                },
                resource_type: r.resource_type,
                resource_name: r.resource_name,
            });
        }
        Ok(IncrementalAlterConfigsResponse {
            throttle_time_ms: 0,
            responses,
        }
        .encode(version))
    }
}

pub struct IncrementalAlterConfigsRequest {
    pub resources: Vec<IncrementalAlterConfigsResource>,
    pub validate_only: bool,
}

pub struct IncrementalAlterConfigsResource {
    pub resource_type: i8,
    pub resource_name: String,
    pub configs: Vec<IncrementalAlterableConfig>,
}

pub struct IncrementalAlterableConfig {
    pub name: String,
    pub config_operation: i8,
    pub value: Option<String>,
}

pub struct IncrementalAlterConfigsResponse {
    pub throttle_time_ms: i32,
    pub responses: Vec<IncrementalAlterConfigsResourceResponse>,
}

pub struct IncrementalAlterConfigsResourceResponse {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
}

pub fn parse_incremental_alter_configs_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<IncrementalAlterConfigsRequest, String> {
    let rcount = reader.read_flex_array_len(is_flexible)?;
    let mut resources = Vec::new();
    for _ in 0..rcount {
        let resource_type = reader.read_i8()?;
        let resource_name = reader.read_flex_string(is_flexible)?;
        let ccount = reader.read_flex_array_len(is_flexible)?;
        let mut configs = Vec::new();
        for _ in 0..ccount {
            let name = reader.read_flex_string(is_flexible)?;
            let config_operation = reader.read_i8()?;
            let value = reader.read_flex_nullable_string(is_flexible)?;
            configs.push(IncrementalAlterableConfig {
                name,
                config_operation,
                value: if value.is_empty() { None } else { Some(value) },
            });
        }
        resources.push(IncrementalAlterConfigsResource {
            resource_type,
            resource_name,
            configs,
        });
    }
    let validate_only = reader.read_i8()? != 0;
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(IncrementalAlterConfigsRequest {
        resources,
        validate_only,
    })
}
