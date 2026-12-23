// DescribeConfigs request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::{request::is_flexible_version, ApiKey, BinaryReader};

impl DescribeConfigsResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = is_flexible_version(ApiKey::describe_configs, version);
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
            w.write_i8(r.resource_type);
            if flexible {
                w.write_compact_string(r.resource_name.clone());
            } else {
                w.write_string(r.resource_name.clone());
            }
            if flexible {
                w.write_compact_array_len(r.configs.len() as isize);
            } else {
                w.write_array_len(r.configs.len() as isize);
            }
            for c in &r.configs {
                if flexible {
                    w.write_compact_string(c.name.clone());
                } else {
                    w.write_string(c.name.clone());
                }
                w.write_nullable_string(c.value.clone());
                w.write_i8(if c.read_only { 1 } else { 0 });
                if version >= 1 {
                    w.write_i8(if c.is_default { 1 } else { 0 });
                    w.write_i8(c.config_source);
                }
                w.write_i8(if c.is_sensitive { 1 } else { 0 });
                if version >= 1 {
                    if flexible {
                        w.write_compact_array_len(c.synonyms.len() as isize);
                    } else {
                        w.write_array_len(c.synonyms.len() as isize);
                    }
                    for s in &c.synonyms {
                        if flexible {
                            w.write_compact_string(s.name.clone());
                        } else {
                            w.write_string(s.name.clone());
                        }
                        w.write_nullable_string(s.value.clone());
                        w.write_i8(s.config_source);
                        if flexible {
                            w.write_tagged_fields();
                        }
                    }
                }
                if version >= 3 {
                    w.write_i8(c.config_type);
                    w.write_nullable_string(c.documentation.clone());
                }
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
    pub fn handle_describe_configs(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = is_flexible_version(ApiKey::describe_configs, version);
        let req = parse_describe_configs_request(new_reader(body), version, flexible)?;
        Ok(self.process_describe_configs(req, version)?.encode(version))
    }
    pub fn process_describe_configs(
        &mut self,
        req: DescribeConfigsRequest,
        _version: i16,
    ) -> Result<DescribeConfigsResponse, String> {
        let mut results = Vec::new();
        for res in req.resources {
            if res.resource_type == 2 {
                results.push(self.describe_topic_configs(res));
            } else {
                results.push(self.describe_broker_configs(res));
            }
        }
        Ok(DescribeConfigsResponse {
            throttle_time_ms: 0,
            results,
        })
    }
    pub fn describe_topic_configs(
        &mut self,
        res: DescribeConfigsResource,
    ) -> DescribeConfigsResult {
        match self.storage.get_topic(res.resource_name.clone()) {
            Ok(meta) => {
                let mut configs = Vec::new();
                let mut props = meta.config.clone();
                props
                    .entry("cleanup.policy".to_string())
                    .or_insert_with(|| "delete".to_string());
                props
                    .entry("compression.type".to_string())
                    .or_insert_with(|| "none".to_string());
                props
                    .entry("retention.ms".to_string())
                    .or_insert_with(|| "604800000".to_string());
                for (k, v) in props {
                    if is_config_requested(k.clone(), res.config_names.clone()) {
                        configs.push(build_config_entry(k, v, String::new(), 1));
                    }
                }
                DescribeConfigsResult {
                    error_code: 0,
                    error_message: None,
                    resource_type: res.resource_type,
                    resource_name: res.resource_name,
                    configs,
                }
            }
            Err(e) => DescribeConfigsResult {
                error_code: 3,
                error_message: Some(e),
                resource_type: res.resource_type,
                resource_name: res.resource_name,
                configs: Vec::new(),
            },
        }
    }
    pub fn describe_broker_configs(&self, res: DescribeConfigsResource) -> DescribeConfigsResult {
        let defaults = [
            ("broker.id", self.broker_id.to_string()),
            (
                "listeners",
                format!("PLAINTEXT://{}:{}", self.host, self.broker_port),
            ),
            ("num.partitions", "1".to_string()),
            ("default.replication.factor", "1".to_string()),
        ];
        let mut configs = Vec::new();
        for (k, v) in defaults {
            if is_config_requested(k.to_string(), res.config_names.clone()) {
                configs.push(build_config_entry(k.to_string(), v, String::new(), 1));
            }
        }
        DescribeConfigsResult {
            error_code: 0,
            error_message: None,
            resource_type: res.resource_type,
            resource_name: res.resource_name,
            configs,
        }
    }
}

pub struct DescribeConfigsRequest {
    pub resources: Vec<DescribeConfigsResource>,
    pub include_synonyms: bool,
}

pub struct DescribeConfigsResource {
    pub resource_type: i8,
    pub resource_name: String,
    pub config_names: Option<Vec<String>>,
}

pub struct DescribeConfigsResponse {
    pub throttle_time_ms: i32,
    pub results: Vec<DescribeConfigsResult>,
}

pub struct DescribeConfigsResult {
    pub error_code: i16,
    pub error_message: Option<String>,
    pub resource_type: i8,
    pub resource_name: String,
    pub configs: Vec<DescribeConfigsEntry>,
}

pub struct DescribeConfigsEntry {
    pub name: String,
    pub value: Option<String>,
    pub read_only: bool,
    pub is_default: bool,
    pub config_source: i8,
    pub is_sensitive: bool,
    pub synonyms: Vec<DescribeConfigsSynonym>,
    pub config_type: i8,
    pub documentation: Option<String>,
}

pub struct DescribeConfigsSynonym {
    pub name: String,
    pub value: Option<String>,
    pub config_source: i8,
}

pub fn parse_describe_configs_request(
    mut reader: BinaryReader,
    version: i16,
    is_flexible: bool,
) -> Result<DescribeConfigsRequest, String> {
    let rcount = reader.read_flex_array_len(is_flexible)?;
    let mut resources = Vec::new();
    for _ in 0..rcount {
        let resource_type = reader.read_i8()?;
        let resource_name = reader.read_flex_string(is_flexible)?;
        let ncount = reader.read_flex_array_len(is_flexible)?;
        let config_names = if ncount < 0 {
            None
        } else {
            let mut names = Vec::new();
            for _ in 0..ncount {
                names.push(reader.read_flex_string(is_flexible)?);
            }
            Some(names)
        };
        reader.skip_flex_tagged_fields(is_flexible)?;
        resources.push(DescribeConfigsResource {
            resource_type,
            resource_name,
            config_names,
        });
    }
    let include_synonyms = if version >= 1 && reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DescribeConfigsRequest {
        resources,
        include_synonyms,
    })
}

pub fn build_config_entry(
    name: String,
    value: String,
    documentation: String,
    source: i8,
) -> DescribeConfigsEntry {
    DescribeConfigsEntry {
        name,
        value: Some(value),
        read_only: false,
        is_default: false,
        config_source: source,
        is_sensitive: false,
        synonyms: Vec::new(),
        config_type: 0,
        documentation: if documentation.is_empty() {
            None
        } else {
            Some(documentation)
        },
    }
}

pub fn is_config_requested(key: String, names: Option<Vec<String>>) -> bool {
    match names {
        None => true,
        Some(list) => list.iter().any(|n| n == &key),
    }
}
