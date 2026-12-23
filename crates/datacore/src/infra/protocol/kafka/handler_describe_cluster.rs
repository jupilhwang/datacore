// DescribeCluster request handling.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::infra::protocol::kafka::BinaryReader;

impl DescribeClusterResponse {
    pub fn encode(&self, version: i16) -> Vec<u8> {
        let flexible = true;
        let mut w = new_writer();
        w.write_i32(self.throttle_time_ms);
        w.write_i16(self.error_code);
        w.write_compact_nullable_string(self.error_message.clone());
        w.write_compact_string(self.cluster_id.clone());
        w.write_i32(self.controller_id);
        w.write_compact_array_len(self.brokers.len() as isize);
        for b in &self.brokers {
            w.write_i32(b.broker_id);
            w.write_compact_string(b.host.clone());
            w.write_i32(b.port);
            w.write_compact_nullable_string(b.rack.clone());
            w.write_tagged_fields();
        }
        if version >= 0 {
            w.write_i32(self.cluster_authorized_operations);
        }
        w.write_tagged_fields();
        w.bytes()
    }
}

impl crate::infra::protocol::kafka::Handler {
    pub fn handle_describe_cluster(
        &mut self,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        let flexible = version >= 0;
        let req = parse_describe_cluster_request(new_reader(body), version, flexible)?;
        Ok(self.process_describe_cluster(req, version)?.encode(version))
    }
    pub fn process_describe_cluster(
        &mut self,
        _req: DescribeClusterRequest,
        _version: i16,
    ) -> Result<DescribeClusterResponse, String> {
        let mut brokers = Vec::new();
        if let Some(reg) = self.broker_registry.as_mut() {
            if let Ok(list) = reg.list_active_brokers() {
                for b in list {
                    brokers.push(DescribeClusterBroker {
                        broker_id: b.broker_id,
                        host: b.host,
                        port: b.port,
                        rack: if b.rack.is_empty() {
                            None
                        } else {
                            Some(b.rack)
                        },
                    });
                }
            }
        }
        if brokers.is_empty() {
            brokers.push(DescribeClusterBroker {
                broker_id: self.broker_id,
                host: self.host.clone(),
                port: self.broker_port,
                rack: None,
            });
        }
        Ok(DescribeClusterResponse {
            throttle_time_ms: 0,
            error_code: 0,
            error_message: None,
            cluster_id: self.cluster_id.clone(),
            controller_id: self.broker_id,
            brokers,
            cluster_authorized_operations: -2147483648,
        })
    }
}

pub struct DescribeClusterRequest {
    pub include_cluster_authorized_operations: bool,
}

pub struct DescribeClusterResponse {
    pub throttle_time_ms: i32,
    pub error_code: i16,
    pub error_message: Option<String>,
    pub cluster_id: String,
    pub controller_id: i32,
    pub brokers: Vec<DescribeClusterBroker>,
    pub cluster_authorized_operations: i32,
}

pub struct DescribeClusterBroker {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
}

pub fn parse_describe_cluster_request(
    mut reader: BinaryReader,
    _version: i16,
    is_flexible: bool,
) -> Result<DescribeClusterRequest, String> {
    let include = if reader.remaining() > 0 {
        reader.read_i8()? != 0
    } else {
        false
    };
    reader.skip_flex_tagged_fields(is_flexible)?;
    Ok(DescribeClusterRequest {
        include_cluster_authorized_operations: include,
    })
}
