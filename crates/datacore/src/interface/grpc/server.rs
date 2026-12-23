// gRPC server lifecycle.

use crate::domain::{GrpcConnection, GrpcStreamRequest, GrpcStreamResponse, StorageCapability};
use crate::service::port::{GrpcServicePort, GrpcServiceStats, HealthStatus, StoragePort};
use std::net::TcpListener;

impl GrpcServer {
    pub fn start(&mut self) -> Result<(), String> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let listener =
            TcpListener::bind(&addr).map_err(|e| format!("bind {} failed: {}", addr, e))?;
        self.running = true;
        for stream in listener.incoming() {
            if !self.running {
                break;
            }
            if let Ok(conn) = stream {
                let ip = conn
                    .peer_addr()
                    .map(|a| a.ip().to_string())
                    .unwrap_or_else(|_| "unknown".to_string());
                self.handle_connection(conn, ip);
            }
        }
        Ok(())
    }

    pub fn start_background(&mut self) {
        self.running = true;
    }

    pub fn stop(&mut self) {
        self.running = false;
    }

    pub fn handle_connection(&mut self, conn: std::net::TcpStream, client_ip: String) {
        self.handler.handle_connection(conn, client_ip);
    }

    pub fn get_stats(&mut self) -> crate::infra::protocol::grpc::GrpcHandler {
        let handler = crate::infra::protocol::grpc::new_grpc_handler(
            Box::new(NoopGrpcService),
            Box::new(NoopStorage),
            self.handler.config.clone(),
        );
        *handler
    }
}

pub const grpc_read_timeout: i64 = 30000000000;

pub const grpc_write_timeout: i64 = 30000000000;

pub struct GrpcServerConfig {
    pub host: String,
    pub port: isize,
    pub broker_id: isize,
    pub cluster_id: String,
}

pub struct GrpcServer {
    pub config: GrpcServerConfig,
    pub handler: Box<crate::infra::protocol::grpc::GrpcHandler>,
    pub running: bool,
}

pub fn new_grpc_server(
    config: GrpcServerConfig,
    storage: Box<dyn StoragePort>,
    grpc_config: crate::domain::GrpcConfig,
) -> Box<GrpcServer> {
    let service = crate::service::streaming::new_grpc_service(storage, grpc_config.clone());
    let handler =
        crate::infra::protocol::grpc::new_grpc_handler(service, Box::new(NoopStorage), grpc_config);
    Box::new(GrpcServer {
        config,
        handler,
        running: false,
    })
}

struct NoopGrpcService;

impl GrpcServicePort for NoopGrpcService {
    fn register_connection(&mut self, _conn: GrpcConnection) -> Result<String, String> {
        Err("grpc service not available".to_string())
    }
    fn unregister_connection(&mut self, _conn_id: String) -> Result<(), String> {
        Ok(())
    }
    fn get_send_channel(
        &mut self,
        _conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<GrpcStreamResponse>, String> {
        Err("grpc service not available".to_string())
    }
    fn get_connection(&mut self, _conn_id: String) -> Result<GrpcConnection, String> {
        Err("grpc service not available".to_string())
    }
    fn poll_and_send(&mut self) {}
    fn handle_stream_request(
        &mut self,
        _conn_id: String,
        _req: GrpcStreamRequest,
    ) -> GrpcStreamResponse {
        GrpcStreamResponse {
            response_type: crate::domain::GrpcStreamResponseType::error,
            produce: None,
            message: None,
            commit: None,
            error: Some(crate::domain::GrpcErrorResponse {
                code: -1,
                message: "grpc service not available".to_string(),
            }),
            pong: None,
        }
    }
    fn get_stats(&mut self) -> GrpcServiceStats {
        GrpcServiceStats::default()
    }
    fn list_connections(&mut self) -> Vec<GrpcConnection> {
        Vec::new()
    }
}

struct NoopStorage;

impl crate::service::port::TopicStoragePort for NoopStorage {
    fn create_topic(
        &mut self,
        _name: String,
        _partitions: isize,
        _config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        Err("storage not available".to_string())
    }
    fn delete_topic(&mut self, _name: String) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        Err("storage not available".to_string())
    }
    fn get_topic(&mut self, _name: String) -> Result<crate::domain::TopicMetadata, String> {
        Err("storage not available".to_string())
    }
    fn get_topic_by_id(
        &mut self,
        _topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        Err("storage not available".to_string())
    }
    fn add_partitions(&mut self, _name: String, _new_count: isize) -> Result<(), String> {
        Err("storage not available".to_string())
    }
}

impl crate::service::port::RecordStoragePort for NoopStorage {
    fn append(
        &mut self,
        _topic: String,
        _partition: isize,
        _records: Vec<crate::domain::Record>,
        _required_acks: i16,
    ) -> Result<crate::domain::AppendResult, String> {
        Err("storage not available".to_string())
    }
    fn fetch(
        &mut self,
        _topic: String,
        _partition: isize,
        _offset: i64,
        _max_bytes: isize,
    ) -> Result<crate::domain::FetchResult, String> {
        Err("storage not available".to_string())
    }
    fn delete_records(
        &mut self,
        _topic: String,
        _partition: isize,
        _before_offset: i64,
    ) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn get_partition_info(
        &mut self,
        _topic: String,
        _partition: isize,
    ) -> Result<crate::domain::PartitionInfo, String> {
        Err("storage not available".to_string())
    }
}

impl crate::service::port::GroupStoragePort for NoopStorage {
    fn save_group(&mut self, _group: crate::domain::ConsumerGroup) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn load_group(&mut self, _group_id: String) -> Result<crate::domain::ConsumerGroup, String> {
        Err("storage not available".to_string())
    }
    fn delete_group(&mut self, _group_id: String) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String> {
        Err("storage not available".to_string())
    }
}

impl crate::service::port::OffsetStoragePort for NoopStorage {
    fn commit_offsets(
        &mut self,
        _group_id: String,
        _offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn fetch_offsets(
        &mut self,
        _group_id: String,
        _partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        Err("storage not available".to_string())
    }
}

impl crate::service::port::SharePartitionPort for NoopStorage {
    fn save_share_partition_state(
        &mut self,
        _state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn load_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        None
    }
    fn delete_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Result<(), String> {
        Err("storage not available".to_string())
    }
    fn load_all_share_partition_states(
        &mut self,
        _group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        Vec::new()
    }
}

impl crate::service::port::StorageHealthPort for NoopStorage {
    fn health_check(&mut self) -> Result<HealthStatus, String> {
        Err("storage not available".to_string())
    }
    fn get_storage_capability(&mut self) -> StorageCapability {
        StorageCapability {
            name: "noop".to_string(),
            supports_multi_broker: false,
            supports_transactions: false,
            supports_compaction: false,
            is_persistent: false,
            is_distributed: false,
        }
    }
    fn get_cluster_metadata_port(
        &mut self,
    ) -> Option<Box<dyn crate::service::port::ClusterMetadataPort>> {
        None
    }
}

impl StoragePort for NoopStorage {}
