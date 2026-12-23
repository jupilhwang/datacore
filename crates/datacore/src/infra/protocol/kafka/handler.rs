// Kafka protocol handler dispatch.

use crate::infra::protocol::kafka::codec::new_writer;

impl Handler {
    pub fn get_topic_schema(&mut self, topic_name: String) -> Option<crate::domain::Schema> {
        self.schema_registry
            .as_mut()
            .and_then(|r| r.get_schema_by_subject(topic_name, -1).ok())
    }
    pub fn encode_record_with_schema(
        &mut self,
        record: Box<crate::domain::Record>,
        schema_obj: Box<crate::domain::Schema>,
    ) -> Result<Vec<u8>, String> {
        crate::infra::protocol::kafka::schema_encoding::encode_with_schema(
            record.value.clone(),
            schema_obj.schema_str.clone(),
            schema_obj.schema_type,
        )
    }
    pub fn decode_record_with_schema(
        &mut self,
        record_data: Vec<u8>,
        schema_obj: Box<crate::domain::Schema>,
    ) -> Result<Vec<u8>, String> {
        crate::infra::protocol::kafka::schema_encoding::decode_with_schema(
            record_data,
            schema_obj.schema_str.clone(),
            schema_obj.schema_type,
        )
    }
    pub fn set_broker_registry(
        &mut self,
        registry: Box<dyn crate::service::port::BrokerRegistryPort>,
    ) {
        self.broker_registry = Some(registry);
    }
    pub fn set_share_group_coordinator(
        &mut self,
        coordinator: Box<dyn crate::service::port::ShareGroupCoordinatorPort>,
    ) {
        self.share_group_coordinator = Some(coordinator);
    }
    pub fn set_schema_registry(
        &mut self,
        registry: Box<dyn crate::service::port::SchemaRegistryPort>,
    ) {
        self.schema_registry = Some(registry);
    }
    pub fn set_audit_logger(&mut self, logger: Box<dyn crate::service::port::AuditLoggerPort>) {
        self.audit_logger = Some(logger);
    }
    pub fn set_partition_assigner(
        &mut self,
        assigner: Box<dyn crate::service::port::PartitionAssignerPort>,
    ) {
        self.partition_assigner = Some(assigner);
    }
    pub fn handle_request(
        &mut self,
        data: Vec<u8>,
        _conn: Option<Box<dyn crate::domain::AuthConnection>>,
    ) -> Result<Vec<u8>, String> {
        let start = std::time::Instant::now();
        let req = crate::infra::protocol::kafka::request::parse_request(data.clone())?;
        let api_key = crate::infra::protocol::kafka::ApiKey::from_i16(req.header.api_key)?;
        let version = req.header.api_version;
        let response_body = match self.dispatch_request(api_key, req.body, version) {
            Ok(body) => {
                self.metrics.record_request(
                    format!("{:?}", api_key),
                    start.elapsed().as_millis() as i64,
                    true,
                    data.len() as isize,
                    body.len() as isize,
                );
                body
            }
            Err(e) => {
                self.metrics.record_request(
                    format!("{:?}", api_key),
                    start.elapsed().as_millis() as i64,
                    false,
                    data.len() as isize,
                    0,
                );
                return Err(e);
            }
        };
        Ok(self.finalize_response(api_key, version, req.header.correlation_id, response_body))
    }
    pub fn authorize_request(
        &mut self,
        _api_key: crate::infra::protocol::kafka::ApiKey,
        _is_authenticated: bool,
        _correlation_id: i32,
    ) -> Result<(), String> {
        Ok(())
    }
    pub fn dispatch_request(
        &mut self,
        api_key: crate::infra::protocol::kafka::ApiKey,
        body: Vec<u8>,
        version: i16,
    ) -> Result<Vec<u8>, String> {
        use crate::infra::protocol::kafka::ApiKey::*;
        match api_key {
            produce => self.handle_produce(body, version),
            fetch => self.handle_fetch(body, version),
            list_offsets => self.handle_list_offsets(body, version),
            metadata => self.handle_metadata(body, version),
            offset_commit => self.handle_offset_commit(body, version),
            offset_fetch => self.handle_offset_fetch(body, version),
            find_coordinator => self.handle_find_coordinator(body, version),
            join_group => self.handle_join_group(body, version),
            heartbeat => self.handle_heartbeat(body, version),
            leave_group => self.handle_leave_group(body, version),
            sync_group => self.handle_sync_group(body, version),
            describe_groups => self.handle_describe_groups(body, version),
            list_groups => self.handle_list_groups(body, version),
            sasl_handshake => self.handle_sasl_handshake(body, version),
            api_versions => Ok(self.handle_api_versions(version)),
            create_topics => self.handle_create_topics(body, version),
            delete_topics => self.handle_delete_topics(body, version),
            delete_records => self.handle_delete_records(body, version),
            init_producer_id => self.handle_init_producer_id(body, version),
            add_partitions_to_txn => self.handle_add_partitions_to_txn(body, version),
            add_offsets_to_txn => self.handle_add_offsets_to_txn(body, version),
            end_txn => self.handle_end_txn(body, version),
            write_txn_markers => self.handle_write_txn_markers(body, version),
            txn_offset_commit => self.handle_txn_offset_commit(body, version),
            describe_acls => self.handle_describe_acls(body, version),
            create_acls => self.handle_create_acls(body, version),
            delete_acls => self.handle_delete_acls(body, version),
            describe_configs => self.handle_describe_configs(body, version),
            alter_configs => self.handle_alter_configs(body, version),
            alter_replica_log_dirs => self.handle_alter_replica_log_dirs(body, version),
            describe_log_dirs => self.handle_describe_log_dirs(body, version),
            sasl_authenticate => {
                let result = self.handle_sasl_authenticate(body, version, String::new())?;
                Ok(result.response_bytes)
            }
            create_partitions => self.handle_create_partitions(body, version),
            delete_groups => self.handle_delete_groups(body, version),
            incremental_alter_configs => self.handle_incremental_alter_configs(body, version),
            describe_cluster => self.handle_describe_cluster(body, version),
            describe_topic_partitions => self.handle_describe_topic_partitions(body, version),
            consumer_group_heartbeat => self.handle_consumer_group_heartbeat(body, version),
            consumer_group_describe => self.handle_consumer_group_describe(body, version),
            share_group_heartbeat => self.handle_share_group_heartbeat(body, version),
            share_fetch => self.handle_share_fetch(body, version),
            share_acknowledge => self.handle_share_acknowledge(body, version),
            initialize_share_group_state => self.handle_initialize_share_group_state(body, version),
            read_share_group_state => self.handle_read_share_group_state(body, version),
            write_share_group_state => self.handle_write_share_group_state(body, version),
            delete_share_group_state => self.handle_delete_share_group_state(body, version),
            _ => Err(format!("unsupported api key: {:?}", api_key)),
        }
    }
    pub fn finalize_response(
        &self,
        api_key: crate::infra::protocol::kafka::ApiKey,
        version: i16,
        correlation_id: i32,
        response_body: Vec<u8>,
    ) -> Vec<u8> {
        if crate::infra::protocol::kafka::request::is_flexible_version(api_key, version) {
            crate::infra::protocol::kafka::response::build_flexible_response(
                correlation_id,
                response_body,
            )
        } else {
            crate::infra::protocol::kafka::response::build_response(correlation_id, response_body)
        }
    }
    pub fn handle_frame(
        &mut self,
        frame: crate::infra::protocol::kafka::Frame,
    ) -> Result<crate::infra::protocol::kafka::Frame, String> {
        let api_key = match &frame.header {
            crate::infra::protocol::kafka::FrameHeader::Framerequestheader(h) => h.api_key,
            crate::infra::protocol::kafka::FrameHeader::Frameresponseheader(_) => {
                return Err("cannot handle response frame as request".to_string())
            }
        };
        let version = match &frame.header {
            crate::infra::protocol::kafka::FrameHeader::Framerequestheader(h) => h.api_version,
            _ => 0,
        };
        let corr = frame.header.correlation_id();
        let body = self.process_body(frame.body, api_key, version)?;
        Ok(crate::infra::protocol::kafka::frame::frame_response(
            corr, api_key, version, body,
        ))
    }
    pub fn process_body(
        &mut self,
        body: crate::infra::protocol::kafka::Body,
        _api_key: crate::infra::protocol::kafka::ApiKey,
        _version: i16,
    ) -> Result<crate::infra::protocol::kafka::Body, String> {
        Ok(body)
    }
    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics.get_summary()
    }
    pub fn get_metrics(&mut self) -> Box<dyn crate::service::port::ProtocolMetricsPort> {
        self.metrics.get_metrics()
    }
    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }
}

pub struct Handler {
    pub broker_id: i32,
    pub host: String,
    pub broker_port: i32,
    pub cluster_id: String,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub offset_manager: Box<dyn crate::service::port::OffsetManagerPort>,
    pub broker_registry: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    pub partition_assigner: Option<Box<dyn crate::service::port::PartitionAssignerPort>>,
    pub auth_manager: Option<Box<dyn crate::service::port::AuthManager>>,
    pub acl_manager: Option<Box<dyn crate::service::port::AclManager>>,
    pub txn_coordinator: Option<Box<dyn crate::service::port::TransactionCoordinatorPort>>,
    pub share_group_coordinator: Option<Box<dyn crate::service::port::ShareGroupCoordinatorPort>>,
    pub schema_registry: Option<Box<dyn crate::service::port::SchemaRegistryPort>>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
    pub metrics: Box<dyn crate::service::port::ProtocolMetricsPort>,
    pub compression_service: Box<dyn crate::service::port::CompressionPort>,
    pub audit_logger: Option<Box<dyn crate::service::port::AuditLoggerPort>>,
    pub negotiated_mechanism: Option<crate::domain::SaslMechanism>,
}

pub struct HandlerConfig {
    pub broker_id: i32,
    pub host: String,
    pub broker_port: i32,
    pub cluster_id: String,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub auth_manager: Option<Box<dyn crate::service::port::AuthManager>>,
    pub acl_manager: Option<Box<dyn crate::service::port::AclManager>>,
    pub txn_coordinator: Option<Box<dyn crate::service::port::TransactionCoordinatorPort>>,
    pub share_coordinator: Option<Box<dyn crate::service::port::ShareGroupCoordinatorPort>>,
    pub compression_service: Box<dyn crate::service::port::CompressionPort>,
    pub audit_logger: Option<Box<dyn crate::service::port::AuditLoggerPort>>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
    pub metrics: Box<dyn crate::service::port::ProtocolMetricsPort>,
    pub offset_manager: Box<dyn crate::service::port::OffsetManagerPort>,
}

pub fn empty_consumer_assignment() -> Vec<u8> {
    let mut w = new_writer();
    w.write_i16(0);
    w.write_array_len(0);
    w.write_i32(0);
    w.bytes()
}

trait MetricsExt {
    fn get_metrics(&mut self) -> Box<dyn crate::service::port::ProtocolMetricsPort>;
}
impl MetricsExt for Box<dyn crate::service::port::ProtocolMetricsPort> {
    fn get_metrics(&mut self) -> Box<dyn crate::service::port::ProtocolMetricsPort> {
        crate::infra::observability::protocol_metrics::new_protocol_metrics()
    }
}
