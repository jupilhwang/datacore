// Handler construction and storage/compression adapters.

impl StorageSubPorts {
    pub fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        config: crate::domain::TopicConfig,
    ) -> Result<crate::domain::TopicMetadata, String> {
        self.s.create_topic(name, partitions, config)
    }
    pub fn delete_topic(&mut self, name: String) -> Result<(), String> {
        self.s.delete_topic(name)
    }
    pub fn list_topics(&mut self) -> Result<Vec<crate::domain::TopicMetadata>, String> {
        self.s.list_topics()
    }
    pub fn get_topic(&mut self, name: String) -> Result<crate::domain::TopicMetadata, String> {
        self.s.get_topic(name)
    }
    pub fn get_topic_by_id(
        &mut self,
        topic_id: Vec<u8>,
    ) -> Result<crate::domain::TopicMetadata, String> {
        self.s.get_topic_by_id(topic_id)
    }
    pub fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        self.s.add_partitions(name, new_count)
    }
    pub fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        self.s.commit_offsets(group_id, offsets)
    }
    pub fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        self.s.fetch_offsets(group_id, partitions)
    }
}

impl CompressionPortAdapter {
    pub fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        crate::service::port::CompressionPort::compress(&mut *self.inner, data, compression_type)
    }
    pub fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        crate::service::port::CompressionPort::decompress(&mut *self.inner, data, compression_type)
    }
}

pub struct StorageSubPorts {
    pub s: Box<dyn crate::service::port::StoragePort>,
}

pub struct CompressionPortAdapter {
    pub inner: Box<crate::infra::compression::CompressionService>,
}

pub fn new_compression_port_adapter(
    svc: Box<crate::infra::compression::CompressionService>,
) -> Box<CompressionPortAdapter> {
    Box::new(CompressionPortAdapter { inner: svc })
}

struct SimpleOffsetManager {
    offsets: std::collections::HashMap<
        String,
        std::collections::HashMap<(String, isize), (i64, String)>,
    >,
}

impl SimpleOffsetManager {
    fn new() -> Box<Self> {
        Box::new(Self {
            offsets: std::collections::HashMap::new(),
        })
    }
}

impl crate::service::port::OffsetManagerPort for SimpleOffsetManager {
    fn commit_offsets(
        &mut self,
        req: crate::service::port::offset_port::OffsetCommitRequest,
    ) -> Result<crate::service::port::offset_port::OffsetCommitResponse, String> {
        let group = self.offsets.entry(req.group_id).or_default();
        let mut results = Vec::new();
        for o in req.offsets {
            group.insert(
                (o.topic.clone(), o.partition),
                (o.offset, o.metadata.clone()),
            );
            results.push(crate::service::port::OffsetCommitResult {
                topic: o.topic,
                partition: o.partition,
                error_code: 0,
                error_message: String::new(),
            });
        }
        Ok(crate::service::port::offset_port::OffsetCommitResponse { results })
    }
    fn fetch_offsets(
        &mut self,
        req: crate::service::port::offset_port::OffsetFetchRequest,
    ) -> Result<crate::service::port::offset_port::OffsetFetchResponse, String> {
        let group = self.offsets.get(&req.group_id);
        let results = req
            .partitions
            .into_iter()
            .map(|p| {
                let (offset, metadata) = group
                    .and_then(|m| m.get(&(p.topic.clone(), p.partition)).cloned())
                    .unwrap_or((-1, String::new()));
                crate::service::port::offset_port::OffsetFetchResult {
                    topic: p.topic,
                    topic_id: None,
                    partition: p.partition,
                    committed_offset: offset,
                    committed_leader_epoch: -1,
                    metadata,
                    error_code: 0,
                }
            })
            .collect();
        Ok(crate::service::port::offset_port::OffsetFetchResponse {
            results,
            error_code: 0,
        })
    }
}

pub fn new_handler_from_config(
    cfg: crate::infra::protocol::kafka::HandlerConfig,
) -> crate::infra::protocol::kafka::Handler {
    crate::infra::protocol::kafka::Handler {
        broker_id: cfg.broker_id,
        host: cfg.host,
        broker_port: cfg.broker_port,
        cluster_id: cfg.cluster_id,
        storage: cfg.storage,
        offset_manager: cfg.offset_manager,
        broker_registry: None,
        partition_assigner: None,
        auth_manager: cfg.auth_manager,
        acl_manager: cfg.acl_manager,
        txn_coordinator: cfg.txn_coordinator,
        share_group_coordinator: cfg.share_coordinator,
        schema_registry: None,
        logger: cfg.logger,
        metrics: cfg.metrics,
        compression_service: cfg.compression_service,
        audit_logger: cfg.audit_logger,
        negotiated_mechanism: None,
    }
}

pub fn build_default_handler_config(
    broker_id: i32,
    host: String,
    broker_port: i32,
    cluster_id: String,
    storage: Box<dyn crate::service::port::StoragePort>,
    compression_port: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::HandlerConfig {
    crate::infra::protocol::kafka::HandlerConfig {
        broker_id,
        host,
        broker_port,
        cluster_id,
        storage,
        auth_manager: None,
        acl_manager: None,
        txn_coordinator: None,
        share_coordinator: None,
        compression_service: compression_port,
        audit_logger: None,
        logger: crate::service::port::logger_port::new_noop_logger(),
        metrics: crate::infra::observability::protocol_metrics::new_protocol_metrics(),
        offset_manager: SimpleOffsetManager::new(),
    }
}

pub fn new_handler(
    broker_id: i32,
    host: String,
    broker_port: i32,
    cluster_id: String,
    storage: Box<dyn crate::service::port::StoragePort>,
    compression_service: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::Handler {
    new_handler_from_config(build_default_handler_config(
        broker_id,
        host,
        broker_port,
        cluster_id,
        storage,
        compression_service,
    ))
}

pub fn new_handler_with_auth(
    broker_id: i32,
    host: String,
    broker_port: i32,
    cluster_id: String,
    storage: Box<dyn crate::service::port::StoragePort>,
    auth_manager: Box<dyn crate::service::port::AuthManager>,
    compression_service: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::Handler {
    let mut cfg = build_default_handler_config(
        broker_id,
        host,
        broker_port,
        cluster_id,
        storage,
        compression_service,
    );
    cfg.auth_manager = Some(auth_manager);
    new_handler_from_config(cfg)
}

pub fn new_handler_full(
    broker_id: i32,
    host: String,
    broker_port: i32,
    cluster_id: String,
    storage: Box<dyn crate::service::port::StoragePort>,
    auth_manager: Option<Box<dyn crate::service::port::AuthManager>>,
    acl_manager: Option<Box<dyn crate::service::port::AclManager>>,
    txn_coordinator: Option<Box<dyn crate::service::port::TransactionCoordinatorPort>>,
    compression_service: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::Handler {
    let mut cfg = build_default_handler_config(
        broker_id,
        host,
        broker_port,
        cluster_id,
        storage,
        compression_service,
    );
    cfg.auth_manager = auth_manager;
    cfg.acl_manager = acl_manager;
    cfg.txn_coordinator = txn_coordinator;
    new_handler_from_config(cfg)
}

pub fn new_handler_with_share_groups(
    broker_id: i32,
    host: String,
    broker_port: i32,
    cluster_id: String,
    storage: Box<dyn crate::service::port::StoragePort>,
    auth_manager: Option<Box<dyn crate::service::port::AuthManager>>,
    acl_manager: Option<Box<dyn crate::service::port::AclManager>>,
    txn_coordinator: Option<Box<dyn crate::service::port::TransactionCoordinatorPort>>,
    share_coordinator: Box<dyn crate::service::port::ShareGroupCoordinatorPort>,
    compression_service: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::Handler {
    let mut cfg = build_default_handler_config(
        broker_id,
        host,
        broker_port,
        cluster_id,
        storage,
        compression_service,
    );
    cfg.auth_manager = auth_manager;
    cfg.acl_manager = acl_manager;
    cfg.txn_coordinator = txn_coordinator;
    cfg.share_coordinator = Some(share_coordinator);
    new_handler_from_config(cfg)
}

impl crate::service::port::CompressionPort for CompressionPortAdapter {
    fn compress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        CompressionPortAdapter::compress(self, data, compression_type)
    }
    fn decompress(&mut self, data: Vec<u8>, compression_type: i16) -> Result<Vec<u8>, String> {
        CompressionPortAdapter::decompress(self, data, compression_type)
    }
}
