// Broker startup helper constructors.

pub fn init_broker_logging(
    conf: crate::config::Config,
) -> Box<crate::infra::observability::Logger> {
    let mut cfg = crate::infra::observability::LoggerConfig::default();
    if !conf.observability.logging.level.is_empty() {
        cfg.level = match conf.observability.logging.level.to_lowercase().as_str() {
            "debug" => crate::infra::observability::LogLevel::debug,
            "warn" => crate::infra::observability::LogLevel::warn,
            "error" => crate::infra::observability::LogLevel::error,
            "trace" => crate::infra::observability::LogLevel::trace,
            _ => crate::infra::observability::LogLevel::info,
        };
    }
    cfg.otlp_endpoint = conf.observability.otel.otlp_endpoint.clone();
    cfg.instance_id = conf.observability.otel.instance_id.clone();
    crate::infra::observability::new_logger(cfg)
}

pub fn init_protocol_services(
    conf: crate::config::Config,
    storage: Box<dyn crate::service::port::StoragePort>,
    logger: crate::infra::observability::Logger,
) -> crate::infra::protocol::kafka::Handler {
    let compression = crate::infra::compression::new_compression_service(
        crate::infra::compression::CompressionConfig::default(),
    )
    .unwrap_or_else(|_| {
        crate::infra::compression::new_compression_service(
            crate::infra::compression::CompressionConfig::default(),
        )
        .expect("default compression config must be valid")
    });
    crate::startup::init_protocol_handler(conf, storage, compression)
}

pub fn start_rest_api_server(
    conf: crate::config::Config,
    storage: Box<dyn crate::service::port::StoragePort>,
    _logger: crate::infra::observability::Logger,
) {
    if !conf.rest.enabled {
        return;
    }
    let mut rest_config = crate::interface::rest::default_rest_config();
    rest_config.host = conf.rest.host.clone();
    rest_config.port = conf.rest.port;
    rest_config.max_connections = conf.rest.max_connections;
    rest_config.static_dir = conf.rest.static_dir.clone();
    rest_config.sse_config.heartbeat_interval_ms = conf.rest.sse_heartbeat_interval_ms;
    rest_config.sse_config.connection_timeout_ms = conf.rest.sse_connection_timeout_ms;
    rest_config.ws_config.max_message_size = conf.rest.ws_max_message_size;
    rest_config.ws_config.ping_interval_ms = conf.rest.ws_ping_interval_ms;
    let sse = create_sse_handler(
        crate::infra::storage::plugins::memory::new_memory_adapter(),
        rest_config.sse_config.clone(),
    );
    let ws = create_ws_handler(
        crate::infra::storage::plugins::memory::new_memory_adapter(),
        rest_config.ws_config.clone(),
    );
    let mut server = crate::interface::rest::new_rest_server(rest_config, storage, sse, ws);
    server.start_background();
}

pub fn create_tcp_server(
    conf: crate::config::Config,
    protocol_handler: crate::infra::protocol::kafka::Handler,
    _logger: crate::infra::observability::Logger,
) -> Box<crate::interface::server::Server> {
    let config = crate::interface::server::ServerConfig {
        host: conf.broker.host.clone(),
        port: conf.broker.port,
        broker_id: conf.broker.broker_id,
        cluster_id: conf.broker.cluster_id.clone(),
        max_connections: conf.broker.max_connections,
        max_connections_per_ip: 0,
        idle_timeout_ms: conf.broker.idle_timeout_ms,
        request_timeout_ms: conf.broker.request_timeout_ms,
        max_request_size: conf.broker.max_request_size,
        max_pending_requests: 1000,
        shutdown_timeout_ms: 5000,
        max_concurrent_handlers: 16,
        handler_acquire_timeout: 5000,
        use_io_uring: false,
        io_uring_queue_depth: 256,
        io_uring_sqpoll: false,
        numa_enabled: false,
        numa_bind_workers: false,
        tcp_nodelay: true,
        tcp_send_buf_size: 0,
        tcp_recv_buf_size: 0,
    };
    let handler = Box::new(TcpProtocolAdapter {
        handler: protocol_handler,
    });
    crate::interface::server::new_server(config, handler)
}

struct TcpProtocolAdapter {
    handler: crate::infra::protocol::kafka::Handler,
}

impl crate::interface::server::RequestHandler for TcpProtocolAdapter {
    fn handle_request(
        &mut self,
        data: Vec<u8>,
        conn: Option<Box<dyn crate::domain::AuthConnection>>,
    ) -> Result<Vec<u8>, String> {
        self.handler.handle_request(data, conn)
    }
}

pub fn create_sse_handler(
    storage: Box<dyn crate::service::port::StoragePort>,
    sse_config: crate::domain::SSEConfig,
) -> Box<crate::infra::protocol::http::SSEHandler> {
    let service = crate::service::streaming::new_sse_service(
        crate::infra::storage::plugins::memory::new_memory_adapter(),
        sse_config.clone(),
    );
    crate::infra::protocol::http::new_sse_handler(service, storage, sse_config)
}

pub fn create_ws_handler(
    storage: Box<dyn crate::service::port::StoragePort>,
    ws_config: crate::domain::WebSocketConfig,
) -> Box<crate::infra::protocol::http::WebSocketHandler> {
    let service = crate::service::streaming::new_websocket_service(
        crate::infra::storage::plugins::memory::new_memory_adapter(),
        ws_config.clone(),
    );
    crate::infra::protocol::http::new_websocket_handler(service, storage, ws_config)
}
