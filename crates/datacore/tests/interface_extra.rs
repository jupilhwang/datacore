use datacore::domain::*;
use datacore::infra::gateway::*;
use datacore::infra::protocol::http::*;
use datacore::infra::storage::plugins::memory::*;
use datacore::interface::server::*;
use std::collections::HashMap;

fn cfg() -> ServerConfig {
    ServerConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        broker_id: 1,
        cluster_id: "c".to_string(),
        max_connections: 10,
        max_connections_per_ip: 5,
        idle_timeout_ms: 60000,
        request_timeout_ms: 5000,
        max_request_size: 1048576,
        max_pending_requests: 10,
        shutdown_timeout_ms: 1000,
        max_concurrent_handlers: 4,
        handler_acquire_timeout: 1000,
        use_io_uring: false,
        io_uring_queue_depth: 128,
        io_uring_sqpoll: false,
        numa_enabled: false,
        numa_bind_workers: false,
        tcp_nodelay: true,
        tcp_send_buf_size: 0,
        tcp_recv_buf_size: 0,
    }
}

#[test]
fn test_server_components() {
    let mut conn_mgr = new_connection_manager(cfg());
    assert_eq!(conn_mgr.active_count(), 0);
    assert_eq!(extract_ip("127.0.0.1:9092".to_string()), "127.0.0.1");
    assert_eq!(extract_ip("[::1]:9092".to_string()), "::1");
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = std::net::TcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    let conn = conn_mgr.accept(server).unwrap();
    assert!(conn.is_authenticated() == false);
    assert!(conn.requires_auth(true));
    assert_eq!(conn_mgr.active_count(), 1);
    conn_mgr.update_client_info(
        conn.fd,
        "client-1".to_string(),
        "sw".to_string(),
        "1.0".to_string(),
    );
    let stored = conn_mgr.get_connection(conn.fd).unwrap();
    assert_eq!(stored.client_id, "client-1");
    let metrics = conn_mgr.get_metrics();
    assert_eq!(metrics.total_connections, 1);
    conn_mgr.close(conn.fd);
    assert_eq!(conn_mgr.active_count(), 0);
    drop(client);

    let mut pipeline = new_pipeline(2);
    assert!(pipeline.enqueue(1, 3, 0, vec![1, 2]).is_ok());
    assert!(pipeline.enqueue(2, 3, 0, vec![3]).is_ok());
    assert!(pipeline.enqueue(3, 3, 0, vec![]).is_err());
    assert_eq!(pipeline.pending_count(), 2);
    pipeline.complete(1, vec![9, 9]).unwrap();
    let ready = pipeline.get_ready_responses();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0].response_data, vec![9, 9]);
    pipeline.complete_with_error(2, "boom".to_string()).unwrap();
    assert_eq!(pipeline.get_ready_responses().len(), 1);
    assert_eq!(pipeline.get_stats().total_enqueued, 2);
    assert!(!pipeline.has_timed_out(60000));
    assert!(pipeline.peek_first().is_none());

    let mut rl = new_rate_limiter(RateLimiterConfig {
        max_requests_per_second: 2,
        max_bytes_per_second: 100,
        per_ip_max_requests_per_second: 2,
        per_ip_max_connections: 5,
        burst_multiplier: 1.0,
        window_size_ms: 1000,
    });
    assert!(rl.allow_request("1.1.1.1".to_string()));
    assert!(rl.allow_request_with_bytes("1.1.1.1".to_string(), 10));
    assert!(rl.get_stats().total_requests >= 2);
    assert_eq!(rl.cleanup_stale_buckets(60000), 0);

    let mut pool = new_worker_pool(WorkerPoolConfig {
        max_workers: 2,
        queue_size: 10,
        acquire_timeout: 100,
        metrics_interval: 1000,
        numa_aware: false,
        numa_bind_workers: false,
    });
    assert!(pool.try_acquire());
    assert!(pool.try_acquire());
    assert!(!pool.try_acquire());
    assert_eq!(pool.active_count(), 2);
    pool.release();
    assert_eq!(pool.available_slots(), 1);
    let mut guard = new_worker_guard(WorkerPool {
        config: WorkerPoolConfig {
            max_workers: 1,
            queue_size: 1,
            acquire_timeout: 1,
            metrics_interval: 1,
            numa_aware: false,
            numa_bind_workers: false,
        },
        semaphore: std::sync::mpsc::channel().0,
        metrics: WorkerPoolMetrics::default(),
        metrics_lock: std::sync::Mutex::new(()),
        running: true,
        numa_node_count: 1,
        next_numa_node: 0,
    });
    guard.release();
    assert!(guard.released);
    pool.shutdown();
    assert!(!pool.is_running());

    assert_eq!(format_bytes(2048), "2.00 KB");
    assert_eq!(build_throttle_response(7), vec![0, 0, 0, 7, 0, 0, 3, 232]);
    let mut server = new_server(cfg(), Box::new(NoopHandler {}));
    assert!(!server.is_running());
    assert_eq!(
        server
            .parse_request_header(vec![0, 3, 0, 0, 0, 0, 0, 1])
            .unwrap()
            .correlation_id,
        1
    );
    assert!(server.parse_request_header(vec![0]).is_none());
    server.stop();
    let mut uring = new_io_uring_tcp_server(cfg(), Box::new(NoopHandler {}));
    assert!(!is_io_uring_available());
    assert_eq!(get_recommended_server_mode(), "tcp");
    uring.handle_io_uring_accept(5);
    assert_eq!(uring.get_metrics().active_connections, 1);
    uring.handle_io_uring_close(5);
    assert!(!uring.is_running());
    uring.stop();
}

#[test]
fn test_http_helpers_and_gateway() {
    let accept = generate_accept_key("dGhlIHNhbXBsZSBub25jZQ==".to_string());
    assert_eq!(accept, "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    assert_eq!(websocket_opcode_from_u8(1).unwrap(), WebSocketOpcode::text);
    assert!(websocket_opcode_from_u8(99).is_err());
    let msg = parse_ws_message(
        r#"{"action":"subscribe","topic":"t","partition":0,"offset":"earliest"}"#.to_string(),
    )
    .unwrap();
    assert_eq!(msg.topic, "t");
    assert!(parse_ws_message("not json".to_string()).is_err());
    let req = parse_sse_request(
        "/sse/t".to_string(),
        HashMap::from([("offset".to_string(), "earliest".to_string())]),
        HashMap::from([("user-agent".to_string(), "test".to_string())]),
        "127.0.0.1".to_string(),
    )
    .unwrap();
    assert_eq!(req.topic, "t");
    assert_eq!(req.offset_str, "earliest");
    assert_eq!(
        resolve_cors_origin(vec!["*".to_string()], "http://x".to_string()),
        Some("*".to_string())
    );
    assert_eq!(resolve_cors_origin(vec![], "http://x".to_string()), None);
    let sse_service =
        datacore::service::streaming::new_sse_service(new_memory_adapter(), default_sse_config());
    let mut handler = new_sse_handler(sse_service, new_memory_adapter(), default_sse_config());
    let req = parse_sse_request(
        "/sse/t".to_string(),
        HashMap::new(),
        HashMap::new(),
        "127.0.0.1".to_string(),
    )
    .unwrap();
    let (status, headers, streaming) = handler.handle_sse_request(req).unwrap();
    assert_eq!(status, 200);
    assert_eq!(streaming, true);
    assert!(headers.contains_key("Content-Type"));
    assert_eq!(handler.get_connections().len(), 1);
    let conn_id = handler.get_connections()[0].id.clone();
    assert!(handler.unregister_connection(conn_id).is_ok());
    let ws_service = datacore::service::streaming::new_websocket_service(
        new_memory_adapter(),
        default_ws_config(),
    );
    let mut ws_handler =
        new_websocket_handler(ws_service, new_memory_adapter(), default_ws_config());
    assert_eq!(ws_handler.get_connections().len(), 0);

    let mut adapter = new_gateway_adapter(new_memory_adapter());
    adapter
        .storage
        .create_topic(
            "gt".to_string(),
            1,
            TopicConfig {
                retention_ms: 1,
                retention_bytes: -1,
                segment_bytes: 1024,
                cleanup_policy: "delete".to_string(),
                min_insync_replicas: 1,
                max_message_bytes: 1024,
                compression_type: "none".to_string(),
            },
        )
        .unwrap();
    let produce = adapter.handle_request(GatewayRequest {
        protocol: ProtocolType::grpc,
        action: GatewayAction::produce,
        topic: "gt".to_string(),
        partition: Some(0),
        offset: None,
        group_id: None,
        client_id: "c".to_string(),
        records: vec![GatewayRecord {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            headers: HashMap::new(),
            timestamp: 1,
        }],
        max_records: 0,
        max_bytes: 0,
    });
    assert_eq!(produce.error_code, 0);
    assert_eq!(produce.base_offset, 0);
    let consume = adapter.handle_request(GatewayRequest {
        protocol: ProtocolType::grpc,
        action: GatewayAction::consume,
        topic: "gt".to_string(),
        partition: Some(0),
        offset: Some(0),
        group_id: None,
        client_id: "c".to_string(),
        records: vec![],
        max_records: 10,
        max_bytes: 1024,
    });
    assert_eq!(consume.records.len(), 1);
    assert_eq!(consume.next_offset, 1);
    let commit = adapter.handle_request(GatewayRequest {
        protocol: ProtocolType::grpc,
        action: GatewayAction::commit,
        topic: "gt".to_string(),
        partition: Some(0),
        offset: Some(1),
        group_id: Some("g".to_string()),
        client_id: "c".to_string(),
        records: vec![],
        max_records: 0,
        max_bytes: 0,
    });
    assert_eq!(commit.error_code, 0);
    assert_eq!(ProtocolType::sse.str(), "sse");
    assert_eq!(GatewayAction::commit.str(), "commit");
}
