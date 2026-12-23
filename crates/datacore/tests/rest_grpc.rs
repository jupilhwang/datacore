use datacore::domain::*;
use datacore::infra::protocol::grpc::*;
use datacore::interface::grpc::*;
use datacore::interface::rest::*;
use datacore::service::port::*;
use datacore::service::schema::registry::*;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct MemStorage {
    topics: HashMap<String, TopicMetadata>,
    records: HashMap<(String, isize), Vec<Record>>,
    offsets: HashMap<String, Vec<PartitionOffset>>,
}

impl MemStorage {
    fn with_topic() -> Self {
        let mut s = Self::default();
        s.topics.insert(
            "t".to_string(),
            TopicMetadata {
                name: "t".to_string(),
                topic_id: b"t".to_vec(),
                partition_count: 2,
                config: HashMap::new(),
                is_internal: false,
            },
        );
        s
    }
}

impl TopicStoragePort for MemStorage {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        _config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        let m = TopicMetadata {
            name: name.clone(),
            topic_id: name.as_bytes().to_vec(),
            partition_count: partitions,
            config: HashMap::new(),
            is_internal: false,
        };
        self.topics.insert(name, m.clone());
        Ok(m)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        self.topics.remove(&name);
        Ok(())
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        Ok(self.topics.values().cloned().collect())
    }
    fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        self.topics
            .get(&name)
            .cloned()
            .ok_or_else(|| "topic not found".to_string())
    }
    fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        self.topics
            .values()
            .find(|t| t.topic_id == topic_id)
            .cloned()
            .ok_or_else(|| "topic not found".to_string())
    }
    fn add_partitions(&mut self, name: String, n: isize) -> Result<(), String> {
        if let Some(t) = self.topics.get_mut(&name) {
            t.partition_count = n;
            Ok(())
        } else {
            Err("not found".to_string())
        }
    }
}
impl RecordStoragePort for MemStorage {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        _acks: i16,
    ) -> Result<AppendResult, String> {
        let e = self.records.entry((topic, partition)).or_default();
        let base = e.len() as i64;
        let count = records.len() as isize;
        e.extend(records);
        Ok(AppendResult {
            base_offset: base,
            log_append_time: 0,
            log_start_offset: 0,
            record_count: count,
        })
    }
    fn fetch(
        &mut self,
        topic: String,
        partition: isize,
        offset: i64,
        _max: isize,
    ) -> Result<FetchResult, String> {
        let e = self
            .records
            .get(&(topic, partition))
            .cloned()
            .unwrap_or_default();
        let hwm = e.len() as i64;
        let start = offset.max(0) as usize;
        let records: Vec<Record> = e.into_iter().skip(start).collect();
        Ok(FetchResult {
            records,
            first_offset: start as i64,
            high_watermark: hwm,
            last_stable_offset: hwm,
            log_start_offset: 0,
        })
    }
    fn delete_records(&mut self, _t: String, _p: isize, _o: i64) -> Result<(), String> {
        Ok(())
    }
    fn get_partition_info(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<PartitionInfo, String> {
        let len = self
            .records
            .get(&(topic.clone(), partition))
            .map(|v| v.len() as i64)
            .unwrap_or(0);
        Ok(PartitionInfo {
            topic,
            partition,
            earliest_offset: 0,
            latest_offset: len,
            high_watermark: len,
        })
    }
}
impl GroupStoragePort for MemStorage {
    fn save_group(&mut self, _g: ConsumerGroup) -> Result<(), String> {
        Ok(())
    }
    fn load_group(&mut self, _id: String) -> Result<ConsumerGroup, String> {
        Err("not found".to_string())
    }
    fn delete_group(&mut self, _id: String) -> Result<(), String> {
        Ok(())
    }
    fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        Ok(Vec::new())
    }
}
impl OffsetStoragePort for MemStorage {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        self.offsets.insert(group_id, offsets);
        Ok(())
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<datacore::domain::OffsetFetchResult>, String> {
        let stored = self.offsets.get(&group_id).cloned().unwrap_or_default();
        Ok(partitions
            .into_iter()
            .map(|p| {
                let off = stored
                    .iter()
                    .find(|o| o.topic == p.topic && o.partition == p.partition)
                    .map(|o| o.offset)
                    .unwrap_or(-1);
                datacore::domain::OffsetFetchResult {
                    topic: p.topic,
                    partition: p.partition,
                    offset: off,
                    metadata: String::new(),
                    error_code: 0,
                }
            })
            .collect())
    }
}
impl SharePartitionPort for MemStorage {
    fn save_share_partition_state(&mut self, _s: SharePartitionState) -> Result<(), String> {
        Ok(())
    }
    fn load_share_partition_state(
        &mut self,
        _g: String,
        _t: String,
        _p: i32,
    ) -> Option<SharePartitionState> {
        None
    }
    fn delete_share_partition_state(
        &mut self,
        _g: String,
        _t: String,
        _p: i32,
    ) -> Result<(), String> {
        Ok(())
    }
    fn load_all_share_partition_states(&mut self, _g: String) -> Vec<SharePartitionState> {
        Vec::new()
    }
}
impl StorageHealthPort for MemStorage {
    fn health_check(&mut self) -> Result<HealthStatus, String> {
        Ok(HealthStatus::healthy)
    }
    fn get_storage_capability(&mut self) -> StorageCapability {
        StorageCapability {
            name: "memory".to_string(),
            supports_multi_broker: false,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: false,
            is_distributed: false,
        }
    }
    fn get_cluster_metadata_port(&mut self) -> Option<Box<dyn ClusterMetadataPort>> {
        None
    }
}
impl StoragePort for MemStorage {}

#[test]
fn test_schema_api() {
    let registry = new_registry(
        Box::new(MemStorage::with_topic()),
        RegistryConfig {
            default_compatibility: CompatibilityLevel::backward,
            auto_register: false,
            normalize_schemas: false,
        },
    );
    let mut api = new_schema_api(registry);
    let body = r#"{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}","schemaType":"AVRO"}"#;
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/subjects/user-value/versions".to_string(),
        body.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("\"id\":1"));
    let (status, resp) =
        api.handle_request("GET".to_string(), "/subjects".to_string(), String::new());
    assert_eq!(status, 200);
    assert!(resp.contains("user-value"));
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/subjects/user-value/versions".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert_eq!(resp, "[1]");
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/subjects/user-value/versions/1".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("AVRO"));
    let (status, _) = api.handle_request(
        "GET".to_string(),
        "/subjects/user-value/versions/1/schema".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/schemas/ids/1".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("schema"));
    let (status, resp) =
        api.handle_request("GET".to_string(), "/config".to_string(), String::new());
    assert_eq!(status, 200);
    assert!(resp.contains("BACKWARD"));
    let (status, _) = api.handle_request(
        "PUT".to_string(),
        "/config".to_string(),
        r#"{"compatibility":"FULL"}"#.to_string(),
    );
    assert_eq!(status, 200);
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/config/user-value".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("FULL"));
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/compatibility/subjects/user-value/versions/latest".to_string(),
        body.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("is_compatible"));
    let (status, _) = api.handle_request(
        "DELETE".to_string(),
        "/subjects/user-value".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    let (status, _) = api.handle_request(
        "GET".to_string(),
        "/subjects/missing/versions".to_string(),
        String::new(),
    );
    assert_eq!(status, 404);
    let (status, _) = api.handle_request("GET".to_string(), "/bogus".to_string(), String::new());
    assert_eq!(status, 404);
}

#[derive(Default)]
struct MockIceberg {
    namespaces: Vec<Vec<String>>,
    tables: HashMap<(Vec<String>, String), IcebergMetadata>,
    metadata_by_loc: HashMap<String, IcebergMetadata>,
}

impl IcebergCatalog for MockIceberg {
    fn create_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        schema: IcebergSchema,
        spec: IcebergPartitionSpec,
        location: String,
    ) -> Result<IcebergMetadata, String> {
        let now = 1000;
        let meta = IcebergMetadata {
            format_version: 2,
            table_uuid: generate_table_uuid(format!(
                "{}.{}",
                identifier.namespace.join("."),
                identifier.name
            )),
            location: location.clone(),
            last_updated_ms: now,
            schemas: vec![schema.clone()],
            current_schema_id: schema.schema_id,
            partition_specs: vec![spec.clone()],
            default_spec_id: spec.spec_id,
            snapshots: Vec::new(),
            current_snapshot_id: -1,
            properties: HashMap::new(),
        };
        self.metadata_by_loc.insert(location, meta.clone());
        self.tables
            .insert((identifier.namespace, identifier.name), meta.clone());
        Ok(meta)
    }
    fn load_table(
        &mut self,
        identifier: IcebergTableIdentifier,
    ) -> Result<IcebergMetadata, String> {
        self.tables
            .get(&(identifier.namespace, identifier.name))
            .cloned()
            .ok_or_else(|| "table not found".to_string())
    }
    fn load_metadata_at(&mut self, loc: String) -> Result<IcebergMetadata, String> {
        self.metadata_by_loc
            .get(&loc)
            .cloned()
            .ok_or_else(|| "metadata not found".to_string())
    }
    fn update_table(
        &mut self,
        identifier: IcebergTableIdentifier,
        metadata: IcebergMetadata,
    ) -> Result<(), String> {
        self.tables
            .insert((identifier.namespace, identifier.name), metadata);
        Ok(())
    }
    fn drop_table(&mut self, identifier: IcebergTableIdentifier) -> Result<(), String> {
        self.tables.remove(&(identifier.namespace, identifier.name));
        Ok(())
    }
    fn list_tables(
        &mut self,
        namespace: Vec<String>,
    ) -> Result<Vec<IcebergTableIdentifier>, String> {
        Ok(self
            .tables
            .keys()
            .filter(|(ns, _)| ns == &namespace)
            .map(|(ns, name)| IcebergTableIdentifier {
                namespace: ns.clone(),
                name: name.clone(),
            })
            .collect())
    }
    fn namespace_exists(&mut self, namespace: Vec<String>) -> bool {
        self.namespaces.contains(&namespace)
    }
    fn create_namespace(&mut self, namespace: Vec<String>) -> Result<(), String> {
        if self.namespaces.contains(&namespace) {
            return Err("namespace already exists".to_string());
        }
        self.namespaces.push(namespace);
        Ok(())
    }
}

#[test]
fn test_iceberg_catalog_api() {
    let mut catalog = MockIceberg::default();
    catalog.namespaces.push(vec!["db".to_string()]);
    let mut api = new_iceberg_catalog_api(Box::new(catalog), "s3://warehouse".to_string(), 2);
    let (status, resp) =
        api.handle_request("GET".to_string(), "/v1/config".to_string(), String::new());
    assert_eq!(status, 200);
    assert!(resp.contains("s3://warehouse"));
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/v1/namespaces".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("namespaces"));
    let (status, _) = api.handle_request(
        "GET".to_string(),
        "/v1/namespaces/db".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/v1/namespaces/db/properties".to_string(),
        r#"{"updates":{"k":"v"},"removals":["x"]}"#.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("updated"));
    let create_body = r#"{"name":"events","location":"s3://warehouse/db/events","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]},"partition-spec":{"spec-id":0,"fields":[]}}"#;
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/v1/namespaces/db/tables".to_string(),
        create_body.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("metadata-location"));
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/v1/namespaces/db/tables".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("events"));
    let (status, resp) = api.handle_request(
        "GET".to_string(),
        "/v1/namespaces/db/tables/events".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("table-uuid"));
    let commit_body = r#"{"requirements":[],"updates":[{"action":"set-properties","updates":{"owner":"data"}},{"action":"add-snapshot","snapshot":{"snapshot-id":10,"timestamp-ms":2000,"manifest-list":"s3://m","schema-id":0}}]}"#;
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/v1/namespaces/db/tables/events".to_string(),
        commit_body.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("\"snapshot-id\":10"));
    let tx_body = r#"{"table-changes":[{"identifier":{"namespace":["db"],"name":"events"},"requirements":[],"updates":[{"action":"set-properties","updates":{"tx":"1"}}]}]}"#;
    let (status, resp) = api.handle_request(
        "POST".to_string(),
        "/v1/transactions/commit".to_string(),
        tx_body.to_string(),
    );
    assert_eq!(status, 200);
    assert!(resp.contains("committed_changes"));
    let (status, _) = api.handle_request(
        "DELETE".to_string(),
        "/v1/namespaces/db/tables/events".to_string(),
        String::new(),
    );
    assert_eq!(status, 200);
    let (status, _) = api.handle_request(
        "GET".to_string(),
        "/v1/namespaces/db/tables/events".to_string(),
        String::new(),
    );
    assert_eq!(status, 404);
    let (status, _) = api.handle_request(
        "POST".to_string(),
        "/v1/namespaces".to_string(),
        r#"{"namespace":["newdb"],"properties":{}}"#.to_string(),
    );
    assert_eq!(status, 200);
    let err = api.error_response(404, "missing".to_string());
    assert_eq!(err.0, 404);
    assert!(err.1.contains("NoSuchTableException"));
    let cfg = new_catalog_config("s3://w".to_string(), 2);
    assert!(cfg.to_json().contains("s3://w"));
    assert!(iceberg_error(400, "bad".to_string())
        .to_json()
        .contains("BadRequestException"));
}

struct MockSseHandler {
    events: Arc<Mutex<Vec<String>>>,
}
impl SSEHandlerPort for MockSseHandler {
    fn handle_sse_request(
        &mut self,
        _request: serde_json::Value,
        _q: HashMap<String, String>,
        _b: bool,
    ) {
        self.events.lock().unwrap().push("request".to_string());
    }
    fn start_streaming(
        &mut self,
        conn_id: String,
        _writer: datacore::infra::protocol::http::SSEResponseWriter,
    ) {
        self.events
            .lock()
            .unwrap()
            .push(format!("start:{}", conn_id));
    }
    fn get_stats(&mut self) -> StreamingStats {
        StreamingStats::default()
    }
    fn unregister_connection(&mut self, _id: String) -> Result<(), String> {
        Ok(())
    }
}
struct MockWsHandler {
    events: Arc<Mutex<Vec<String>>>,
}
impl WebSocketHandlerPort for MockWsHandler {
    fn handle_upgrade(
        &mut self,
        _conn: TcpStream,
        _h: HashMap<String, String>,
        _ip: String,
    ) -> Result<String, String> {
        self.events.lock().unwrap().push("upgrade".to_string());
        Ok("ws-1".to_string())
    }
    fn start_connection(&mut self, id: String, _conn: TcpStream) {
        self.events.lock().unwrap().push(format!("start:{}", id));
    }
    fn get_stats(&mut self) -> WebSocketServiceStats {
        WebSocketServiceStats::default()
    }
}

#[test]
fn test_rest_server_http() {
    let sse_events = Arc::new(Mutex::new(Vec::new()));
    let ws_events = Arc::new(Mutex::new(Vec::new()));
    let mut server = new_rest_server(
        default_rest_config(),
        Box::new(MemStorage::with_topic()),
        Box::new(MockSseHandler {
            events: sse_events.clone(),
        }),
        Box::new(MockWsHandler {
            events: ws_events.clone(),
        }),
    );
    assert_eq!(default_rest_config().port, 8080);
    let q = parse_query_string("a=1&b=hello+world&c=%2F".to_string());
    assert_eq!(q["a"], "1");
    assert_eq!(q["b"], "hello world");
    assert_eq!(q["c"], "/");
    assert_eq!(
        server
            .get_content_length(HashMap::from([(
                "Content-Length".to_string(),
                "42".to_string()
            )]))
            .unwrap(),
        42
    );
    assert!(server
        .get_content_length(HashMap::from([(
            "content-length".to_string(),
            "99999999".to_string()
        )]))
        .is_err());
    assert_eq!(
        get_content_type("x.html".to_string()),
        "text/html; charset=utf-8"
    );
    assert!(is_valid_topic_name("valid-topic_1".to_string()));
    assert!(!is_valid_topic_name("..".to_string()));
    server.start_background();
    assert!(server.running && server.ready);
    server.stop();
    assert!(!server.running && !server.ready);

    // Exercise HTTP over a real loopback socket (single-threaded).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).unwrap();
    let (conn, _) = listener.accept().unwrap();
    client
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    server.handle_connection(conn);
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    assert!(response.contains("200 OK"));
    assert!(response.contains("healthy"));

    // Topic API over a socket pair.
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let mut server2 = new_rest_server(
        default_rest_config(),
        Box::new(MemStorage::with_topic()),
        Box::new(MockSseHandler { events: sse_events }),
        Box::new(MockWsHandler { events: ws_events }),
    );
    let mut client2 = TcpStream::connect(addr2).unwrap();
    let (conn2, _) = listener2.accept().unwrap();
    client2
        .write_all(b"GET /api/topics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    server2.handle_connection(conn2);
    let mut resp2 = String::new();
    client2.read_to_string(&mut resp2).unwrap();
    assert!(resp2.contains("200 OK"));
    assert!(resp2.contains("\"t\""));
}

#[test]
fn test_grpc_handler_and_server() {
    let storage = MemStorage::with_topic();
    let service =
        datacore::service::streaming::new_grpc_service(Box::new(storage), default_grpc_config());
    let mut handler = new_grpc_handler(
        service,
        Box::new(MemStorage::with_topic()),
        default_grpc_config(),
    );
    let conn = new_grpc_connection("127.0.0.1".to_string(), GrpcStreamType::bidirectional);
    let conn_id = handler.grpc_service.register_connection(conn).unwrap();
    let mut w = datacore::infra::protocol::kafka::codec::new_writer();
    w.write_i8(0);
    w.write_string("t".to_string());
    w.write_i32(1);
    w.write_i32(1);
    w.write_bytes(b"k".to_vec());
    w.write_bytes(b"v".to_vec());
    w.write_i64(1);
    w.write_i32(0);
    let frame = GrpcFrame {
        compressed: false,
        length: w.bytes().len() as u32,
        data: w.bytes(),
    };
    let resp = handler.handle_frame(conn_id.clone(), frame);
    assert!(resp.produce.is_some());
    assert_eq!(resp.produce.unwrap().record_count, 1);
    let mut cw = datacore::infra::protocol::kafka::codec::new_writer();
    cw.write_i8(1);
    cw.write_string("t".to_string());
    cw.write_i32(0);
    cw.write_i64(0);
    cw.write_i32(10);
    cw.write_i32(1024);
    cw.write_nullable_string(None);
    let consume = handler.parse_stream_request(cw.bytes()).unwrap();
    assert!(consume.consume.is_some());
    let mut cmw = datacore::infra::protocol::kafka::codec::new_writer();
    cmw.write_i8(2);
    cmw.write_string("g".to_string());
    cmw.write_i32(1);
    cmw.write_string("t".to_string());
    cmw.write_i32(0);
    cmw.write_i64(5);
    cmw.write_string("meta".to_string());
    let commit = handler.parse_stream_request(cmw.bytes()).unwrap();
    assert_eq!(commit.commit.unwrap().offsets.len(), 1);
    let mut aw = datacore::infra::protocol::kafka::codec::new_writer();
    aw.write_i8(3);
    aw.write_string("t".to_string());
    aw.write_i32(0);
    aw.write_i64(7);
    let ack = handler.parse_stream_request(aw.bytes()).unwrap();
    assert_eq!(ack.ack.unwrap().offset, 7);
    let ping = handler.parse_stream_request(vec![4]).unwrap();
    assert_eq!(ping.request_type, GrpcStreamRequestType::ping);
    let err_resp = handler.handle_frame(
        conn_id.clone(),
        GrpcFrame {
            compressed: false,
            length: 0,
            data: Vec::new(),
        },
    );
    assert!(err_resp.error.is_some());
    let msg_resp = GrpcStreamResponse {
        response_type: GrpcStreamResponseType::message,
        produce: None,
        message: Some(GrpcMessageResponse {
            topic: "t".to_string(),
            partition: 0,
            offset: 1,
            timestamp: 2,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            headers: HashMap::new(),
        }),
        commit: None,
        error: None,
        pong: None,
    };
    let encoded = handler.encode_stream_response(msg_resp);
    assert_eq!(encoded[0], 1);
    assert!(!handler
        .encode_produce_response(new_grpc_produce_response("t".to_string(), 0, 1, 2))
        .is_empty());
    assert!(!handler
        .encode_commit_response(GrpcCommitResponse {
            success: true,
            message: "ok".to_string()
        })
        .is_empty());
    assert!(!handler
        .encode_error_response(3, "bad".to_string())
        .is_empty());
    assert!(!handler
        .encode_pong_response(GrpcPongResponse { timestamp: 1 })
        .is_empty());
    let summary = handler.get_metrics_summary();
    assert!(summary.contains("grpc"));
    let metrics = handler.get_metrics();
    assert!(metrics.api_requests_total.get("grpc").copied().unwrap_or(0) >= 1);
    handler.reset_metrics();
    assert_eq!(handler.get_stats().messages_produced, 1);
    assert_eq!(handler.get_connections().len(), 1);

    // Frame roundtrip over a loopback socket (single-threaded).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut client = TcpStream::connect(addr).unwrap();
    let (mut conn, _) = listener.accept().unwrap();
    handler
        .send_frame(&mut conn, b"hello".to_vec(), false)
        .unwrap();
    let frame = handler.read_frame(&mut client).unwrap();
    assert_eq!(frame.data, b"hello");
    assert_eq!(frame.length, 5);

    let mut server = new_grpc_server(
        GrpcServerConfig {
            host: "127.0.0.1".to_string(),
            port: 0,
            broker_id: 1,
            cluster_id: "c".to_string(),
        },
        Box::new(MemStorage::with_topic()),
        default_grpc_config(),
    );
    server.start_background();
    assert!(server.running);
    server.stop();
    assert!(!server.running);
    let mut stats = server.get_stats();
    assert_eq!(stats.get_stats().active_connections, 0);
}
