use datacore::config;
use datacore::config::config_cli::parse_cli_args;
use datacore::config::config_identity::string_to_broker_id;
use datacore::config::config_parse::parse_broker_config;
use datacore::config::config_save::escape_toml_string;
use datacore::config::endpoint_validation::*;
use datacore::config::watcher::*;
use datacore::domain::*;
use datacore::service::offset::manager::*;
use datacore::service::port::*;
use datacore::service::topic::manager::*;
use std::collections::HashMap;

#[test]
fn test_config_cli_and_identity() {
    let args = vec![
        "--broker-port=19092".to_string(),
        "--host".to_string(),
        "127.0.0.1".to_string(),
        "--rest-enabled".to_string(),
    ];
    let m = parse_cli_args(args);
    assert_eq!(m.get("broker-port").unwrap(), "19092");
    assert_eq!(m.get("host").unwrap(), "127.0.0.1");
    assert_eq!(m.get("rest-enabled").unwrap(), "true");
    assert_eq!(
        config::config_cli::toml_key_to_env_key_upper("broker.port".to_string()),
        "BROKER_PORT"
    );
    assert_eq!(
        config::config_cli::toml_key_to_env_key_lower("broker.port".to_string()),
        "broker_port"
    );
    let id = string_to_broker_id("abc".to_string());
    assert!((1..=65535).contains(&id));
    assert!(datacore::config::config_identity::generate_deterministic_broker_id() > 0);
}

#[test]
fn test_config_parse_validate_save() {
    let cfg_path = format!("{}/../../config.toml", env!("CARGO_MANIFEST_DIR"));
    let cfg = config::load_config(cfg_path).unwrap();
    cfg.validate().unwrap();
    let doc: serde_json::Value = serde_json::json!({"broker": {"host": "127.0.0.1", "port": 19092, "broker_id": 3, "cluster_id": "c"}});
    let b = parse_broker_config(
        HashMap::from([("broker-port".to_string(), "19093".to_string())]),
        doc,
    );
    assert_eq!(b.port, 19093);
    assert_eq!(b.host, "127.0.0.1");
    assert_eq!(escape_toml_string("a\"b\n".to_string()), "a\\\"b\\n");
    let out = std::env::temp_dir().join("datacore_test_config.toml");
    cfg.save(out.to_string_lossy().to_string()).unwrap();
    let loaded = config::load_config(out.to_string_lossy().to_string()).unwrap();
    assert_eq!(loaded.broker.port, cfg.broker.port);
    let _ = std::fs::remove_file(out);
    let changes = detect_config_changes(cfg.clone(), loaded);
    assert!(!changes.has_reloadable && !changes.has_non_reloadable);
    assert!(!get_reloadable_settings().is_empty());
    assert!(!get_non_reloadable_settings().is_empty());
    let mut bad = cfg.clone();
    bad.broker.port = 0;
    assert!(bad.validate().is_err());
    bad.broker.port = 9092;
    bad.broker.rate_limit.window_ms = 0;
    assert!(bad.validate_rate_limit().is_err());
    let watcher_cfg = WatcherConfig {
        file_path: format!("{}/../../config.toml", env!("CARGO_MANIFEST_DIR")),
        check_interval: 100,
    };
    let mut w = new_config_watcher(watcher_cfg).unwrap();
    w.on_reload(Box::new(|_| {}));
    w.start();
    assert!(w.is_running());
    w.watch_loop();
    let _ = w.get_config();
    w.stop();
}

#[test]
fn test_endpoint_validation() {
    assert!(validate_s3_endpoint("http://example.com".to_string()).is_ok());
    assert!(validate_s3_endpoint("ftp://example.com".to_string()).is_err());
    assert!(validate_s3_endpoint("http://localhost:9000".to_string()).is_err());
    assert!(validate_s3_endpoint("http://127.0.0.1:9000".to_string()).is_err());
    assert!(validate_s3_endpoint("http://10.0.0.1".to_string()).is_err());
    assert!(validate_s3_endpoint("http://192.168.1.5".to_string()).is_err());
    assert_eq!(
        extract_host("https://example.com:443/path".to_string()),
        "example.com"
    );
    assert_eq!(extract_host("http://[::1]:9000".to_string()), "::1");
    assert!(reject_forbidden_host("localhost".to_string()).is_err());
    assert_eq!(
        parse_ipv4_octets("192.168.1.2".to_string()).unwrap(),
        vec![192, 168, 1, 2]
    );
    assert!(parse_ipv4_octets("999.1.1.1".to_string()).is_err());
    assert_eq!(
        normalize_ipv6("2001:db8::1".to_string()),
        "2001:db8:0:0:0:0:0:1"
    );
    assert_eq!(
        expand_ipv6_groups("1:2".to_string(), 4),
        vec!["0", "0", "1", "2"]
    );
    assert_eq!(
        collapse_ipv6_groups(vec!["1".to_string(), "2".to_string()], "suffix".to_string()),
        "1:2:suffix"
    );
}

struct MockStorage {
    topics: HashMap<String, TopicMetadata>,
    offsets: HashMap<(String, String, isize), (i64, String)>,
}

impl MockStorage {
    fn new() -> Self {
        Self {
            topics: HashMap::new(),
            offsets: HashMap::new(),
        }
    }
}

impl TopicStoragePort for MockStorage {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        _config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        let meta = TopicMetadata {
            name: name.clone(),
            topic_id: vec![1u8; 16],
            partition_count: partitions,
            config: HashMap::new(),
            is_internal: name.starts_with("__"),
        };
        self.topics.insert(
            name,
            TopicMetadata {
                name: meta.name.clone(),
                topic_id: meta.topic_id.clone(),
                partition_count: meta.partition_count,
                config: meta.config.clone(),
                is_internal: meta.is_internal,
            },
        );
        Ok(meta)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        self.topics
            .remove(&name)
            .map(|_| ())
            .ok_or_else(|| "not found".to_string())
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        Ok(self.topics.values().cloned().collect())
    }
    fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        self.topics
            .get(&name)
            .cloned()
            .ok_or_else(|| "not found".to_string())
    }
    fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        self.topics
            .values()
            .find(|t| t.topic_id == topic_id)
            .cloned()
            .ok_or_else(|| "not found".to_string())
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        let t = self
            .topics
            .get_mut(&name)
            .ok_or_else(|| "not found".to_string())?;
        t.partition_count = new_count;
        Ok(())
    }
}

impl OffsetStoragePort for MockStorage {
    fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        for o in offsets {
            self.offsets.insert(
                (group_id.clone(), o.topic.clone(), o.partition),
                (o.offset, o.metadata.clone()),
            );
        }
        Ok(())
    }
    fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<TopicPartition>,
    ) -> Result<Vec<datacore::domain::OffsetFetchResult>, String> {
        Ok(partitions
            .into_iter()
            .map(|p| {
                let (offset, metadata) = self
                    .offsets
                    .get(&(group_id.clone(), p.topic.clone(), p.partition))
                    .cloned()
                    .unwrap_or((-1, String::new()));
                datacore::domain::OffsetFetchResult {
                    topic: p.topic,
                    partition: p.partition,
                    offset,
                    metadata,
                    error_code: 0,
                }
            })
            .collect())
    }
}

#[test]
fn test_topic_and_offset_managers() {
    let storage = MockStorage::new();
    let mut tm = new_topic_manager(Box::new(storage));
    let req = CreateTopicRequest {
        name: "t1".to_string(),
        num_partitions: 2,
        replication_factor: 1,
        configs: HashMap::from([("cleanup.policy".to_string(), "compact".to_string())]),
    };
    let resp = tm.create_topic(req);
    assert_eq!(resp.error_code, 0);
    assert_eq!(tm.list_topics().unwrap().len(), 1);
    let dup = CreateTopicRequest {
        name: "t1".to_string(),
        num_partitions: 1,
        replication_factor: 1,
        configs: HashMap::new(),
    };
    assert_eq!(tm.create_topic(dup).error_code, 36);
    assert!(tm.add_partitions("t1".to_string(), 4).is_ok());
    assert_eq!(tm.get_topic("t1".to_string()).unwrap().partition_count, 4);
    assert!(tm.delete_topic("__internal".to_string()).is_err());
    assert!(tm.delete_topic("t1".to_string()).is_ok());

    let mut storage = MockStorage::new();
    storage
        .create_topic(
            "t1".to_string(),
            1,
            TopicConfig {
                retention_ms: 0,
                retention_bytes: 0,
                segment_bytes: 0,
                cleanup_policy: "delete".to_string(),
                min_insync_replicas: 1,
                max_message_bytes: 1,
                compression_type: "none".to_string(),
            },
        )
        .unwrap();
    let mut om = new_offset_manager(
        Box::new(storage),
        Box::new(MockStorage::new()),
        new_noop_logger(),
    );
    let commit = om
        .commit_offsets(OffsetCommitRequest {
            group_id: "g1".to_string(),
            offsets: vec![PartitionOffset {
                topic: "t1".to_string(),
                partition: 0,
                offset: 5,
                leader_epoch: -1,
                metadata: String::new(),
            }],
        })
        .unwrap();
    assert_eq!(commit.results[0].error_code, 0);
    let fetched = om
        .fetch_offsets(OffsetFetchRequest {
            group_id: "g1".to_string(),
            partitions: vec![TopicPartition {
                topic: "t1".to_string(),
                partition: 0,
            }],
            require_stable: false,
        })
        .unwrap();
    assert_eq!(fetched.error_code, 0);
    assert_eq!(fetched.results.len(), 1);
    let by_id = om
        .fetch_offsets_by_topic_id("g1".to_string(), vec![1u8; 16], vec![0])
        .unwrap();
    assert_eq!(by_id.results.len(), 1);
    assert!(om
        .commit_offsets(OffsetCommitRequest {
            group_id: String::new(),
            offsets: vec![]
        })
        .is_err());
}

#[test]
fn test_port_helpers() {
    use datacore::service::port::compression_port::*;
    use datacore::service::port::glob_match::*;
    use datacore::service::port::iceberg_catalog_port::*;
    use datacore::service::port::metrics_port::*;
    assert!(glob_match("foo*bar".to_string(), "foo123bar".to_string()));
    assert!(glob_match("a?c".to_string(), "abc".to_string()));
    assert!(!glob_match("a?c".to_string(), "ac".to_string()));
    assert!(glob_match("[a-c]*".to_string(), "bzz".to_string()));
    assert!(!glob_match("[!a-c]*".to_string(), "bzz".to_string()));
    assert!(glob_match("[!a-c]*".to_string(), "dzz".to_string()));
    assert_eq!(compression_type_name(2), "snappy");
    assert_eq!(compression_type_from_string("zstd".to_string()).unwrap(), 4);
    assert!(compression_type_from_string("bad".to_string()).is_err());
    assert_eq!(validate_compression_type(3).unwrap(), 3);
    assert!(validate_compression_type(9).is_err());
    let uuid = generate_table_uuid("table-1".to_string());
    assert_eq!(uuid.len(), 36);
    assert_eq!(create_default_schema().schema_id, 0);
    assert_eq!(create_default_partition_spec().spec_id, 0);
    let mut c = new_noop_counter();
    c.inc();
    c.inc_by(1.0);
    let mut h = new_noop_histogram();
    h.observe(1.0);
}
