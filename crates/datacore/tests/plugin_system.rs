mod common;

use common::BrokerHarness;
use datacore::domain::*;
use datacore::infra::plugins::PluginManager;
use datacore::interface::cli::broker_client::{
    decode_record_batches, encode_record_batch, KafkaClient,
};
use datacore::service::port::*;
use std::path::PathBuf;

fn find_plugin_lib() -> PathBuf {
    let prefix = std::env::consts::DLL_PREFIX;
    let suffix = std::env::consts::DLL_SUFFIX;
    let file = format!("{}datacore_plugin_memory{}", prefix, suffix);
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let target_root = manifest.parent().unwrap().parent().unwrap().join("target");
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let base = target_root.join(profile);
    let direct = base.join(&file);
    if direct.is_file() {
        return direct;
    }
    let deps = base.join("deps").join(&file);
    if deps.is_file() {
        return deps;
    }
    panic!(
        "plugin library {} not found under {}; run `cargo build -p datacore-plugin-memory`",
        file,
        base.display()
    );
}

#[test]
fn test_dynamic_plugin_loading_and_storage_ops() {
    let lib_path = find_plugin_lib();
    let manager = PluginManager::new(lib_path.parent().unwrap());
    let plugin = manager.load_path(&lib_path).expect("load plugin");
    assert_eq!(plugin.name, "memory");
    assert_eq!(plugin.kind, "storage");
    assert_eq!(plugin.version, "0.1.0");
    let metadata = plugin.metadata();
    assert_eq!(metadata.name, "memory");

    let stem = "datacore_plugin_memory";
    let resolved = manager.resolve(stem).expect("resolve plugin by name");
    assert_eq!(resolved.name, "memory");

    let mut storage = manager
        .create_storage(&lib_path.to_string_lossy(), "{}")
        .expect("create storage");
    assert!(matches!(
        storage.health_check().unwrap(),
        HealthStatus::healthy
    ));
    let cap = storage.get_storage_capability();
    assert_eq!(cap.name, "plugin-memory");
    assert!(!cap.is_persistent);

    let cfg = TopicConfig {
        retention_ms: 1000,
        retention_bytes: -1,
        segment_bytes: 1024,
        cleanup_policy: "delete".to_string(),
        min_insync_replicas: 1,
        max_message_bytes: 1024,
        compression_type: "none".to_string(),
    };
    let meta = storage.create_topic("pt".to_string(), 2, cfg).unwrap();
    assert_eq!(meta.name, "pt");
    assert_eq!(meta.partition_count, 2);
    assert_eq!(meta.topic_id.len(), 16);
    assert_eq!(storage.list_topics().unwrap().len(), 1);
    assert_eq!(
        storage.get_topic("pt".to_string()).unwrap().partition_count,
        2
    );
    assert_eq!(
        storage.get_topic_by_id(meta.topic_id.clone()).unwrap().name,
        "pt"
    );
    assert!(storage
        .create_topic(
            "pt".to_string(),
            1,
            TopicConfig {
                retention_ms: 1,
                retention_bytes: -1,
                segment_bytes: 1,
                cleanup_policy: "delete".to_string(),
                min_insync_replicas: 1,
                max_message_bytes: 1,
                compression_type: "none".to_string(),
            }
        )
        .is_err());
    storage.add_partitions("pt".to_string(), 3).unwrap();
    assert_eq!(
        storage.get_topic("pt".to_string()).unwrap().partition_count,
        3
    );

    let records = vec![
        Record {
            key: b"k1".to_vec(),
            value: b"v1".to_vec(),
            headers: std::collections::HashMap::new(),
            timestamp: 100,
            compression_type: 0,
            is_control_record: false,
            control_type: ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        },
        Record {
            key: b"k2".to_vec(),
            value: b"v2".to_vec(),
            headers: std::collections::HashMap::new(),
            timestamp: 200,
            compression_type: 0,
            is_control_record: false,
            control_type: ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        },
    ];
    let appended = storage.append("pt".to_string(), 0, records, -1).unwrap();
    assert_eq!(appended.base_offset, 0);
    assert_eq!(appended.record_count, 2);
    let fetched = storage.fetch("pt".to_string(), 0, 0, 1024 * 1024).unwrap();
    assert_eq!(fetched.records.len(), 2);
    assert_eq!(fetched.first_offset, 0);
    assert_eq!(fetched.high_watermark, 2);
    assert_eq!(fetched.records[1].value, b"v2");
    let fetched2 = storage.fetch("pt".to_string(), 0, 1, 1024 * 1024).unwrap();
    assert_eq!(fetched2.records.len(), 1);
    assert_eq!(fetched2.records[0].key, b"k2");
    let info = storage.get_partition_info("pt".to_string(), 0).unwrap();
    assert_eq!(info.high_watermark, 2);

    storage
        .commit_offsets(
            "g1".to_string(),
            vec![PartitionOffset {
                topic: "pt".to_string(),
                partition: 0,
                offset: 2,
                leader_epoch: -1,
                metadata: "m".to_string(),
            }],
        )
        .unwrap();
    let offsets = storage
        .fetch_offsets(
            "g1".to_string(),
            vec![TopicPartition {
                topic: "pt".to_string(),
                partition: 0,
            }],
        )
        .unwrap();
    assert_eq!(offsets[0].offset, 2);
    assert_eq!(
        storage.list_group_offsets("g1".to_string()),
        vec![("pt".to_string(), 0, 2)]
    );

    storage.delete_topic("pt".to_string()).unwrap();
    assert!(storage.get_topic("pt".to_string()).is_err());
    assert!(storage.delete_topic("missing".to_string()).is_err());
}

#[test]
fn test_plugin_broker_store_bridge() {
    let lib_path = find_plugin_lib();
    let manager = PluginManager::new(lib_path.parent().unwrap());
    let storage = manager
        .create_storage(&lib_path.to_string_lossy(), "{}")
        .unwrap();
    let cfg = datacore::config::Config::default();
    let broker_store = datacore::infra::protocol::kafka::StoragePortBridge::new(storage);
    let _ = cfg;
    use datacore::infra::protocol::kafka::BrokerStore;
    let topic = broker_store.create_topic("bt", 2, false).unwrap();
    assert_eq!(topic.partition_count, 2);
    let batch = datacore::interface::cli::broker_client::encode_record_batch(b"kk", b"vv");
    let result = broker_store.append("bt", 0, &batch).unwrap();
    assert_eq!(result.base_offset, 0);
    assert_eq!(result.record_count, 1);
    let fetched = broker_store.fetch("bt", 0, 0, 1024 * 1024).unwrap();
    assert_eq!(fetched.high_watermark, 1);
    let parsed =
        datacore::infra::protocol::kafka::codec::parse_record_batch(fetched.records).unwrap();
    assert_eq!(parsed.records.len(), 1);
    assert_eq!(parsed.records[0].value, b"vv");
    assert_eq!(broker_store.list_offset("bt", 0, -2).unwrap().1, 0);
    assert_eq!(broker_store.list_offset("bt", 0, -1).unwrap().1, 1);
    broker_store.commit_offset("g", "bt", 0, 1);
    assert_eq!(broker_store.fetch_offset("g", "bt", 0), Some(1));
    assert_eq!(
        broker_store.list_group_offsets("g"),
        vec![("bt".to_string(), 0, 1)]
    );
    broker_store.delete_topic("bt").unwrap();
    assert!(broker_store.get_topic("bt").is_none());
}

#[test]
fn test_config_driven_engine_switching_in_broker_main_path() {
    // S3 engine selected through config and used by real spawned broker main path.
    let harness = BrokerHarness::start_with_engine("s3");
    let mut client = KafkaClient::connect(&harness.addr).expect("connect s3 broker");
    client.create_topic("s3-topic", 1).expect("create s3 topic");
    client
        .produce("s3-topic", 0, b"s3-key", b"s3-value")
        .expect("produce to s3");
    let (_hwm, raw) = client
        .fetch("s3-topic", 0, 0, 1024 * 1024)
        .expect("fetch from s3");
    let records = decode_record_batches(&raw).expect("decode s3 records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].3, b"s3-value");

    // Dynamic plugin engine selected through config and used by real spawned broker main path.
    let plugin_path = find_plugin_lib();
    let engine = format!("plugin:{}", plugin_path.display());
    let harness = BrokerHarness::start_with_engine(&engine);
    let mut client = KafkaClient::connect(&harness.addr).expect("connect plugin broker");
    client
        .create_topic("plugin-topic", 1)
        .expect("create plugin topic");
    client
        .produce("plugin-topic", 0, b"pk", b"pv")
        .expect("produce to plugin");
    let (_hwm, raw) = client
        .fetch("plugin-topic", 0, 0, 1024 * 1024)
        .expect("fetch from plugin");
    let records = decode_record_batches(&raw).expect("decode plugin records");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].2, b"pk");
    assert_eq!(records[0].3, b"pv");

    let list = harness.cli(&["topic", "list", &format!("--broker={}", harness.addr)]);
    assert!(list.status.success());
    assert!(String::from_utf8_lossy(&list.stdout).contains("plugin-topic"));

    // Built-in memory path still works.
    let harness = BrokerHarness::start();
    let mut client = KafkaClient::connect(&harness.addr).expect("connect memory broker");
    client
        .create_topic("mem-topic", 1)
        .expect("create memory topic");
    client
        .produce("mem-topic", 0, b"mk", b"mv")
        .expect("produce to memory");
    let (_hwm, raw) = client
        .fetch("mem-topic", 0, 0, 1024 * 1024)
        .expect("fetch memory");
    assert_eq!(decode_record_batches(&raw).unwrap().len(), 1);

    // startup route directly for plugin engine returns a functional broker store.
    let mut conf = datacore::config::Config::default();
    conf.storage.engine = engine;
    let store = datacore::startup::init_broker_store(
        conf,
        *datacore::infra::observability::new_default_logger(),
    )
    .expect("plugin broker store");
    store.create_topic("direct", 1, false).unwrap();
    let batch = encode_record_batch(b"dk", b"dv");
    store.append("direct", 0, &batch).unwrap();
    let fetched = store.fetch("direct", 0, 0, 1024 * 1024).unwrap();
    assert_eq!(fetched.high_watermark, 1);
}
