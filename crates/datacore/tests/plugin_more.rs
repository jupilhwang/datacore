use datacore::domain::*;
use datacore::infra::plugins::PluginManager;
use serde_json::json;
use std::path::PathBuf;

fn find_plugin(lib_name: &str) -> PathBuf {
    let prefix = std::env::consts::DLL_PREFIX;
    let suffix = std::env::consts::DLL_SUFFIX;
    let file = format!("{}{}{}", prefix, lib_name, suffix);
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
        "plugin library {} not found; run `cargo build --workspace`",
        file
    );
}

fn topic_config() -> TopicConfig {
    TopicConfig {
        retention_ms: 1000,
        retention_bytes: -1,
        segment_bytes: 1024,
        cleanup_policy: "delete".to_string(),
        min_insync_replicas: 1,
        max_message_bytes: 1024,
        compression_type: "none".to_string(),
    }
}

fn record(i: usize) -> Record {
    Record {
        key: format!("k{}", i).into_bytes(),
        value: format!("v{}", i).into_bytes(),
        headers: std::collections::HashMap::new(),
        timestamp: 100 + i as i64,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

#[test]
fn test_file_plugin_persistence_and_offsets() {
    let path = find_plugin("datacore_plugin_file");
    let manager = PluginManager::new(path.parent().unwrap());
    let data_dir = std::env::temp_dir().join(format!(
        "datacore-plugin-file-test-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    let cfg = json!({"data_dir": data_dir.to_string_lossy()}).to_string();
    let loaded = manager.load_path(&path).expect("load file plugin");
    assert_eq!(loaded.name, "file");
    assert_eq!(loaded.kind, "storage");
    let _ = loaded;

    let mut storage = manager
        .create_storage(&path.to_string_lossy(), &cfg)
        .expect("create file storage");
    let cap = storage.get_storage_capability();
    assert_eq!(cap.name, "plugin-file");
    assert!(cap.is_persistent);
    let meta = storage
        .create_topic("fpt".to_string(), 2, topic_config())
        .unwrap();
    assert_eq!(meta.partition_count, 2);
    let appended = storage
        .append("fpt".to_string(), 0, vec![record(1), record(2)], 1)
        .unwrap();
    assert_eq!(appended.base_offset, 0);
    assert_eq!(appended.record_count, 2);
    storage
        .add_partitions("fpt".to_string(), 3)
        .expect("add partition");
    assert_eq!(
        storage
            .get_topic("fpt".to_string())
            .unwrap()
            .partition_count,
        3
    );
    storage
        .commit_offsets(
            "g".to_string(),
            vec![PartitionOffset {
                topic: "fpt".to_string(),
                partition: 0,
                offset: 2,
                leader_epoch: -1,
                metadata: String::new(),
            }],
        )
        .unwrap();
    let fetched = storage
        .fetch_offsets(
            "g".to_string(),
            vec![TopicPartition {
                topic: "fpt".to_string(),
                partition: 0,
            }],
        )
        .unwrap();
    assert_eq!(fetched[0].offset, 2);
    drop(storage);

    // Recreate plugin instance against the same data_dir: state must persist.
    let mut reopened = manager
        .create_storage(&path.to_string_lossy(), &cfg)
        .expect("reopen file storage");
    let topics = reopened.list_topics().unwrap();
    assert_eq!(topics.len(), 1);
    assert_eq!(topics[0].name, "fpt");
    assert_eq!(topics[0].partition_count, 3);
    let fetched_records = reopened
        .fetch("fpt".to_string(), 0, 0, 1024 * 1024)
        .unwrap();
    assert_eq!(fetched_records.records.len(), 2);
    assert_eq!(fetched_records.high_watermark, 2);
    assert_eq!(fetched_records.records[1].value, b"v2");
    assert_eq!(fetched_records.records[0].key, b"k1");
    let offsets = reopened
        .fetch_offsets(
            "g".to_string(),
            vec![TopicPartition {
                topic: "fpt".to_string(),
                partition: 0,
            }],
        )
        .unwrap();
    assert_eq!(offsets[0].offset, 2);
    let listed = reopened.list_group_offsets("g".to_string());
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].1, 0);
    assert_eq!(listed[0].2, 2);
    reopened.delete_topic("fpt".to_string()).unwrap();
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn test_rle_compression_plugin_and_kind_checks() {
    let path = find_plugin("datacore_plugin_rle");
    let manager = PluginManager::new(path.parent().unwrap());
    let loaded = manager.load_path(&path).expect("load rle plugin");
    assert_eq!(loaded.name, "rle");
    assert_eq!(loaded.kind, "compression");

    let mut codec = manager
        .create_compression(&path.to_string_lossy(), "{}")
        .expect("create compression plugin");
    let repeated = vec![b'a'; 1000];
    let compressed = codec.compress(repeated.clone(), 0).unwrap();
    assert!(compressed.len() < 20);
    assert_eq!(codec.decompress(compressed, 0).unwrap(), repeated);

    let mixed = b"aaab\x00\x00\x00\x00hello\x00zzzzzz".to_vec();
    let c = codec.compress(mixed.clone(), 0).unwrap();
    assert_eq!(codec.decompress(c, 0).unwrap(), mixed);
    assert_eq!(codec.compress(vec![], 0).unwrap(), Vec::<u8>::new());
    assert_eq!(codec.decompress(vec![], 0).unwrap(), Vec::<u8>::new());
    let literal = b"abc".to_vec();
    assert_eq!(codec.compress(literal.clone(), 0).unwrap(), literal);
    assert!(codec.decompress(vec![0], 0).is_err());
    assert!(codec.decompress(vec![0, 1, 3], 0).is_err());

    assert!(manager
        .create_storage(&path.to_string_lossy(), "{}")
        .is_err());
    let file_path = find_plugin("datacore_plugin_file");
    assert!(manager
        .create_compression(&file_path.to_string_lossy(), "{}")
        .is_err());
}

#[test]
fn test_auth_plugin_user_store() {
    let path = find_plugin("datacore_plugin_auth");
    let manager = PluginManager::new(path.parent().unwrap());
    let loaded = manager.load_path(&path).expect("load auth plugin");
    assert_eq!(loaded.name, "auth");
    assert_eq!(loaded.kind, "auth");

    let mut store = manager
        .create_user_store(&path.to_string_lossy(), "{}")
        .expect("create user store plugin");
    assert!(store.get_user("missing".to_string()).is_err());
    assert!(store
        .create_user("".to_string(), "pw".to_string(), SaslMechanism::plain)
        .is_err());
    let user = store
        .create_user(
            "alice".to_string(),
            "secret".to_string(),
            SaslMechanism::scram_sha_256,
        )
        .unwrap();
    assert_eq!(user.username, "alice");
    assert_eq!(user.mechanism, SaslMechanism::scram_sha_256);
    assert!(user.created_at > 0);
    assert!(user.password_hash.contains(':'));
    assert!(store
        .create_user(
            "alice".to_string(),
            "other".to_string(),
            SaslMechanism::plain
        )
        .is_err());
    assert_eq!(
        store.get_user("alice".to_string()).unwrap().mechanism,
        SaslMechanism::scram_sha_256
    );
    assert!(store
        .validate_password("alice".to_string(), "secret".to_string())
        .unwrap());
    assert!(!store
        .validate_password("alice".to_string(), "wrong".to_string())
        .unwrap());
    store
        .update_password("alice".to_string(), "newsecret".to_string())
        .unwrap();
    assert!(!store
        .validate_password("alice".to_string(), "secret".to_string())
        .unwrap());
    assert!(store
        .validate_password("alice".to_string(), "newsecret".to_string())
        .unwrap());
    store
        .create_user("bob".to_string(), "pw".to_string(), SaslMechanism::plain)
        .unwrap();
    let users = store.list_users().unwrap();
    assert_eq!(users.len(), 2);
    assert_eq!(users[0].username, "alice");
    assert_eq!(users[1].username, "bob");

    let creds = ScramCredentials {
        username: "alice".to_string(),
        salt: vec![1, 2, 3],
        iterations: 4096,
        stored_key: vec![4, 5],
        server_key: vec![6, 7],
    };
    store
        .store_scram_credentials("alice".to_string(), creds.clone())
        .unwrap();
    let got = store.get_scram_credentials("alice".to_string()).unwrap();
    assert_eq!(got.salt, creds.salt);
    assert_eq!(got.iterations, 4096);
    assert_eq!(got.stored_key, creds.stored_key);
    assert_eq!(got.server_key, creds.server_key);
    store.delete_user("alice".to_string()).unwrap();
    assert!(store.get_user("alice".to_string()).is_err());
    assert!(store.get_scram_credentials("alice".to_string()).is_err());
    assert!(!store
        .validate_password("alice".to_string(), "newsecret".to_string())
        .unwrap());
    store.delete_user("bob".to_string()).unwrap();
    assert!(store.list_users().unwrap().is_empty());
    assert!(store.delete_user("nobody".to_string()).is_err());

    assert!(manager
        .create_storage(&path.to_string_lossy(), "{}")
        .is_err());
}
