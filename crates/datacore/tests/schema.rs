use datacore::domain::*;
use datacore::service::port::*;
use datacore::service::schema::avro_compatibility::*;
use datacore::service::schema::avro_encoder::*;
use datacore::service::schema::compatibility::*;
use datacore::service::schema::json_encoder::*;
use datacore::service::schema::protobuf_encoder::*;
use datacore::service::schema::registry::*;
use datacore::service::schema::validator::*;

struct DummyStorage;

impl TopicStoragePort for DummyStorage {
    fn create_topic(
        &mut self,
        _name: String,
        _partitions: isize,
        _config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        Err("unused".into())
    }
    fn delete_topic(&mut self, _name: String) -> Result<(), String> {
        Ok(())
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        Ok(vec![])
    }
    fn get_topic(&mut self, _name: String) -> Result<TopicMetadata, String> {
        Err("unused".into())
    }
    fn get_topic_by_id(&mut self, _topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        Err("unused".into())
    }
    fn add_partitions(&mut self, _name: String, _new_count: isize) -> Result<(), String> {
        Ok(())
    }
}
impl RecordStoragePort for DummyStorage {
    fn append(
        &mut self,
        _topic: String,
        _partition: isize,
        _records: Vec<Record>,
        _required_acks: i16,
    ) -> Result<AppendResult, String> {
        Err("unused".into())
    }
    fn fetch(
        &mut self,
        _topic: String,
        _partition: isize,
        _offset: i64,
        _max_bytes: isize,
    ) -> Result<FetchResult, String> {
        Err("unused".into())
    }
    fn delete_records(
        &mut self,
        _topic: String,
        _partition: isize,
        _before_offset: i64,
    ) -> Result<(), String> {
        Ok(())
    }
    fn get_partition_info(
        &mut self,
        _topic: String,
        _partition: isize,
    ) -> Result<PartitionInfo, String> {
        Err("unused".into())
    }
}
impl GroupStoragePort for DummyStorage {
    fn save_group(&mut self, _group: ConsumerGroup) -> Result<(), String> {
        Ok(())
    }
    fn load_group(&mut self, _group_id: String) -> Result<ConsumerGroup, String> {
        Err("unused".into())
    }
    fn delete_group(&mut self, _group_id: String) -> Result<(), String> {
        Ok(())
    }
    fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        Ok(vec![])
    }
}
impl OffsetStoragePort for DummyStorage {
    fn commit_offsets(
        &mut self,
        _group_id: String,
        _offsets: Vec<PartitionOffset>,
    ) -> Result<(), String> {
        Ok(())
    }
    fn fetch_offsets(
        &mut self,
        _group_id: String,
        _partitions: Vec<TopicPartition>,
    ) -> Result<Vec<datacore::domain::OffsetFetchResult>, String> {
        Ok(vec![])
    }
}
impl SharePartitionPort for DummyStorage {
    fn save_share_partition_state(&mut self, _state: SharePartitionState) -> Result<(), String> {
        Ok(())
    }
    fn load_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Option<SharePartitionState> {
        None
    }
    fn delete_share_partition_state(
        &mut self,
        _group_id: String,
        _topic_name: String,
        _partition: i32,
    ) -> Result<(), String> {
        Ok(())
    }
    fn load_all_share_partition_states(&mut self, _group_id: String) -> Vec<SharePartitionState> {
        vec![]
    }
}
impl StorageHealthPort for DummyStorage {
    fn health_check(&mut self) -> Result<HealthStatus, String> {
        Ok(HealthStatus::healthy)
    }
    fn get_storage_capability(&mut self) -> StorageCapability {
        StorageCapability {
            name: "dummy".into(),
            supports_multi_broker: false,
            supports_transactions: false,
            supports_compaction: false,
            is_persistent: false,
            is_distributed: false,
        }
    }
    fn get_cluster_metadata_port(&mut self) -> Option<Box<dyn ClusterMetadataPort>> {
        None
    }
}
impl StoragePort for DummyStorage {}

fn registry() -> Box<SchemaRegistry> {
    new_registry(
        Box::new(DummyStorage),
        RegistryConfig {
            default_compatibility: CompatibilityLevel::backward,
            auto_register: false,
            normalize_schemas: false,
        },
    )
}

#[test]
fn test_json_encoder_validation() {
    let mut enc = new_json_encoder().unwrap();
    let schema = r#"{"type":"object","required":["name"],"properties":{"name":{"type":"string","minLength":2},"age":{"type":"integer","minimum":0}}}"#;
    let ok = enc
        .encode(br#"{"name":"ab","age":3}"#.to_vec(), schema.to_string())
        .unwrap();
    assert!(String::from_utf8(ok).unwrap().contains("ab"));
    assert!(enc
        .encode(br#"{"age":3}"#.to_vec(), schema.to_string())
        .is_err());
    assert!(enc
        .encode(br#"{"name":"ab","age":-1}"#.to_vec(), schema.to_string())
        .is_err());
    assert!(validate_json_schema_syntax(schema.to_string()).is_ok());
}

#[test]
fn test_avro_roundtrip_and_compat() {
    let schema = r#"{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"active","type":"boolean"}]}"#;
    let mut enc = new_avro_encoder().unwrap();
    let data = br#"{"id":42,"name":"alice","active":true}"#.to_vec();
    let encoded = enc.encode(data, schema.to_string()).unwrap();
    let decoded = enc.decode(encoded, schema.to_string()).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&decoded).unwrap();
    assert_eq!(v["id"], 42);
    assert_eq!(v["name"], "alice");
    assert_eq!(v["active"], true);

    let new_ok = r#"{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"active","type":"boolean"},{"name":"extra","type":"string","default":"x"}]}"#;
    assert!(check_avro_backward_compatible(
        schema.to_string(),
        new_ok.to_string()
    ));
    let new_bad = r#"{"type":"record","name":"User","fields":[{"name":"id","type":"int"},{"name":"name","type":"string"},{"name":"active","type":"boolean"},{"name":"extra","type":"string"}]}"#;
    assert!(!check_avro_backward_compatible(
        schema.to_string(),
        new_bad.to_string()
    ));
    assert!(check_backward_compatible(
        schema.to_string(),
        new_ok.to_string(),
        SchemaType::avro
    ));
}

#[test]
fn test_protobuf_roundtrip() {
    let schema = "syntax = \"proto3\";\nmessage Person {\n  string name = 1;\n  int32 id = 2;\n  bool active = 3;\n}\n";
    let msg = parse_protobuf_schema(schema.to_string()).unwrap();
    assert_eq!(msg.name, "Person");
    assert_eq!(msg.fields.len(), 3);
    let encoded = encode_message(
        r#"{"name":"bob","id":7,"active":true}"#.to_string(),
        msg.clone(),
    )
    .unwrap();
    let mut enc = new_protobuf_encoder().unwrap();
    let decoded = enc.decode(encoded, schema.to_string()).unwrap();
    let v: serde_json::Value = serde_json::from_slice(&decoded).unwrap();
    assert_eq!(v["name"], "bob");
    assert_eq!(v["id"], 7);
    assert_eq!(v["active"], true);
}

#[test]
fn test_registry_register_and_compat() {
    let mut reg = registry();
    let s1 = r#"{"type":"record","name":"A","fields":[{"name":"x","type":"int"}]}"#;
    let id1 = reg
        .register("a-value".into(), s1.into(), SchemaType::avro)
        .unwrap();
    assert_eq!(id1, 1);
    let same = reg
        .register("a-value".into(), s1.into(), SchemaType::avro)
        .unwrap();
    assert_eq!(same, id1);
    assert_eq!(reg.list_subjects(), vec!["a-value".to_string()]);
    assert_eq!(reg.list_versions("a-value".into()).unwrap(), vec![1]);
    assert_eq!(reg.get_latest_version("a-value".into()).unwrap().version, 1);
    assert_eq!(reg.get_schema(id1).unwrap().schema_str, s1);
    let bad = r#"{"type":"record","name":"A","fields":[{"name":"y","type":"string"}]}"#;
    assert!(reg
        .register("a-value".into(), bad.into(), SchemaType::avro)
        .is_err());
    assert!(!reg
        .test_compatibility("a-value".into(), bad.into(), SchemaType::avro)
        .unwrap());
    let s2 = r#"{"type":"record","name":"A","fields":[{"name":"x","type":"int"},{"name":"y","type":"string","default":""}]}"#;
    assert!(reg
        .test_compatibility("a-value".into(), s2.into(), SchemaType::avro)
        .unwrap());
    let id2 = reg
        .register("a-value".into(), s2.into(), SchemaType::avro)
        .unwrap();
    assert_eq!(id2, 2);
    assert_eq!(reg.get_stats().total_schemas, 2);
    reg.set_compatibility("a-value".into(), CompatibilityLevel::none);
    assert_eq!(
        reg.get_compatibility("a-value".into()),
        CompatibilityLevel::none
    );
    assert_eq!(reg.delete_version("a-value".into(), 2).unwrap(), 2);
    assert_eq!(reg.delete_subject("a-value".into()).unwrap(), vec![1]);
    assert_eq!(reg.load_from_storage(), Ok(()));
}

#[test]
fn test_normalize_and_fingerprint() {
    assert_eq!(
        normalize_schema(" { \"b\": 1, \"a\": 2 } ".to_string()),
        "{\"a\":2,\"b\":1}"
    );
    assert_eq!(compute_fingerprint("abc".to_string()).len(), 64);
    assert_eq!(
        parse_avro_fields(r#"{"type":"record","fields":[{"name":"a","type":"int"}]}"#.into())
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        parse_union_types("[\"null\",\"string\"]".into()),
        vec!["null", "string"]
    );
}
