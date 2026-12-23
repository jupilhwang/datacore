use datacore::domain::*;
use datacore::service::cluster::*;
use datacore::service::port::*;
use datacore::service::streaming::*;
use datacore::service::transaction::*;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct MemStorage {
    topics: HashMap<String, TopicMetadata>,
    records: HashMap<(String, isize), Vec<Record>>,
    offsets: HashMap<String, Vec<PartitionOffset>>,
    share: HashMap<(String, String, i32), SharePartitionState>,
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
        s.records.insert(
            ("t".to_string(), 0),
            vec![record("a", 100), record("b", 200), record("c", 300)],
        );
        s
    }
}

fn record(v: &str, ts: i64) -> Record {
    Record {
        key: Vec::new(),
        value: v.as_bytes().to_vec(),
        headers: HashMap::new(),
        timestamp: ts,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

impl TopicStoragePort for MemStorage {
    fn create_topic(
        &mut self,
        name: String,
        partitions: isize,
        _config: TopicConfig,
    ) -> Result<TopicMetadata, String> {
        let meta = TopicMetadata {
            name: name.clone(),
            topic_id: name.as_bytes().to_vec(),
            partition_count: partitions,
            config: HashMap::new(),
            is_internal: false,
        };
        self.topics.insert(name, meta.clone());
        Ok(meta)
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
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        if let Some(t) = self.topics.get_mut(&name) {
            t.partition_count = new_count;
            Ok(())
        } else {
            Err("topic not found".to_string())
        }
    }
}

impl RecordStoragePort for MemStorage {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        _required_acks: i16,
    ) -> Result<AppendResult, String> {
        let entry = self.records.entry((topic, partition)).or_default();
        let base = entry.len() as i64;
        let count = records.len() as isize;
        entry.extend(records);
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
        _max_bytes: isize,
    ) -> Result<FetchResult, String> {
        let entry = self
            .records
            .get(&(topic, partition))
            .cloned()
            .unwrap_or_default();
        let hwm = entry.len() as i64;
        let start = offset.max(0) as usize;
        let records: Vec<Record> = entry.into_iter().skip(start).collect();
        Ok(FetchResult {
            records,
            first_offset: start as i64,
            high_watermark: hwm,
            last_stable_offset: hwm,
            log_start_offset: 0,
        })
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
    fn save_group(&mut self, _group: ConsumerGroup) -> Result<(), String> {
        Ok(())
    }
    fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        Err(format!("group {} not found", group_id))
    }
    fn delete_group(&mut self, _group_id: String) -> Result<(), String> {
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
    fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        self.share.insert(
            (
                state.group_id.clone(),
                state.topic_name.clone(),
                state.partition,
            ),
            state,
        );
        Ok(())
    }
    fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartitionState> {
        self.share.get(&(group_id, topic_name, partition)).cloned()
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        self.share.remove(&(group_id, topic_name, partition));
        Ok(())
    }
    fn load_all_share_partition_states(&mut self, group_id: String) -> Vec<SharePartitionState> {
        self.share
            .values()
            .filter(|s| s.group_id == group_id)
            .cloned()
            .collect()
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

struct MockWriter {
    events: Arc<Mutex<Vec<SSEEvent>>>,
    alive: bool,
}

impl SSEWriterPort for MockWriter {
    fn write_event(&mut self, event: SSEEvent) -> Result<(), String> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
    fn flush(&mut self) -> Result<(), String> {
        Ok(())
    }
    fn is_alive(&mut self) -> bool {
        self.alive
    }
    fn close(&mut self) -> Result<(), String> {
        self.alive = false;
        Ok(())
    }
}

#[test]
fn test_sse_service() {
    let mut svc = new_sse_service(Box::new(MemStorage::with_topic()), default_sse_config());
    let conn = new_sse_connection("127.0.0.1".to_string(), "test".to_string());
    let id = svc.register_connection(conn).unwrap();
    let events = Arc::new(Mutex::new(Vec::new()));
    svc.set_writer(
        id.clone(),
        Box::new(MockWriter {
            events: events.clone(),
            alive: true,
        }),
    )
    .unwrap();
    let sub = new_subscription(
        "t".to_string(),
        Some(0),
        SubscriptionOffset::earliest,
        0,
        None,
        "c".to_string(),
    );
    svc.subscribe(id.clone(), sub).unwrap();
    assert_eq!(svc.count_subscriptions(), 1);
    let (count, bytes) = svc.poll_messages_for_connection(id.clone()).unwrap();
    assert_eq!(count, 3);
    assert!(bytes > 0);
    assert_eq!(events.lock().unwrap().len(), 3);
    let hb = new_sse_heartbeat_event();
    svc.broadcast_event("t".to_string(), 0, hb).unwrap();
    assert_eq!(events.lock().unwrap().len(), 4);
    svc.poll_messages().unwrap();
    svc.send_heartbeats();
    let stats = svc.get_stats();
    assert_eq!(stats.messages_sent, 4);
    assert_eq!(stats.total_subscriptions, 1);
    assert_eq!(svc.get_connection(id.clone()).unwrap().id, id);
    assert_eq!(svc.list_connections().len(), 1);
    assert_eq!(svc.get_subscriptions(id.clone()).len(), 1);
    svc.unsubscribe(id.clone(), "t".to_string(), Some(0))
        .unwrap();
    assert_eq!(svc.get_subscriptions(id.clone()).len(), 0);
    svc.cleanup_stale_connections();
    svc.unregister_connection(id.clone()).unwrap();
    assert!(svc.unregister_connection(id).is_err());
    let data = SSEMessageData {
        topic: "t".to_string(),
        partition: 0,
        offset: 1,
        timestamp: 2,
        key: Some("k".to_string()),
        value: "v".to_string(),
        headers: HashMap::new(),
    };
    let encoded = encode_message_data(data);
    assert!(encoded.contains("\"topic\":\"t\""));
    let filter = SubscriptionFilter {
        key_pattern: None,
        header_filters: HashMap::new(),
        value_contains: Some("b".to_string()),
    };
    assert!(filter.matches(record("abc", 0)));
    assert!(!filter.matches(record("xyz", 0)));
    assert_eq!(
        streaming_error_message(StreamingError::connection_not_found),
        "connection not found"
    );
}

#[test]
fn test_websocket_service() {
    let mut svc = new_websocket_service(Box::new(MemStorage::with_topic()), default_ws_config());
    let conn = new_ws_connection("127.0.0.1".to_string(), "test".to_string());
    let id = svc.register_connection(conn).unwrap();
    let _ = svc.get_send_channel(id.clone()).unwrap();
    let msg = WebSocketMessage {
        action: WebSocketAction::subscribe,
        topic: "t".to_string(),
        partition: Some(0),
        offset: Some("earliest".to_string()),
        key: None,
        value: None,
        headers: HashMap::new(),
        group_id: Some("g".to_string()),
    };
    let resp = svc.handle_message(id.clone(), msg).unwrap();
    assert_eq!(resp.response_type, "subscribed");
    assert_eq!(resp.offset, 0);
    assert_eq!(svc.count_subscriptions(), 1);
    svc.poll_and_send();
    let stats = svc.get_stats();
    assert_eq!(stats.messages_sent, 3);
    let produce = WebSocketMessage {
        action: WebSocketAction::produce,
        topic: "t".to_string(),
        partition: Some(0),
        offset: None,
        key: Some("k".to_string()),
        value: Some("new".to_string()),
        headers: HashMap::new(),
        group_id: None,
    };
    let presp = svc.handle_message(id.clone(), produce).unwrap();
    assert_eq!(presp.response_type, "produced");
    assert_eq!(presp.offset, 3);
    let commit = WebSocketMessage {
        action: WebSocketAction::commit,
        topic: String::new(),
        partition: None,
        offset: None,
        key: None,
        value: None,
        headers: HashMap::new(),
        group_id: Some("g".to_string()),
    };
    let cresp = svc.handle_message(id.clone(), commit).unwrap();
    assert_eq!(cresp.response_type, "committed");
    let ping = WebSocketMessage {
        action: WebSocketAction::ping,
        topic: String::new(),
        partition: None,
        offset: None,
        key: None,
        value: None,
        headers: HashMap::new(),
        group_id: None,
    };
    assert_eq!(
        svc.handle_message(id.clone(), ping).unwrap().response_type,
        "pong"
    );
    svc.broadcast_to_topic(
        "t".to_string(),
        0,
        new_ws_produced_response("t".to_string(), 0, 1),
    );
    svc.send_pings();
    assert_eq!(svc.list_connections().len(), 1);
    assert_eq!(svc.get_connection(id.clone()).unwrap().id, id);
    let unsub = WebSocketMessage {
        action: WebSocketAction::unsubscribe,
        topic: "t".to_string(),
        partition: Some(0),
        offset: None,
        key: None,
        value: None,
        headers: HashMap::new(),
        group_id: None,
    };
    assert_eq!(
        svc.handle_message(id.clone(), unsub).unwrap().response_type,
        "unsubscribed"
    );
    let latest = new_subscription(
        "t".to_string(),
        Some(0),
        SubscriptionOffset::latest,
        0,
        None,
        "c".to_string(),
    );
    assert_eq!(svc.resolve_offset_unlocked(latest).unwrap(), 4);
    let stale = svc.cleanup_stale_connections();
    assert!(stale.is_empty());
    svc.unregister_connection(id.clone()).unwrap();
    assert!(svc.get_connection(id).is_err());
}

#[test]
fn test_grpc_service() {
    let mut svc = new_grpc_service(Box::new(MemStorage::with_topic()), default_grpc_config());
    let conn = new_grpc_connection("127.0.0.1".to_string(), GrpcStreamType::bidirectional);
    let id = svc.register_connection(conn).unwrap();
    let _ = svc.get_send_channel(id.clone()).unwrap();
    let prod = svc.produce(
        id.clone(),
        GrpcProduceRequest {
            topic: "t".to_string(),
            partition: Some(1),
            records: vec![GrpcRecord {
                key: b"k".to_vec(),
                value: b"v".to_vec(),
                headers: HashMap::new(),
                timestamp: 1,
            }],
        },
    );
    assert_eq!(prod.error_code, 0);
    assert_eq!(prod.record_count, 1);
    let sub = svc
        .subscribe(
            id.clone(),
            GrpcConsumeRequest {
                topic: "t".to_string(),
                partition: 0,
                offset: -2,
                max_records: 10,
                max_bytes: 1024,
                group_id: None,
            },
        )
        .unwrap();
    assert_eq!(sub.next_offset, 0);
    let fetch = svc.fetch_messages(
        id.clone(),
        GrpcConsumeRequest {
            topic: "t".to_string(),
            partition: 0,
            offset: 0,
            max_records: 2,
            max_bytes: 1024,
            group_id: None,
        },
    );
    assert_eq!(fetch.error_code, 0);
    assert_eq!(fetch.records.len(), 2);
    assert_eq!(fetch.next_offset, 2);
    svc.poll_and_send();
    let ping = svc.handle_stream_request(
        id.clone(),
        GrpcStreamRequest {
            request_type: GrpcStreamRequestType::ping,
            produce: None,
            consume: None,
            commit: None,
            ack: None,
        },
    );
    assert!(ping.pong.is_some());
    let commit = svc.handle_stream_request(
        id.clone(),
        GrpcStreamRequest {
            request_type: GrpcStreamRequestType::commit,
            produce: None,
            consume: None,
            commit: Some(GrpcCommitRequest {
                group_id: "g".to_string(),
                offsets: vec![GrpcPartitionOffset {
                    topic: "t".to_string(),
                    partition: 0,
                    offset: 2,
                    metadata: String::new(),
                }],
            }),
            ack: None,
        },
    );
    assert!(commit.commit.unwrap().success);
    let produce_stream = svc.handle_stream_request(
        id.clone(),
        GrpcStreamRequest {
            request_type: GrpcStreamRequestType::produce,
            produce: Some(GrpcProduceRequest {
                topic: "t".to_string(),
                partition: Some(0),
                records: vec![],
            }),
            consume: None,
            commit: None,
            ack: None,
        },
    );
    assert!(produce_stream.produce.is_some());
    let err = svc.handle_stream_request(
        "missing".to_string(),
        GrpcStreamRequest {
            request_type: GrpcStreamRequestType::ping,
            produce: None,
            consume: None,
            commit: None,
            ack: None,
        },
    );
    assert!(err.error.is_some());
    svc.handle_ack(
        id.clone(),
        GrpcAckRequest {
            topic: "t".to_string(),
            partition: 0,
            offset: 1,
        },
    );
    svc.send_keepalives();
    let stats = svc.get_stats();
    assert!(stats.messages_produced >= 1);
    assert!(stats.messages_consumed >= 2);
    assert_eq!(svc.count_subscriptions(), 1);
    assert_eq!(svc.list_connections().len(), 1);
    svc.unsubscribe(id.clone(), "t".to_string(), 0).unwrap();
    assert!(svc.cleanup_stale_connections().is_empty());
    svc.unregister_connection(id.clone()).unwrap();
    assert!(svc.get_connection(id).is_err());
}

#[derive(Default)]
struct MemTxStore {
    txns: HashMap<String, TransactionMetadata>,
}

impl TransactionStore for MemTxStore {
    fn get_transaction(&mut self, transactional_id: String) -> Result<TransactionMetadata, String> {
        self.txns
            .get(&transactional_id)
            .cloned()
            .ok_or_else(|| "transaction not found".to_string())
    }
    fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        self.txns
            .insert(metadata.transactional_id.clone(), metadata);
        Ok(())
    }
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        self.txns.remove(&transactional_id);
        Ok(())
    }
    fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        Ok(self.txns.values().cloned().collect())
    }
}

#[test]
fn test_transaction_coordinator() {
    let mut coord = new_transaction_coordinator(Box::new(MemTxStore::default()));
    let init = coord
        .init_producer_id(Some("tx".to_string()), 60000, -1, -1)
        .unwrap();
    assert!(init.producer_id > 0);
    assert_eq!(init.producer_epoch, 0);
    let init2 = coord
        .init_producer_id(
            Some("tx".to_string()),
            60000,
            init.producer_id,
            init.producer_epoch,
        )
        .unwrap();
    assert_eq!(init2.producer_epoch, 1);
    assert!(coord
        .init_producer_id(Some("tx".to_string()), 60000, init.producer_id + 1, 1)
        .is_err());
    coord
        .add_partitions_to_txn(
            "tx".to_string(),
            init.producer_id,
            1,
            vec![TopicPartition {
                topic: "t".to_string(),
                partition: 0,
            }],
        )
        .unwrap();
    coord
        .add_partitions_to_txn(
            "tx".to_string(),
            init.producer_id,
            1,
            vec![TopicPartition {
                topic: "t".to_string(),
                partition: 0,
            }],
        )
        .unwrap();
    coord
        .add_offsets_to_txn("tx".to_string(), init.producer_id, 1, "g".to_string())
        .unwrap();
    let meta = coord.get_transaction("tx".to_string()).unwrap();
    assert_eq!(meta.topic_partitions.len(), 1);
    assert_eq!(meta.state, TransactionState::ongoing);
    let markers = build_end_txn_markers(meta, TransactionResult::commit);
    assert_eq!(markers.len(), 1);
    assert_eq!(markers[0].topics[0].partitions, vec![0]);
    let results = coord.write_txn_markers(markers);
    assert_eq!(results[0].topics[0].partitions[0].error_code, 0);
    let meta2 = coord.get_transaction("tx".to_string()).unwrap();
    assert_eq!(meta2.state, TransactionState::complete_commit);
    coord
        .add_partitions_to_txn("tx".to_string(), init.producer_id, 1, vec![])
        .unwrap();
    coord
        .end_txn(
            "tx".to_string(),
            init.producer_id,
            1,
            TransactionResult::abort,
        )
        .unwrap();
    assert_eq!(
        coord.get_transaction("tx".to_string()).unwrap().state,
        TransactionState::complete_abort
    );
    assert_eq!(
        coord
            .find_transaction_by_producer_id(init.producer_id)
            .unwrap()
            .transactional_id,
        "tx"
    );
    let bad_marker = WriteTxnMarker {
        producer_id: init.producer_id,
        producer_epoch: 99,
        transaction_result: TransactionResult::commit,
        topics: vec![],
    };
    assert_eq!(
        coord.validate_marker_producer(bad_marker),
        error_invalid_producer_epoch as i16
    );
    assert_eq!(
        hash_group_id("group".to_string()),
        hash_group_id("group".to_string())
    );
    assert!(hash_group_id("group".to_string()) < default_consumer_offsets_partitions as isize);
    assert!(contains_topic_partition(
        vec![TopicPartition {
            topic: "t".to_string(),
            partition: 0
        }],
        TopicPartition {
            topic: "t".to_string(),
            partition: 0
        }
    ));
    let idem = coord.init_producer_id(None, 1000, -1, -1).unwrap();
    assert!(idem.producer_id > 0);
}

#[derive(Default)]
struct MockCluster {
    brokers: HashMap<i32, BrokerInfo>,
    metadata: Option<ClusterMetadata>,
    assignments: HashMap<(String, i32), PartitionAssignment>,
    lock_holder: Option<(String, String)>,
    heartbeats: Vec<BrokerHeartbeat>,
    dead: Vec<i32>,
}

impl BrokerRegistryPort for MockCluster {
    fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        self.brokers
            .get(&broker_id)
            .cloned()
            .ok_or_else(|| "broker not found".to_string())
    }
    fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        Ok(self.brokers.values().cloned().collect())
    }
    fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        Ok(self
            .brokers
            .values()
            .filter(|b| b.status == BrokerStatus::active)
            .cloned()
            .collect())
    }
}
impl BrokerLifecyclePort for MockCluster {
    fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
        self.brokers.insert(info.broker_id, info.clone());
        Ok(info)
    }
    fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        self.brokers.remove(&broker_id);
        Ok(())
    }
    fn update_broker_heartbeat(&mut self, heartbeat: BrokerHeartbeat) -> Result<(), String> {
        self.heartbeats.push(heartbeat);
        Ok(())
    }
}
impl ClusterStatePort for MockCluster {
    fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        self.metadata
            .clone()
            .ok_or_else(|| "no metadata".to_string())
    }
    fn update_cluster_metadata(&mut self, metadata: ClusterMetadata) -> Result<(), String> {
        self.metadata = Some(metadata);
        Ok(())
    }
}
impl PartitionAssignmentPort for MockCluster {
    fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<PartitionAssignment, String> {
        self.assignments
            .get(&(topic_name, partition))
            .cloned()
            .ok_or_else(|| "assignment not found".to_string())
    }
    fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<PartitionAssignment>, String> {
        let mut list: Vec<PartitionAssignment> = self
            .assignments
            .iter()
            .filter(|((t, _), _)| t == &topic_name)
            .map(|(_, a)| a.clone())
            .collect();
        list.sort_by_key(|a| a.partition);
        Ok(list)
    }
    fn update_partition_assignment(
        &mut self,
        assignment: PartitionAssignment,
    ) -> Result<(), String> {
        self.assignments.insert(
            (assignment.topic_name.clone(), assignment.partition),
            assignment,
        );
        Ok(())
    }
}
impl DistributedLockPort for MockCluster {
    fn try_acquire_lock(
        &mut self,
        _lock_name: String,
        holder_id: String,
        _ttl_ms: i64,
    ) -> Result<bool, String> {
        match &self.lock_holder {
            Some((_, h)) if h == &holder_id => Ok(true),
            Some(_) => Ok(false),
            None => {
                self.lock_holder = Some((_lock_name, holder_id));
                Ok(true)
            }
        }
    }
    fn release_lock(&mut self, _lock_name: String, holder_id: String) -> Result<(), String> {
        if let Some((_, h)) = &self.lock_holder {
            if h == &holder_id {
                self.lock_holder = None;
            }
        }
        Ok(())
    }
    fn refresh_lock(
        &mut self,
        _lock_name: String,
        holder_id: String,
        _ttl_ms: i64,
    ) -> Result<bool, String> {
        Ok(self
            .lock_holder
            .as_ref()
            .map(|(_, h)| h == &holder_id)
            .unwrap_or(false))
    }
}
impl BrokerHealthPort for MockCluster {
    fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        self.dead.push(broker_id);
        Ok(())
    }
    fn get_capability(&mut self) -> StorageCapability {
        StorageCapability {
            name: "memory".to_string(),
            supports_multi_broker: true,
            supports_transactions: true,
            supports_compaction: true,
            is_persistent: false,
            is_distributed: true,
        }
    }
}
impl ClusterMetadataPort for MockCluster {}

fn capability() -> StorageCapability {
    StorageCapability {
        name: "memory".to_string(),
        supports_multi_broker: true,
        supports_transactions: true,
        supports_compaction: true,
        is_persistent: false,
        is_distributed: true,
    }
}

#[test]
fn test_broker_registry_and_assigner() {
    let mut reg = new_broker_registry(
        BrokerRegistryConfig {
            broker_id: 1,
            host: "localhost".to_string(),
            port: 9092,
            rack: "r1".to_string(),
            cluster_id: "c1".to_string(),
            version: "0.1".to_string(),
            heartbeat_interval_ms: 1000,
            session_timeout_ms: 5000,
        },
        capability(),
        None,
        None,
        None,
        None,
    );
    let changes = Arc::new(Mutex::new(Vec::new()));
    let c2 = changes.clone();
    reg.set_on_broker_change(Box::new(move |c| c2.lock().unwrap().push(c.reason)));
    let info = reg.register().unwrap();
    assert_eq!(info.broker_id, 1);
    assert_eq!(info.status, BrokerStatus::active);
    assert_eq!(reg.get_local_broker().broker_id, 1);
    assert_eq!(reg.get_broker(1).unwrap().host, "localhost");
    assert_eq!(reg.list_brokers().unwrap().len(), 1);
    assert_eq!(reg.list_active_brokers().unwrap().len(), 1);
    assert_eq!(reg.get_cluster_metadata().unwrap().controller_id, 1);
    assert!(reg.is_multi_broker_enabled());
    assert_eq!(reg.get_capability().name, "memory");
    reg.set_metrics_provider(Box::new(|| BrokerLoad {
        connections: 1,
        requests_per_sec: 2.0,
        bytes_in_per_sec: 3.0,
        bytes_out_per_sec: 4.0,
        cpu_percent: 5.0,
        memory_percent: 6.0,
    }));
    reg.send_heartbeat(BrokerLoad {
        connections: 0,
        requests_per_sec: 0.0,
        bytes_in_per_sec: 0.0,
        bytes_out_per_sec: 0.0,
        cpu_percent: 0.0,
        memory_percent: 0.0,
    })
    .unwrap();
    reg.start_heartbeat_worker();
    assert!(reg.running);
    reg.stop_heartbeat_worker();
    let stale = BrokerInfo {
        broker_id: 2,
        host: "h".to_string(),
        port: 1,
        rack: String::new(),
        security_protocol: "PLAINTEXT".to_string(),
        endpoints: Vec::new(),
        status: BrokerStatus::active,
        registered_at: 0,
        last_heartbeat: 0,
        version: "0.1".to_string(),
        features: Vec::new(),
    };
    reg.brokers.insert(2, stale);
    let expired = reg.check_expired_brokers().unwrap();
    assert_eq!(expired, vec![2]);
    assert_eq!(reg.get_broker(2).unwrap().status, BrokerStatus::dead);
    assert_eq!(changes.lock().unwrap()[0], "register");
    reg.deregister().unwrap();
    assert!(changes.lock().unwrap().contains(&"deregister".to_string()));

    let cluster = Arc::new(Mutex::new(MockCluster::default()));
    struct SharedCluster(Arc<Mutex<MockCluster>>);
    impl BrokerRegistryPort for SharedCluster {
        fn get_broker(&mut self, id: i32) -> Result<BrokerInfo, String> {
            self.0.lock().unwrap().get_broker(id)
        }
        fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
            self.0.lock().unwrap().list_brokers()
        }
        fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
            self.0.lock().unwrap().list_active_brokers()
        }
    }
    impl BrokerLifecyclePort for SharedCluster {
        fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
            self.0.lock().unwrap().register_broker(info)
        }
        fn deregister_broker(&mut self, id: i32) -> Result<(), String> {
            self.0.lock().unwrap().deregister_broker(id)
        }
        fn update_broker_heartbeat(&mut self, hb: BrokerHeartbeat) -> Result<(), String> {
            self.0.lock().unwrap().update_broker_heartbeat(hb)
        }
    }
    impl ClusterStatePort for SharedCluster {
        fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
            self.0.lock().unwrap().get_cluster_metadata()
        }
        fn update_cluster_metadata(&mut self, m: ClusterMetadata) -> Result<(), String> {
            self.0.lock().unwrap().update_cluster_metadata(m)
        }
    }
    impl PartitionAssignmentPort for SharedCluster {
        fn get_partition_assignment(
            &mut self,
            t: String,
            p: i32,
        ) -> Result<PartitionAssignment, String> {
            self.0.lock().unwrap().get_partition_assignment(t, p)
        }
        fn list_partition_assignments(
            &mut self,
            t: String,
        ) -> Result<Vec<PartitionAssignment>, String> {
            self.0.lock().unwrap().list_partition_assignments(t)
        }
        fn update_partition_assignment(&mut self, a: PartitionAssignment) -> Result<(), String> {
            self.0.lock().unwrap().update_partition_assignment(a)
        }
    }
    impl DistributedLockPort for SharedCluster {
        fn try_acquire_lock(&mut self, n: String, h: String, t: i64) -> Result<bool, String> {
            self.0.lock().unwrap().try_acquire_lock(n, h, t)
        }
        fn release_lock(&mut self, n: String, h: String) -> Result<(), String> {
            self.0.lock().unwrap().release_lock(n, h)
        }
        fn refresh_lock(&mut self, n: String, h: String, t: i64) -> Result<bool, String> {
            self.0.lock().unwrap().refresh_lock(n, h, t)
        }
    }
    impl BrokerHealthPort for SharedCluster {
        fn mark_broker_dead(&mut self, id: i32) -> Result<(), String> {
            self.0.lock().unwrap().mark_broker_dead(id)
        }
        fn get_capability(&mut self) -> StorageCapability {
            self.0.lock().unwrap().get_capability()
        }
    }
    impl ClusterMetadataPort for SharedCluster {}

    let brokers = vec![
        BrokerInfo {
            broker_id: 1,
            host: "h1".to_string(),
            port: 1,
            rack: "r1".to_string(),
            security_protocol: "PLAINTEXT".to_string(),
            endpoints: Vec::new(),
            status: BrokerStatus::active,
            registered_at: 0,
            last_heartbeat: 0,
            version: "0.1".to_string(),
            features: Vec::new(),
        },
        BrokerInfo {
            broker_id: 2,
            host: "h2".to_string(),
            port: 2,
            rack: "r2".to_string(),
            security_protocol: "PLAINTEXT".to_string(),
            endpoints: Vec::new(),
            status: BrokerStatus::active,
            registered_at: 0,
            last_heartbeat: 0,
            version: "0.1".to_string(),
            features: Vec::new(),
        },
    ];
    let mut assigner = new_partition_assigner(
        PartitionAssignerServiceConfig {
            broker_id: 1,
            strategy: AssignmentStrategy::round_robin,
            rack_aware: false,
            sticky_assign: false,
            min_partitions_per_broker: 1,
            cluster_id: "c1".to_string(),
        },
        Some(Box::new(SharedCluster(cluster.clone()))),
        Some(Box::new(SharedCluster(cluster.clone()))),
    );
    let assigned = assigner
        .assign_partitions("topic".to_string(), 5, brokers.clone())
        .unwrap();
    assert_eq!(assigned.len(), 5);
    assert_eq!(assigned[0].preferred_broker, 1);
    assert_eq!(assigned[1].preferred_broker, 2);
    assert_eq!(assigned[0].replica_brokers.len(), 2);
    assert_eq!(
        assigner
            .get_partition_leader("topic".to_string(), 0)
            .unwrap(),
        1
    );
    let list = assigner
        .list_partition_assignments("topic".to_string())
        .unwrap();
    assert_eq!(list.len(), 5);
    let rebalanced = assigner
        .rebalance_partitions("topic".to_string(), brokers.clone())
        .unwrap();
    assert_eq!(rebalanced.len(), 5);
    assigner.set_strategy(AssignmentStrategy::range);
    assigner.set_sticky_assign(true);
    let range = assigner.rebalance_range("topic".to_string(), list.clone(), brokers.clone());
    assert_eq!(range.len(), 5);
    let sticky = assigner.rebalance_sticky("topic".to_string(), list.clone(), brokers.clone());
    assert_eq!(sticky.len(), 5);
    let even = assigner.rebalance_even_distribution(list.clone(), brokers.clone(), 2, 1);
    assert_eq!(even.len(), 5);
    assert_eq!(
        assignment_strategy_to_string(AssignmentStrategy::round_robin),
        "round_robin"
    );
    let adapter = new_cluster_port_adapter(Box::new(SharedCluster(cluster.clone())));
    let mut adapter = adapter;
    assert_eq!(adapter.get_capability().name, "memory");
    let _ = adapter.list_brokers();
}

#[test]
fn test_controller_election() {
    let cluster = Arc::new(Mutex::new(MockCluster::default()));
    struct SharedCluster(Arc<Mutex<MockCluster>>);
    impl BrokerRegistryPort for SharedCluster {
        fn get_broker(&mut self, id: i32) -> Result<BrokerInfo, String> {
            self.0.lock().unwrap().get_broker(id)
        }
        fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
            self.0.lock().unwrap().list_brokers()
        }
        fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
            self.0.lock().unwrap().list_active_brokers()
        }
    }
    impl BrokerLifecyclePort for SharedCluster {
        fn register_broker(&mut self, info: BrokerInfo) -> Result<BrokerInfo, String> {
            self.0.lock().unwrap().register_broker(info)
        }
        fn deregister_broker(&mut self, id: i32) -> Result<(), String> {
            self.0.lock().unwrap().deregister_broker(id)
        }
        fn update_broker_heartbeat(&mut self, hb: BrokerHeartbeat) -> Result<(), String> {
            self.0.lock().unwrap().update_broker_heartbeat(hb)
        }
    }
    impl ClusterStatePort for SharedCluster {
        fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
            self.0.lock().unwrap().get_cluster_metadata()
        }
        fn update_cluster_metadata(&mut self, m: ClusterMetadata) -> Result<(), String> {
            self.0.lock().unwrap().update_cluster_metadata(m)
        }
    }
    impl PartitionAssignmentPort for SharedCluster {
        fn get_partition_assignment(
            &mut self,
            t: String,
            p: i32,
        ) -> Result<PartitionAssignment, String> {
            self.0.lock().unwrap().get_partition_assignment(t, p)
        }
        fn list_partition_assignments(
            &mut self,
            t: String,
        ) -> Result<Vec<PartitionAssignment>, String> {
            self.0.lock().unwrap().list_partition_assignments(t)
        }
        fn update_partition_assignment(&mut self, a: PartitionAssignment) -> Result<(), String> {
            self.0.lock().unwrap().update_partition_assignment(a)
        }
    }
    impl DistributedLockPort for SharedCluster {
        fn try_acquire_lock(&mut self, n: String, h: String, t: i64) -> Result<bool, String> {
            self.0.lock().unwrap().try_acquire_lock(n, h, t)
        }
        fn release_lock(&mut self, n: String, h: String) -> Result<(), String> {
            self.0.lock().unwrap().release_lock(n, h)
        }
        fn refresh_lock(&mut self, n: String, h: String, t: i64) -> Result<bool, String> {
            self.0.lock().unwrap().refresh_lock(n, h, t)
        }
    }
    impl BrokerHealthPort for SharedCluster {
        fn mark_broker_dead(&mut self, id: i32) -> Result<(), String> {
            self.0.lock().unwrap().mark_broker_dead(id)
        }
        fn get_capability(&mut self) -> StorageCapability {
            self.0.lock().unwrap().get_capability()
        }
    }
    impl ClusterMetadataPort for SharedCluster {}

    let mut elector = new_controller_elector(
        ControllerElectorConfig {
            broker_id: 1,
            lock_ttl_ms: 30000,
            refresh_interval_ms: 10000,
        },
        Some(Box::new(SharedCluster(cluster.clone()))),
        Some(Box::new(SharedCluster(cluster.clone()))),
    );
    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let e1 = events.clone();
    elector.set_on_become_controller(Box::new(move || {
        e1.lock().unwrap().push("become".to_string())
    }));
    let e2 = events.clone();
    elector.set_on_lose_controller(Box::new(move || {
        e2.lock().unwrap().push("lose".to_string())
    }));
    let e3 = events.clone();
    elector.set_on_controller_changed(Box::new(move |id| {
        e3.lock().unwrap().push(format!("changed:{}", id))
    }));
    assert!(elector.try_become_controller().unwrap());
    assert!(elector.is_controller());
    assert_eq!(elector.get_controller_id(), 1);
    assert!(elector.refresh_controller_lock().unwrap());
    elector.start();
    elector.election_loop();
    assert_eq!(elector.discover_controller().unwrap(), 1);
    elector.resign_controller().unwrap();
    assert!(!elector.is_controller());
    assert!(events.lock().unwrap().contains(&"become".to_string()));
    assert!(events.lock().unwrap().contains(&"lose".to_string()));
    let mut elector2 = new_controller_elector(
        ControllerElectorConfig {
            broker_id: 2,
            lock_ttl_ms: 30000,
            refresh_interval_ms: 10000,
        },
        Some(Box::new(SharedCluster(cluster.clone()))),
        None,
    );
    assert!(elector2.try_become_controller().unwrap());
    elector2.stop();
    let runner = new_controller_task_runner(new_controller_elector(
        ControllerElectorConfig {
            broker_id: 3,
            lock_ttl_ms: 30000,
            refresh_interval_ms: 10000,
        },
        None,
        None,
    ));
    let mut runner = runner;
    let ran = Arc::new(Mutex::new(0));
    let r2 = ran.clone();
    runner.add_task(
        "t".to_string(),
        1000,
        Box::new(move || {
            *r2.lock().unwrap() += 1;
            Ok(())
        }),
    );
    runner.start();
    assert_eq!(*ran.lock().unwrap(), 1);
    runner.stop();
    assert!(!runner.running);
}
