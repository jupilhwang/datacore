use datacore::domain::*;
use datacore::service::group::coordinator::*;
use datacore::service::group::kip848_assignors::*;
use datacore::service::group::kip848_coordinator::*;
use datacore::service::group::kip848_types::{
    KIP848GroupState, MemberSubscription, TopicMetadata as KTopicMetadata,
};
use datacore::service::group::share_assignor::*;
use datacore::service::group::share_coordinator::*;
use datacore::service::group::share_partition::*;
use datacore::service::group::share_session::*;
use datacore::service::port::{
    GroupStoragePort, RecordStoragePort, ShareGroupHeartbeatRequest, SharePartitionPort,
    TopicStoragePort,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

struct MockTopics {
    topics: Arc<Mutex<HashMap<String, TopicMetadata>>>,
}

impl TopicStoragePort for MockTopics {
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
        self.topics.lock().unwrap().insert(name, meta.clone());
        Ok(meta)
    }
    fn delete_topic(&mut self, name: String) -> Result<(), String> {
        self.topics.lock().unwrap().remove(&name);
        Ok(())
    }
    fn list_topics(&mut self) -> Result<Vec<TopicMetadata>, String> {
        Ok(self.topics.lock().unwrap().values().cloned().collect())
    }
    fn get_topic(&mut self, name: String) -> Result<TopicMetadata, String> {
        self.topics
            .lock()
            .unwrap()
            .get(&name)
            .cloned()
            .ok_or_else(|| "topic not found".to_string())
    }
    fn get_topic_by_id(&mut self, topic_id: Vec<u8>) -> Result<TopicMetadata, String> {
        self.topics
            .lock()
            .unwrap()
            .values()
            .find(|t| t.topic_id == topic_id)
            .cloned()
            .ok_or_else(|| "topic not found".to_string())
    }
    fn add_partitions(&mut self, name: String, new_count: isize) -> Result<(), String> {
        if let Some(t) = self.topics.lock().unwrap().get_mut(&name) {
            t.partition_count = new_count;
            Ok(())
        } else {
            Err("not found".to_string())
        }
    }
}

#[derive(Default)]
struct MockRecords {
    data: HashMap<(String, isize), Vec<Record>>,
}

impl RecordStoragePort for MockRecords {
    fn append(
        &mut self,
        topic: String,
        partition: isize,
        records: Vec<Record>,
        _required_acks: i16,
    ) -> Result<AppendResult, String> {
        let entry = self.data.entry((topic, partition)).or_default();
        let base_offset = entry.len() as i64;
        entry.extend(records.clone());
        Ok(AppendResult {
            base_offset,
            log_append_time: 0,
            log_start_offset: 0,
            record_count: records.len() as isize,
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
            .data
            .get(&(topic, partition))
            .cloned()
            .unwrap_or_default();
        let start = offset.max(0) as usize;
        let records: Vec<Record> = entry.into_iter().skip(start).collect();
        Ok(FetchResult {
            records,
            first_offset: offset,
            high_watermark: start as i64,
            last_stable_offset: start as i64,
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
            .data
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

#[derive(Default)]
struct MockShareStorage {
    states: HashMap<(String, String, i32), SharePartitionState>,
}

impl SharePartitionPort for MockShareStorage {
    fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        self.states.insert(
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
        self.states.get(&(group_id, topic_name, partition)).cloned()
    }
    fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        self.states.remove(&(group_id, topic_name, partition));
        Ok(())
    }
    fn load_all_share_partition_states(&mut self, group_id: String) -> Vec<SharePartitionState> {
        self.states
            .values()
            .filter(|s| s.group_id == group_id)
            .cloned()
            .collect()
    }
}

struct MockGroupStorage {
    groups: HashMap<String, ConsumerGroup>,
}

impl GroupStoragePort for MockGroupStorage {
    fn save_group(&mut self, group: ConsumerGroup) -> Result<(), String> {
        self.groups.insert(group.group_id.clone(), group);
        Ok(())
    }
    fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        self.groups
            .get(&group_id)
            .cloned()
            .ok_or_else(|| "group not found".to_string())
    }
    fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        self.groups.remove(&group_id);
        Ok(())
    }
    fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        Ok(self
            .groups
            .values()
            .map(|g| GroupInfo {
                group_id: g.group_id.clone(),
                protocol_type: g.protocol_type.clone(),
                state: g.state.str(),
            })
            .collect())
    }
}

fn record(value: &str, ts: i64) -> Record {
    Record {
        key: Vec::new(),
        value: value.as_bytes().to_vec(),
        headers: HashMap::new(),
        timestamp: ts,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: 0,
        producer_epoch: 0,
    }
}

fn share_config() -> ShareGroupConfig {
    ShareGroupConfig {
        record_lock_duration_ms: 60000,
        delivery_attempt_limit: 2,
        max_partition_locks: 10,
        heartbeat_interval_ms: 3000,
        session_timeout_ms: 45000,
        max_share_sessions: 100,
    }
}

#[test]
fn test_kip848_assignors() {
    let topics = HashMap::from([(
        "t".to_string(),
        KTopicMetadata {
            topic_id: b"t".to_vec(),
            topic_name: "t".to_string(),
            partition_count: 5,
        },
    )]);
    let members = vec![
        MemberSubscription {
            member_id: "a".to_string(),
            instance_id: None,
            rack_id: None,
            topics: vec!["t".to_string()],
            owned_partitions: vec![],
        },
        MemberSubscription {
            member_id: "b".to_string(),
            instance_id: None,
            rack_id: None,
            topics: vec!["t".to_string()],
            owned_partitions: vec![],
        },
    ];
    let range = new_range_assignor()
        .assign(members.clone(), topics.clone())
        .unwrap();
    assert_eq!(range["a"].len(), 3);
    assert_eq!(range["b"].len(), 2);
    assert_eq!(range["a"][0].partition, 0);
    assert_eq!(range["b"][0].partition, 3);
    let rr = new_round_robin_assignor()
        .assign(members.clone(), topics.clone())
        .unwrap();
    assert_eq!(rr["a"].len(), 3);
    assert_eq!(rr["b"].len(), 2);
    let sticky = new_sticky_assignor()
        .assign(members.clone(), topics.clone())
        .unwrap();
    assert_eq!(sticky["a"].len() + sticky["b"].len(), 5);
    let uniform = new_uniform_assignor().assign(members, topics).unwrap();
    assert_eq!(uniform["a"].len(), 3);
    assert_eq!(
        new_cooperative_sticky_assignor().name(),
        "cooperative-sticky"
    );
    assert_eq!(new_range_assignor().name(), "range");
}

#[test]
fn test_classic_group_coordinator() {
    let storage = Box::new(MockGroupStorage {
        groups: HashMap::new(),
    });
    let mut coord = new_group_coordinator(storage);
    let protocols = vec![Protocol {
        name: "range".to_string(),
        metadata: b"meta".to_vec(),
    }];
    let j1 = coord.join_group(JoinGroupRequest {
        group_id: "g1".to_string(),
        session_timeout_ms: 10000,
        rebalance_timeout_ms: 30000,
        member_id: String::new(),
        group_instance_id: String::new(),
        protocol_type: "consumer".to_string(),
        protocols: protocols.clone(),
    });
    assert_eq!(j1.error_code, 0);
    assert_eq!(j1.generation_id, 1);
    assert_eq!(j1.leader, j1.member_id);
    assert_eq!(j1.members.len(), 1);
    let j2 = coord.join_group(JoinGroupRequest {
        group_id: "g1".to_string(),
        session_timeout_ms: 10000,
        rebalance_timeout_ms: 30000,
        member_id: String::new(),
        group_instance_id: String::new(),
        protocol_type: "consumer".to_string(),
        protocols,
    });
    assert_eq!(j2.members.len(), 2);
    assert_eq!(j2.generation_id, 2);
    let sync = coord.sync_group(SyncGroupRequest {
        group_id: "g1".to_string(),
        generation_id: 2,
        member_id: j1.member_id.clone(),
        assignments: vec![
            MemberAssignment {
                member_id: j1.member_id.clone(),
                assignment: b"a1".to_vec(),
            },
            MemberAssignment {
                member_id: j2.member_id.clone(),
                assignment: b"a2".to_vec(),
            },
        ],
    });
    assert_eq!(sync.error_code, 0);
    assert_eq!(sync.assignment, b"a1");
    let hb = coord.heartbeat(HeartbeatRequest {
        group_id: "g1".to_string(),
        generation_id: 2,
        member_id: j1.member_id.clone(),
    });
    assert_eq!(hb.error_code, 0);
    let bad_hb = coord.heartbeat(HeartbeatRequest {
        group_id: "g1".to_string(),
        generation_id: 99,
        member_id: j1.member_id.clone(),
    });
    assert_eq!(bad_hb.error_code, 22);
    let bad_sync = coord.sync_group(SyncGroupRequest {
        group_id: "g1".to_string(),
        generation_id: 1,
        member_id: j1.member_id.clone(),
        assignments: vec![],
    });
    assert_eq!(bad_sync.error_code, 22);
    let groups = coord.list_groups().unwrap();
    assert_eq!(groups.len(), 1);
    assert_eq!(
        coord
            .describe_group("g1".to_string())
            .unwrap()
            .members
            .len(),
        2
    );
    assert_eq!(coord.leave_group("g1".to_string(), j1.member_id.clone()), 0);
    assert_eq!(
        coord
            .describe_group("g1".to_string())
            .unwrap()
            .members
            .len(),
        1
    );
    assert_eq!(
        coord.leave_group("g1".to_string(), "missing".to_string()),
        25
    );
}

#[test]
fn test_kip848_coordinator() {
    let topics = Arc::new(Mutex::new(HashMap::new()));
    topics.lock().unwrap().insert(
        "t".to_string(),
        TopicMetadata {
            name: "t".to_string(),
            topic_id: b"t".to_vec(),
            partition_count: 4,
            config: HashMap::new(),
            is_internal: false,
        },
    );
    let storage = Box::new(MockTopics {
        topics: topics.clone(),
    });
    let mut coord = new_kip848_coordinator(storage);
    let r1 = coord
        .process_heartbeat(
            "g".to_string(),
            String::new(),
            0,
            None,
            None,
            0,
            vec!["t".to_string()],
            None,
        )
        .unwrap();
    assert_eq!(r1.error_code, 0);
    assert_eq!(r1.member_epoch, 1);
    assert_eq!(r1.assignment.unwrap().len(), 4);
    let r2 = coord
        .process_heartbeat(
            "g".to_string(),
            String::new(),
            0,
            None,
            None,
            0,
            vec!["t".to_string()],
            None,
        )
        .unwrap();
    assert_eq!(r2.error_code, 0);
    let g = coord.get_group("g".to_string()).unwrap();
    assert_eq!(g.members.len(), 2);
    assert_eq!(g.state, KIP848GroupState::stable);
    let hb = coord
        .process_heartbeat(
            "g".to_string(),
            r1.member_id.clone(),
            1,
            None,
            None,
            0,
            vec!["t".to_string()],
            None,
        )
        .unwrap();
    assert_eq!(hb.error_code, 0);
    let fenced = coord
        .process_heartbeat(
            "g".to_string(),
            r1.member_id.clone(),
            99,
            None,
            None,
            0,
            vec![],
            None,
        )
        .unwrap();
    assert_eq!(fenced.error_code, 22);
    assert_eq!(coord.list_groups().len(), 1);
    let leave = coord
        .handle_leave(
            *coord.get_group("g".to_string()).unwrap(),
            r1.member_id.clone(),
            0,
        )
        .unwrap();
    assert_eq!(leave.error_code, 0);
    assert_eq!(coord.get_group("g".to_string()).unwrap().members.len(), 1);
    coord.expire_members().unwrap();
}

#[test]
fn test_share_group_coordinator_and_partitions() {
    let topics = Arc::new(Mutex::new(HashMap::new()));
    topics.lock().unwrap().insert(
        "t".to_string(),
        TopicMetadata {
            name: "t".to_string(),
            topic_id: b"t".to_vec(),
            partition_count: 2,
            config: HashMap::new(),
            is_internal: false,
        },
    );
    let records = Arc::new(Mutex::new(MockRecords::default()));
    records.lock().unwrap().data.insert(
        ("t".to_string(), 0),
        vec![record("a", 1), record("b", 2), record("c", 3)],
    );
    struct SharedRecords(Arc<Mutex<MockRecords>>);
    impl RecordStoragePort for SharedRecords {
        fn append(
            &mut self,
            t: String,
            p: isize,
            r: Vec<Record>,
            a: i16,
        ) -> Result<AppendResult, String> {
            self.0.lock().unwrap().append(t, p, r, a)
        }
        fn fetch(&mut self, t: String, p: isize, o: i64, m: isize) -> Result<FetchResult, String> {
            self.0.lock().unwrap().fetch(t, p, o, m)
        }
        fn delete_records(&mut self, t: String, p: isize, b: i64) -> Result<(), String> {
            self.0.lock().unwrap().delete_records(t, p, b)
        }
        fn get_partition_info(&mut self, t: String, p: isize) -> Result<PartitionInfo, String> {
            self.0.lock().unwrap().get_partition_info(t, p)
        }
    }
    let mut coord = new_share_group_coordinator(
        Box::new(MockTopics { topics }),
        Box::new(SharedRecords(records.clone())),
        Box::new(MockShareStorage::default()),
        share_config(),
    );
    let hb = coord.heartbeat(ShareGroupHeartbeatRequest {
        group_id: "sg".to_string(),
        member_id: String::new(),
        member_epoch: 0,
        rack_id: "r1".to_string(),
        subscribed_topic_names: vec!["t".to_string()],
    });
    assert_eq!(hb.error_code, 0);
    assert_eq!(hb.member_epoch, 1);
    assert_eq!(hb.assignment.len(), 1);
    assert_eq!(hb.assignment[0].partitions.len(), 2);
    let acquired = coord.acquire_records(
        "sg".to_string(),
        hb.member_id.clone(),
        "t".to_string(),
        0,
        2,
    );
    assert_eq!(acquired.len(), 2);
    assert_eq!(acquired[0].offset, 0);
    assert_eq!(acquired[1].offset, 1);
    let res = coord.acknowledge_records(
        "sg".to_string(),
        hb.member_id.clone(),
        AcknowledgementBatch {
            topic_name: "t".to_string(),
            partition: 0,
            first_offset: 0,
            last_offset: 0,
            acknowledge_type: AcknowledgeType::accept,
            gap_offsets: vec![],
        },
    );
    assert_eq!(res.error_code, 0);
    let res2 = coord.acknowledge_records(
        "sg".to_string(),
        hb.member_id.clone(),
        AcknowledgementBatch {
            topic_name: "t".to_string(),
            partition: 0,
            first_offset: 1,
            last_offset: 1,
            acknowledge_type: AcknowledgeType::release,
            gap_offsets: vec![],
        },
    );
    assert_eq!(res2.error_code, 0);
    let sp = coord
        .get_partition("sg".to_string(), "t".to_string(), 0)
        .unwrap();
    assert_eq!(sp.start_offset, 1);
    assert_eq!(sp.total_acknowledged, 1);
    assert_eq!(sp.total_released, 1);
    let stats = coord.get_stats("sg".to_string());
    assert_eq!(stats.member_count, 1);
    assert_eq!(stats.partition_count, 1);
    let session = coord.get_or_create_session("sg".to_string(), hb.member_id.clone());
    assert_eq!(session.session_epoch, 0);
    let updated = coord
        .update_session(
            "sg".to_string(),
            hb.member_id.clone(),
            0,
            vec![ShareSessionPartition {
                topic_id: b"t".to_vec(),
                topic_name: "t".to_string(),
                partition: 1,
            }],
            vec![],
        )
        .unwrap();
    assert_eq!(updated.session_epoch, 1);
    assert_eq!(updated.partitions.len(), 1);
    assert!(coord
        .update_session("sg".to_string(), hb.member_id.clone(), 0, vec![], vec![])
        .is_err());
    let hb2 = coord.heartbeat(ShareGroupHeartbeatRequest {
        group_id: "sg".to_string(),
        member_id: hb.member_id.clone(),
        member_epoch: 1,
        rack_id: "r1".to_string(),
        subscribed_topic_names: vec!["t".to_string()],
    });
    assert_eq!(hb2.error_code, 0);
    assert_eq!(hb2.member_epoch, 1);
    let hb3 = coord.heartbeat(ShareGroupHeartbeatRequest {
        group_id: "sg".to_string(),
        member_id: hb.member_id.clone(),
        member_epoch: 1,
        rack_id: "r1".to_string(),
        subscribed_topic_names: vec!["t".to_string(), "t2".to_string()],
    });
    assert_eq!(hb3.error_code, 0);
    assert_eq!(hb3.member_epoch, 1);
    assert!(coord
        .leave_group("sg".to_string(), hb.member_id.clone())
        .is_ok());
    assert_eq!(coord.get_group("sg".to_string()).unwrap().members.len(), 0);
    assert_eq!(coord.list_groups(), vec!["sg".to_string()]);
    coord.release_expired_locks();
    coord.remove_expired_members();
    assert!(coord.delete_group("sg".to_string()).is_ok());
    assert!(coord.delete_group("sg".to_string()).is_err());
    let mut mgr = new_share_partition_manager(
        Box::new(SharedRecords(records)),
        Box::new(MockShareStorage::default()),
    );
    let p = mgr.get_or_create_partition("g".to_string(), "t".to_string(), 0);
    assert_eq!(p.partition, 0);
    let (count, _, _, _, _) = mgr.get_partition_stats("g".to_string());
    assert_eq!(count, 1);
    mgr.persist_all_states().unwrap();
    mgr.load_all_states("g".to_string());
    assert!(mgr
        .get_partition("g".to_string(), "t".to_string(), 0)
        .is_some());
    assert!(mgr
        .load_state("g".to_string(), "t".to_string(), 0)
        .is_some());
    let mut sessions = new_share_session_manager();
    let s = sessions.get_or_create_session("g".to_string(), "m".to_string());
    assert_eq!(s.session_epoch, 0);
    sessions.close_session("g".to_string(), "m".to_string());
    assert!(sessions
        .get_session("g".to_string(), "m".to_string())
        .is_some());
    sessions.delete_sessions_for_group("g".to_string());
    assert!(sessions
        .get_session("g".to_string(), "m".to_string())
        .is_none());
    let assignor = new_simple_assignor();
    assert_eq!(assignor.name(), "simple");
    let assigned = assignor.assign(
        vec![ShareMemberSubscription {
            member_id: "m1".to_string(),
            rack_id: String::new(),
            topics: vec!["t".to_string()],
        }],
        HashMap::from([(
            "t".to_string(),
            ShareTopicMetadata {
                topic_id: b"t".to_vec(),
                topic_name: "t".to_string(),
                partition_count: 3,
            },
        )]),
    );
    assert_eq!(assigned["m1"][0].partitions.len(), 3);
    assert!(!generate_member_id().is_empty());
    assert!(arrays_equal(vec!["a".to_string()], vec!["a".to_string()]));
}
