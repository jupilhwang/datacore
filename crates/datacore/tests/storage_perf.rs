use datacore::domain::*;
use datacore::infra::observability::logger::*;
use datacore::infra::performance::benchmarks::*;
use datacore::infra::performance::core::*;
use datacore::infra::performance::engines::*;
use datacore::infra::performance::sysio::*;
use datacore::infra::performance::*;
use datacore::infra::replication::*;
use datacore::infra::storage::plugins::postgres::*;
use datacore::service::port::*;
use std::collections::HashMap;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

fn pg_config() -> PostgresConfig {
    PostgresConfig {
        host: "localhost".to_string(),
        port: 5432,
        user: "u".to_string(),
        password: "p".to_string(),
        database: "db".to_string(),
        pool_size: 4,
        sslmode: "disable".to_string(),
        cluster_id: "c1".to_string(),
    }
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

fn rec(v: &str, ts: i64) -> Record {
    Record {
        key: b"k".to_vec(),
        value: v.as_bytes().to_vec(),
        headers: HashMap::from([("h".to_string(), b"v".to_vec())]),
        timestamp: ts,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

#[test]
fn test_postgres_adapter() {
    assert!(new_postgres_adapter(PostgresConfig {
        host: String::new(),
        ..pg_config()
    })
    .is_err());
    let mut a = new_postgres_adapter(pg_config()).unwrap();
    assert_eq!(a.get_storage_capability().name, "postgresql");
    assert!(matches!(a.health_check().unwrap(), HealthStatus::healthy));
    let t = a.create_topic("t".to_string(), 2, topic_config()).unwrap();
    assert_eq!(t.partition_count, 2);
    assert!(a.create_topic("t".to_string(), 2, topic_config()).is_err());
    assert_eq!(a.get_topic("t".to_string()).unwrap().name, "t");
    assert_eq!(a.get_topic_by_id(b"t".to_vec()).unwrap().name, "t");
    assert_eq!(a.list_topics().unwrap().len(), 1);
    a.add_partitions("t".to_string(), 3).unwrap();
    assert_eq!(a.get_topic("t".to_string()).unwrap().partition_count, 3);
    let res = a
        .append("t".to_string(), 0, vec![rec("a", 1), rec("b", 2)], 1)
        .unwrap();
    assert_eq!(res.base_offset, 0);
    assert_eq!(res.record_count, 2);
    let fetch = a.fetch("t".to_string(), 0, 0, 1024).unwrap();
    assert_eq!(fetch.records.len(), 2);
    assert_eq!(fetch.records[0].value, b"a");
    assert_eq!(fetch.high_watermark, 2);
    let info = a.get_partition_info("t".to_string(), 0).unwrap();
    assert_eq!(info.latest_offset, 2);
    a.delete_records("t".to_string(), 0, 1).unwrap();
    assert_eq!(
        a.fetch("t".to_string(), 0, 0, 1024).unwrap().records.len(),
        1
    );
    a.commit_offsets(
        "g".to_string(),
        vec![PartitionOffset {
            topic: "t".to_string(),
            partition: 0,
            offset: 2,
            leader_epoch: -1,
            metadata: "m".to_string(),
        }],
    )
    .unwrap();
    let offs = a
        .fetch_offsets(
            "g".to_string(),
            vec![
                TopicPartition {
                    topic: "t".to_string(),
                    partition: 0,
                },
                TopicPartition {
                    topic: "t".to_string(),
                    partition: 1,
                },
            ],
        )
        .unwrap();
    assert_eq!(offs[0].offset, 2);
    assert_eq!(offs[1].offset, -1);
    let group = ConsumerGroup {
        group_id: "g1".to_string(),
        generation_id: 3,
        protocol_type: "consumer".to_string(),
        protocol: "range".to_string(),
        leader: "m1".to_string(),
        state: GroupState::stable,
        members: vec![GroupMember {
            member_id: "m1".to_string(),
            group_instance_id: String::new(),
            client_id: "c".to_string(),
            client_host: "h".to_string(),
            metadata: vec![1],
            assignment: vec![2],
        }],
        members_map: HashMap::from([("m1".to_string(), 0isize)]),
    };
    a.save_group(group).unwrap();
    assert_eq!(a.load_group("g1".to_string()).unwrap().generation_id, 3);
    assert_eq!(a.list_groups().unwrap().len(), 1);
    a.delete_group("g1".to_string()).unwrap();
    assert!(a.load_group("g1".to_string()).is_err());
    let mut state = SharePartitionState {
        group_id: "sg".to_string(),
        topic_name: "t".to_string(),
        partition: 0,
        start_offset: 1,
        end_offset: 3,
        record_states: HashMap::from([(1, 2u8)]),
        acquired_records: HashMap::new(),
        delivery_counts: HashMap::from([(1, 1i32)]),
        total_acquired: 1,
        total_acknowledged: 1,
        total_released: 0,
        total_rejected: 0,
    };
    a.save_share_partition_state(state.clone()).unwrap();
    let loaded = a
        .load_share_partition_state("sg".to_string(), "t".to_string(), 0)
        .unwrap();
    assert_eq!(loaded.start_offset, 1);
    assert_eq!(a.load_all_share_partition_states("sg".to_string()).len(), 1);
    state.start_offset = 2;
    a.save_share_partition_state(state).unwrap();
    a.delete_share_partition_state("sg".to_string(), "t".to_string(), 0)
        .unwrap();
    a.init_schema().unwrap();
    a.load_topic_cache().unwrap();
    assert!(a.topic_cache.contains_key("t"));
    let stats = a.get_stats().unwrap();
    assert_eq!(stats.topic_count, 1);
    assert_eq!(stats.total_records, 1);
    let metrics = a.get_metrics();
    assert!(metrics.append_count >= 1);
    assert!(a.get_metrics_summary().contains("queries="));
    a.reset_metrics();
    assert_eq!(a.get_metrics().query_count, 0);
    assert!(build_batch_insert_query(
        "tbl".to_string(),
        vec!["a".to_string(), "b".to_string()],
        2,
        2
    )
    .contains("($1, $2), ($3, $4)"));
    assert_eq!(
        get_row_str(serde_json::json!(["x"]), 0, "d".to_string()),
        "x"
    );
    assert_eq!(get_row_int(serde_json::json!([5]), 0, 0), 5);
    assert_eq!(get_row_i64(serde_json::json!({"0": 7}), 0, 0), 7);
    assert_eq!(parse_pg_int_array("{1,2,3}".to_string()), vec![1, 2, 3]);
    assert_eq!(format_pg_int_array(vec![1, 2]), "{1,2}");
    assert_eq!(parse_hex_string("0a0b".to_string()), vec![10, 11]);
    assert_eq!(parse_pg_bytea("\\x0a0b".to_string()), vec![10, 11]);
    assert_eq!(format_pg_bytea(vec![10, 11]), "\\x0a0b");
    assert!(is_octal("755".to_string()));
    assert_eq!(parse_octal("755".to_string()), 493);
    assert_eq!(broker_status_to_string(BrokerStatus::active), "ACTIVE");
    assert_eq!(
        string_to_broker_status("dead".to_string()),
        BrokerStatus::dead
    );

    let mut port = a.get_cluster_metadata_port().unwrap();
    let broker = BrokerInfo {
        broker_id: 1,
        host: "h".to_string(),
        port: 9092,
        rack: "r".to_string(),
        security_protocol: "PLAINTEXT".to_string(),
        endpoints: vec![BrokerEndpoint {
            name: "kafka".to_string(),
            host: "h".to_string(),
            port: 9092,
            security_protocol: "PLAINTEXT".to_string(),
        }],
        status: BrokerStatus::active,
        registered_at: 0,
        last_heartbeat: 0,
        version: "1".to_string(),
        features: vec![],
    };
    port.register_broker(broker.clone()).unwrap();
    assert_eq!(port.get_broker(1).unwrap().host, "h");
    assert_eq!(port.list_brokers().unwrap().len(), 1);
    assert_eq!(port.list_active_brokers().unwrap().len(), 1);
    port.update_broker_heartbeat(BrokerHeartbeat {
        broker_id: 1,
        timestamp: 123,
        current_load: BrokerLoad {
            connections: 0,
            requests_per_sec: 0.0,
            bytes_in_per_sec: 0.0,
            bytes_out_per_sec: 0.0,
            cpu_percent: 0.0,
            memory_percent: 0.0,
        },
        wants_shutdown: false,
    })
    .unwrap();
    let mut meta = port.get_cluster_metadata().unwrap();
    assert_eq!(meta.brokers.len(), 1);
    meta.controller_id = 1;
    port.update_cluster_metadata(meta).unwrap();
    assert_eq!(port.get_cluster_metadata().unwrap().controller_id, 1);
    let assignment = PartitionAssignment {
        topic_name: "t".to_string(),
        topic_id: b"t".to_vec(),
        partition: 0,
        preferred_broker: 1,
        replica_brokers: vec![1],
        isr_brokers: vec![1],
        partition_epoch: 1,
        assigned_at: 0,
        reassigned_at: 0,
    };
    port.update_partition_assignment(assignment).unwrap();
    assert_eq!(
        port.get_partition_assignment("t".to_string(), 0)
            .unwrap()
            .preferred_broker,
        1
    );
    assert_eq!(
        port.list_partition_assignments("t".to_string())
            .unwrap()
            .len(),
        1
    );
    assert!(port
        .try_acquire_lock("l".to_string(), "a".to_string(), 10000)
        .unwrap());
    assert!(!port
        .try_acquire_lock("l".to_string(), "b".to_string(), 10000)
        .unwrap());
    assert!(port
        .refresh_lock("l".to_string(), "a".to_string(), 10000)
        .unwrap());
    port.release_lock("l".to_string(), "a".to_string()).unwrap();
    assert!(port
        .try_acquire_lock("l".to_string(), "b".to_string(), 10000)
        .unwrap());
    port.mark_broker_dead(1).unwrap();
    assert_eq!(port.get_broker(1).unwrap().status, BrokerStatus::dead);
    assert_eq!(port.get_capability().name, "postgresql");
    port.deregister_broker(1).unwrap();
    assert!(port.get_broker(1).is_err());
    a.close();
    assert!(a.health_check().is_err());
}

fn sample_msg(t: ReplicationType) -> ReplicationMessage {
    ReplicationMessage {
        msg_type: t,
        correlation_id: "corr-1".to_string(),
        sender_id: "b1".to_string(),
        timestamp: 1234,
        topic: "t".to_string(),
        partition: 0,
        offset: 5,
        records_data: vec![1, 2, 3],
        success: true,
        error_msg: "none".to_string(),
    }
}

#[test]
fn test_replication_protocol_and_pool() {
    let bp = BinaryProtocol {};
    for t in [
        ReplicationType::replicate,
        ReplicationType::replicate_ack,
        ReplicationType::flush_ack,
        ReplicationType::heartbeat,
        ReplicationType::recover,
    ] {
        let msg = sample_msg(t);
        let encoded = bp.encode(msg.clone()).unwrap();
        assert_eq!(encoded.len() as isize, calc_payload_size(msg));
        let decoded = bp.decode(encoded).unwrap();
        assert_eq!(decoded.msg_type, t);
        assert_eq!(decoded.topic, "t");
        assert_eq!(decoded.records_data, vec![1, 2, 3]);
        assert!(decoded.success);
        assert_eq!(decoded.error_msg, "none");
    }
    assert!(bp.decode(vec![9, 0, 0]).is_err());
    let json = serialize_replication_message(sample_msg(ReplicationType::replicate));
    let parsed = parse_message(json).unwrap();
    assert_eq!(parsed.msg_type, ReplicationType::replicate);
    assert_eq!(parsed.records_data, vec![1, 2, 3]);
    let proto = Protocol {};
    let wire = proto
        .encode(sample_msg(ReplicationType::heartbeat))
        .unwrap();
    assert_eq!(
        proto.decode(wire).unwrap().msg_type,
        ReplicationType::heartbeat
    );
    assert_eq!(
        proto
            .decode_payload(
                proto
                    .encode(sample_msg(ReplicationType::flush_ack))
                    .unwrap()
            )
            .unwrap()
            .msg_type,
        ReplicationType::flush_ack
    );
    let helper_decoded = decode_fields(
        bp.encode(sample_msg(ReplicationType::replicate)).unwrap(),
        0,
    )
    .unwrap();
    assert_eq!(helper_decoded.offset, 5);
    assert_eq!(decode_msg_type(2).unwrap(), ReplicationType::flush_ack);
    assert!(decode_msg_type(99).is_err());
    let raw = bp.encode(sample_msg(ReplicationType::replicate)).unwrap();
    assert_eq!(read_i16(raw.clone(), 0).unwrap(), 0);
    assert_eq!(read_string(raw.clone(), 1).unwrap().0, "corr-1");
    let buf = Vec::new();
    write_i16(buf.clone(), 1);
    write_i32(buf.clone(), 1);
    write_i64(buf.clone(), 1);
    write_bytes(buf.clone(), vec![1]);
    let _ = write_string(buf, "x".to_string());

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut pool = ConnectionPool {
        connections: HashMap::new(),
        mtx: std::sync::Mutex::new(()),
        closed: false,
        max_per_host: 4,
        max_idle_time_ms: 10000,
    };
    let pc = pool.acquire(addr.clone()).unwrap();
    let (server_conn, _) = listener.accept().unwrap();
    drop(server_conn);
    let pc = *pc;
    pool.release(pc);
    assert_eq!(pool.pool_size(), 1);
    assert_eq!(pool.cleanup_idle(), 0);
    pool.close_all();
    assert!(pool.acquire(addr).is_err());

    let mut client = Client {
        binary_protocol: BinaryProtocol {},
        timeout_ms: 100,
        logger: new_logger(LoggerConfig::default()),
        pool: Box::new(ConnectionPool {
            connections: HashMap::new(),
            mtx: std::sync::Mutex::new(()),
            closed: false,
            max_per_host: 4,
            max_idle_time_ms: 1000,
        }),
    };
    assert!(client
        .send_with_retry(
            "127.0.0.1:1".to_string(),
            sample_msg(ReplicationType::heartbeat),
            0
        )
        .is_err());
    client.send_fire_forget(
        "127.0.0.1:1".to_string(),
        sample_msg(ReplicationType::heartbeat),
    );
    client.send_async(
        "127.0.0.1:1".to_string(),
        sample_msg(ReplicationType::heartbeat),
    );
    client.close();
}

#[test]
fn test_replication_manager_and_server() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let server_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut manager = Manager {
        broker_id: "b1".to_string(),
        config: ReplicationConfig {
            enabled: false,
            replication_port: 0,
            replica_count: 2,
            replica_timeout_ms: 5000,
            heartbeat_interval_ms: 1000,
            reassignment_interval_ms: 1000,
            orphan_cleanup_interval_ms: 1000,
            retry_count: 1,
            replica_buffer_ttl_ms: 60000,
            max_replica_buffer_size_bytes: 0,
        },
        binary_protocol: BinaryProtocol {},
        server: Box::new(Server {
            port: 0,
            listener: server_listener,
            binary_protocol: BinaryProtocol {},
            handler: Box::new(Ok),
            running_flag: 0,
            read_timeout_ms: 1000,
            mtx: std::sync::Mutex::new(()),
            logger: new_logger(LoggerConfig::default()),
        }),
        client: Box::new(Client {
            binary_protocol: BinaryProtocol {},
            timeout_ms: 500,
            logger: new_logger(LoggerConfig::default()),
            pool: Box::new(ConnectionPool {
                connections: HashMap::new(),
                mtx: std::sync::Mutex::new(()),
                closed: false,
                max_per_host: 4,
                max_idle_time_ms: 1000,
            }),
        }),
        replica_buffers: HashMap::new(),
        assignments: HashMap::new(),
        broker_health: HashMap::new(),
        stats: ReplicationStats {
            total_replicated: 0,
            total_ack_received: 0,
            total_flush_ack_sent: 0,
            total_orphans_cleaned: 0,
            last_heartbeat_time: 0,
            replica_lag_ms: 0,
            total_retry_exhausted: 0,
            total_ttl_dropped: 0,
            total_buffer_overflow: 0,
        },
        metrics: new_replication_metrics(),
        total_buffer_bytes: 0,
        replica_buffers_lock: std::sync::Mutex::new(()),
        assignments_lock: std::sync::Mutex::new(()),
        broker_health_lock: std::sync::Mutex::new(()),
        stats_lock: std::sync::Mutex::new(()),
        metrics_lock: std::sync::Mutex::new(()),
        partition_metrics: HashMap::new(),
        partition_metrics_lock: std::sync::Mutex::new(()),
        cluster_broker_refs: vec![
            BrokerRef {
                broker_id: "b1".to_string(),
                addr: addr.clone(),
            },
            BrokerRef {
                broker_id: "b2".to_string(),
                addr,
            },
        ],
        cluster_broker_refs_lock: std::sync::Mutex::new(()),
        logger: new_logger(LoggerConfig::default()),
        running_flag: 0,
    };
    manager.start().unwrap();
    assert!(manager.server.is_running());
    manager.update_cluster_broker_refs(vec![
        BrokerRef {
            broker_id: "b1".to_string(),
            addr: "127.0.0.1:1".to_string(),
        },
        BrokerRef {
            broker_id: "b2".to_string(),
            addr: "127.0.0.1:2".to_string(),
        },
    ]);
    manager.assign_replicas("t".to_string(), 0).unwrap();
    let key = "t:0".to_string();
    assert_eq!(manager.get_assignment_leader(key.clone()).unwrap(), "b1");
    assert_eq!(
        manager.get_replica_brokers(key.clone()).unwrap(),
        vec!["b2".to_string()]
    );
    assert_eq!(
        manager
            .get_or_create_replica_brokers(key.clone(), "t".to_string(), 0)
            .unwrap()
            .len(),
        1
    );
    manager
        .store_replica_buffer(ReplicaBuffer {
            topic: "t".to_string(),
            partition: 0,
            offset: 1,
            records_data: vec![1, 2],
            timestamp: 0,
        })
        .unwrap();
    assert_eq!(manager.get_all_replica_buffers().unwrap().len(), 1);
    manager.record_stats_replicate();
    manager.record_stats_ack();
    manager.record_stats_flush_ack();
    manager.record_stats_heartbeat();
    manager.record_stats_orphans_cleaned(2);
    manager.record_stats_ttl_dropped(1);
    manager.record_stats_buffer_overflow();
    manager.record_partition_sent(key.clone(), "t".to_string(), 0, 10);
    manager.record_partition_acked(key.clone(), "t".to_string(), 0, 5.0);
    manager.flush_metrics_rates();
    let stats = manager.get_stats();
    assert_eq!(stats.total_replicated, 1);
    assert_eq!(stats.total_ack_received, 1);
    assert_eq!(stats.total_flush_ack_sent, 1);
    let metrics = manager.get_metrics();
    assert_eq!(metrics.pending_requests, 0);
    assert_eq!(manager.get_partition_metrics().len(), 1);
    manager.update_broker_health(
        "b1".to_string(),
        ReplicationHealth {
            broker_id: "b1".to_string(),
            is_alive: true,
            last_heartbeat: 0,
            lag_ms: 0,
            pending_count: 0,
        },
    );
    assert_eq!(manager.get_broker_health_snapshot().len(), 1);
    assert_eq!(manager.get_cluster_broker_refs_snapshot().len(), 2);
    manager.update_cluster_broker_refs(vec![BrokerRef {
        broker_id: "b1".to_string(),
        addr: "127.0.0.1:1".to_string(),
    }]);
    let refs = manager.get_cluster_broker_refs_snapshot();
    assert!(manager.get_alive_broker_addrs(refs).len() <= 2);
    manager.heartbeat_worker();
    manager.reassignment_worker();
    manager.orphan_cleanup_worker();
    let handler = manager.create_handler();
    let resp = handler(sample_msg(ReplicationType::replicate)).unwrap();
    assert_eq!(resp.msg_type, ReplicationType::replicate_ack);
    assert!(resp.success);
    assert!(manager
        .send_replicate("t".to_string(), 0, 1, vec![1, 2, 3])
        .is_ok());
    manager.send_replicate_async(
        "127.0.0.1:1".to_string(),
        sample_msg(ReplicationType::heartbeat),
    );
    assert!(manager.send_flush_ack("t".to_string(), 0, 1).is_ok());
    assert!(manager.recover_replica("t".to_string(), 0, 0).is_ok());
    manager
        .delete_replica_buffer("t".to_string(), 0, 1)
        .unwrap();
    manager.stop().unwrap();
    assert!(!manager.server.is_running());

    // Server handle_connection roundtrip over loopback.
    let listener2 = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let mut server = Server {
        port: 0,
        listener: listener2,
        binary_protocol: BinaryProtocol {},
        handler: Box::new(|m| {
            let mut r = m.clone();
            r.msg_type = ReplicationType::heartbeat;
            r.success = true;
            Ok(r)
        }),
        running_flag: 0,
        read_timeout_ms: 1000,
        mtx: std::sync::Mutex::new(()),
        logger: new_logger(LoggerConfig::default()),
    };
    let client = TcpStream::connect(addr2).unwrap();
    let (server_conn, _) = server.listener.accept().unwrap();
    let bp = BinaryProtocol {};
    let write_conn = client.try_clone().unwrap();
    bp.write_message(write_conn, sample_msg(ReplicationType::replicate))
        .unwrap();
    client.shutdown(std::net::Shutdown::Write).unwrap();
    server.handle_connection(server_conn);
    let resp = bp.read_message(client, 1000).unwrap();
    assert_eq!(resp.msg_type, ReplicationType::heartbeat);
    assert!(server.start().is_ok());
    server.stop().unwrap();
}

#[test]
fn test_performance_core_and_pools() {
    let mut rb = new_ring_buffer(8);
    assert!(rb.is_empty());
    assert_eq!(rb.write(vec![1, 2, 3]), 3);
    assert_eq!(rb.available(), 3);
    assert_eq!(rb.free_space(), 5);
    assert_eq!(rb.read(vec![0; 2]), 2);
    assert_eq!(rb.available(), 1);
    assert_eq!(rb.write(vec![1; 10]), 7);
    assert!(rb.is_full());
    rb.clear();
    assert!(rb.is_empty());
    assert_eq!(generate_uuid().len(), 16);
    assert_eq!(murmur3_32(b"hello".to_vec(), 0), 0x248bfa47);
    assert_eq!(rotl32(1, 1), 2);
    assert_eq!(fmix32(0), 0);
    assert!(kafka_partition(b"key".to_vec(), 4) < 4);
    assert_eq!(kafka_partition(vec![], 4), 0);
    assert_eq!(crc32_ieee(b"123456789".to_vec()), 0xcbf43926);
    assert_eq!(crc32_update(0, b"123456789".to_vec()), 0xcbf43926);
    let enc = encode_varint(-300);
    let (dec, n) = decode_varint(enc.clone());
    assert_eq!(dec, -300);
    assert_eq!(n as usize, enc.len());
    assert_eq!(varint_size(-300), n);
    assert_eq!(uvarint_size(300), encode_uvarint(300).len() as isize);
    assert_eq!(hex_nibble_to_char(10), "a");
    assert_eq!(hex_char_to_nibble(b'f'), 15);
    assert_eq!(escape_json_string("a\"b".to_string()), "a\\\"b");
    assert_eq!(read_u16_be(vec![0, 2]), 2);
    assert_eq!(read_u32_be(vec![0, 0, 0, 3]), 3);
    assert_eq!(read_i16_be(vec![0, 2]), 2);
    assert_eq!(read_i32_be(vec![0, 0, 0, 3]), 3);
    assert_eq!(read_i64_be(vec![0, 0, 0, 0, 0, 0, 0, 3]), 3);
    assert_eq!(count_leading_zeros(1), 63);
    assert_eq!(count_trailing_zeros(8), 3);
    assert_eq!(popcount(7), 3);

    let mut pool = new_buffer_pool(PoolConfig {
        max_tiny: 2,
        max_small: 2,
        max_medium: 1,
        max_large: 1,
        max_huge: 1,
        prewarm_tiny: 1,
        prewarm_small: 0,
        prewarm_medium: 0,
        prewarm_large: 0,
    });
    pool.prewarm();
    assert_eq!(pool.tiny_pool.len(), 1);
    let mut b = pool.get(100);
    assert!(b.write_byte(1));
    assert!(b.write_i32_be(5));
    assert_eq!(b.bytes().len(), 5);
    assert_eq!(b.remaining(), 251);
    pool.put(b);
    let stats = pool.get_stats();
    assert_eq!(stats.hits_tiny, 1);
    assert!(stats.total_hits() >= 1);
    assert!(stats.hit_rate() > 0.0);
    let b = pool.get(100);
    let _ = b;
    let _ = pool.get(100);
    let d = new_default_pool();
    assert_eq!(size_class_bytes(get_size_class(100)), 256);
    assert_eq!(size_class_bytes(get_size_class(2000)), 4096);
    let _ = d;

    let mut wp = new_writer_pool(PoolConfig {
        max_tiny: 2,
        max_small: 2,
        max_medium: 1,
        max_large: 1,
        max_huge: 1,
        prewarm_tiny: 0,
        prewarm_small: 0,
        prewarm_medium: 0,
        prewarm_large: 0,
    });
    let mut w = wp.get(100);
    assert!(w.write_byte(1));
    assert!(w.write_i16_be(2));
    assert!(w.write_i32_be(3));
    assert!(w.write_i64_be(4));
    assert_eq!(w.bytes().len(), 15);
    wp.return_writer(*w);
    assert_eq!(wp.count_by_class(SizeClass::tiny), 1);
    let w2 = wp.get(100);
    assert!(w2.len == 0);
    let mut guard = wp.get_guard(100);
    assert!(guard.active);
    guard.release();
    assert!(!guard.active);
    assert_eq!(guard.get_writer().len, 0);
    assert!(wp.max_for_class(SizeClass::tiny) == 2);
    let _ = wp.get_stats();
    let _ = new_writer_pool(PoolConfig {
        max_tiny: 1,
        max_small: 1,
        max_medium: 1,
        max_large: 1,
        max_huge: 1,
        prewarm_tiny: 0,
        prewarm_small: 0,
        prewarm_medium: 0,
        prewarm_large: 0,
    });
    let _ = pooled_writer(10);
    release_writer(*pooled_writer(10));
    let _ = get_writer_stats();
    reset_writer_pool_stats();
    wp.shutdown();

    let mut rp = new_record_pool(2);
    let mut r = rp.get();
    r.set_key(b"k".to_vec());
    r.set_value(b"v".to_vec());
    r.add_header("h".to_string(), vec![1]);
    assert_eq!(r.headers.len(), 1);
    rp.put(r);
    let r = rp.get();
    assert!(r.key.is_empty());
    rp.put(r);
    let s = rp.get_stats();
    assert_eq!(s.hits, 1);
    assert!(s.hit_rate() > 0.0);
    assert_eq!(s.discard_rate(), 0.0);
    let mut bp = new_record_batch_pool(1);
    let mut batch = bp.get();
    batch.topic = "t".to_string();
    let r = rp.get();
    batch.add_record(r);
    assert_eq!(batch.size(), 1);
    assert!(batch.byte_size() >= 0);
    bp.put(batch);
    let _ = bp.get_stats();
    let mut reqp = new_request_pool(1);
    let mut req = reqp.get();
    req.api_key = 3;
    reqp.put(req);
    let _ = reqp.get_stats();

    let mut manager = new_performance_manager(default_performance_config());
    let mut buf = manager.get_buffer(100);
    assert!(buf.write(vec![1, 2]) == 2);
    manager.put_buffer(buf);
    let r = manager.get_record();
    manager.put_record(r);
    let b = manager.get_batch();
    manager.put_batch(b);
    let q = manager.get_request();
    manager.put_request(q);
    manager.with_buffer(64, Box::new(|_b| {}));
    assert_eq!(
        manager.compute_partition(b"k".to_vec(), 2),
        kafka_partition(b"k".to_vec(), 2)
    );
    assert_eq!(manager.compute_checksum(b"123456789".to_vec()), 0xcbf43926);
    let stats = manager.get_stats();
    assert_eq!(stats.engine_name, "generic");
    assert!(stats.buffer_hits >= 1);
    manager.close();
    let mut suite = new_benchmark_suite(BenchmarkConfig {
        warmup_iterations: 0,
        benchmark_iterations: 1,
        buffer_sizes: vec![64],
        concurrent_workers: 1,
    });
    let results = suite.run_all();
    assert!(results.len() >= 9);
    assert!(results[0].iterations == 1);
    suite.print_results();
    run_quick_benchmark();
}

#[test]
fn test_performance_sysio_engines_and_benchmarks() {
    let bs = ByteSlice {
        data: vec![1, 2, 3, 4],
        offset: 0,
        length: 4,
    };
    assert_eq!(bs.slice(1, 3).unwrap().bytes(), vec![2, 3]);
    assert_eq!(bs.at(0).unwrap(), 1);
    assert_eq!(bs.to_owned(), vec![1, 2, 3, 4]);
    assert_eq!(bs.len(), 4);
    assert!(!bs.is_empty());
    let rv = RecordView {
        raw_data: bs.clone(),
        key_offset: 0,
        key_length: 1,
        value_offset: 2,
        value_length: 2,
        timestamp: 0,
        offset: 0,
    };
    assert_eq!(rv.key_bytes(), vec![1]);
    assert_eq!(rv.value_bytes(), vec![3, 4]);
    let mut reader = SliceReader {
        slice: bs,
        position: 0,
    };
    assert_eq!(reader.remaining(), 4);
    assert!(reader.has_remaining());
    assert_eq!(reader.read_u8().unwrap(), 1);
    assert_eq!(reader.read_i16_be().unwrap(), 0x0203);
    assert!(reader.read_i32_be().is_err());
    reader.reset();
    assert_eq!(reader.read_bytes(2).unwrap(), vec![1, 2]);
    reader.skip(1).unwrap();
    assert!(reader.seek(0).is_ok());
    let mut sp = SlicePool {
        pool: vec![],
        pool_size: 2,
        created: 0,
        reused: 0,
    };
    let s1 = sp.acquire(vec![1]);
    sp.release(s1);
    let _s2 = sp.acquire(vec![2]);
    assert_eq!(sp.stats().0, 1);
    assert_eq!(sp.stats().1, 1);
    let iter = BatchSliceIterator {
        reader: SliceReader {
            slice: ByteSlice {
                data: vec![],
                offset: 0,
                length: 0,
            },
            position: 0,
        },
        record_count: 1,
        current: 0,
    };
    assert_eq!(iter.count(), 1);
    assert!(iter.has_next());
    assert_eq!(parse_i32_be(vec![0, 0, 0, 2], 0), 2);
    assert_eq!(parse_i64_be(vec![0, 0, 0, 0, 0, 0, 0, 2], 0), 2);
    let bench = SliceBenchmark {
        iterations: 1,
        data_size: 4,
    };
    assert!(bench.run_comparison().0 > 0);

    let tmp = std::env::temp_dir().join("datacore_perf_test.bin");
    let path = tmp.to_string_lossy().to_string();
    let mut mf = MmapFile {
        path: path.clone(),
        read_only: false,
        file: None,
        size: 0,
        regions: vec![],
        page_size: 4096,
    };
    let region = mf.map_region(0, 4).unwrap();
    mf.unmap_region(region).unwrap();
    mf.extend(8).unwrap();
    assert_eq!(mf.file_size(), 8);
    mf.sync_all().unwrap();
    let region = mf.map_region(0, 4).unwrap();
    mf.sync_region(region).unwrap();
    mf.close().unwrap();
    let mut seg = LogSegmentMmap {
        base_offset: 0,
        path: path.clone(),
        log_file: None,
        index_file: None,
        position: 0,
        max_size: 16,
    };
    assert_eq!(seg.append(vec![1, 2, 3]).unwrap(), 0);
    assert_eq!(seg.current_position(), 3);
    assert_eq!(seg.remaining_capacity(), 13);
    assert!(!seg.is_full());
    assert_eq!(seg.read(0, 3).unwrap(), vec![1, 2, 3]);
    seg.flush().unwrap();
    seg.close().unwrap();
    let mut mb = MmapBenchmark {
        iterations: 1,
        data_size: 4,
        temp_dir: std::env::temp_dir().to_string_lossy().to_string(),
    };
    let _ = mb.benchmark_write();
    let _ = mb.benchmark_read();
    mb.cleanup();

    let src_path = format!("{}_src", path);
    let dst_path = format!("{}_dst", path);
    std::fs::write(&src_path, b"abcdef").unwrap();
    let r = zero_copy_file_to_file(src_path.clone(), dst_path.clone(), 0, 6);
    assert!(r.success);
    assert_eq!(r.bytes_transferred, 6);
    assert_eq!(std::fs::read(&dst_path).unwrap(), b"abcdef");
    let src = std::fs::File::open(&src_path).unwrap();
    let dst = std::fs::File::create(&dst_path).unwrap();
    assert!(buffered_copy(src, dst, 3).success);
    assert_eq!(fast_copy(vec![0; 4], vec![1, 2, 3, 4]), 4);
    fast_zero(vec![1, 2]);
    assert_eq!(allocate_page_aligned(10).len(), 10);
    let stats = TransferStats {
        total_bytes_transferred: 10,
        total_operations: 2,
        zero_copy_operations: 1,
        buffered_operations: 1,
        failed_operations: 1,
    };
    assert_eq!(stats.average_transfer_size(), 5.0);
    assert_eq!(stats.success_rate(), 0.5);
    let _ = scatter_read(std::fs::File::open(&src_path).unwrap(), vec![]);
    let _ = gather_write(std::fs::File::create(&dst_path).unwrap(), vec![]);

    assert!(!get_platform_capabilities().os_name.is_empty());
    let sg = new_sg_buffer_from(vec![1, 2]);
    assert_eq!(sg.len, 2);
    let _ = new_sg_buffer(4);
    assert!(dma_success(4, true).success);
    assert!(dma_success_with_offset(4, true, 4).new_offset == 4);
    assert!(!dma_error("x".to_string()).success);
    let mut dt = new_dma_transfer();
    let f = std::fs::File::open(&src_path).unwrap();
    let fd = get_fd(f);
    let res = dt.scatter_read(fd, vec![new_sg_buffer(2)]);
    assert!(res.success);
    let f2 = std::fs::File::create(&dst_path).unwrap();
    let fd2 = get_fd(f2);
    let res2 = dt.gather_write(fd2, vec![new_sg_buffer_from(vec![1, 2])]);
    assert!(res2.success);
    assert_eq!(dt.get_stats().total_transfers, 2);
    let _ = dt.zero_copy_ratio();
    let _ = scatter_read_file(std::fs::File::open(&src_path).unwrap(), vec![]);
    let _ = gather_write_file(std::fs::File::create(&dst_path).unwrap(), vec![]);
    let _ = scatter_read_native(-1, vec![]);
    let _ = gather_write_native(-1, vec![]);
    let _ = sendfile_native(-1, -1, 0, 0);
    let _ = splice_native(-1, -1, 0, true);
    let _ = copy_file_range_native(-1, 0, -1, 0, 0);

    assert!(!get_numa_capabilities().has_numa);
    assert_eq!(get_numa_topology().node_count, 1);
    assert_eq!(get_current_node(), 0);
    let _ = get_total_memory();
    let _ = get_free_memory();
    let mem = numa_alloc(10, 0);
    numa_free(mem);
    let _ = numa_alloc_local(10);
    let _ = numa_alloc_interleaved(10);
    let _ = numa_alloc_fallback(10);
    let mut np = new_numa_buffer_pool(NumaBufferConfig {
        buffer_size: 16,
        buffers_per_node: 1,
        prefer_local: true,
    });
    let m = np.get_buffer().unwrap();
    np.put_buffer(m);
    assert!(np.get_from_node(0).is_some());
    assert_eq!(np.get_stats().allocations_total, 1);
    np.close();
    assert!(!bind_to_node(0));
    set_preferred_node(0);
    set_local_alloc();
    let arr = new_numa_array(2, 4);
    assert_eq!(arr.get_node(), 0);
    assert!(!arr.get_ptr().is_null());
    arr.close();
    let _ = new_numa_array_on_node(2, 4, 0);

    let mut ring = new_io_uring(IoUringConfig {
        queue_depth: 16,
        flags: 0,
        sq_thread_cpu: 0,
        sq_thread_idle: 0,
    })
    .unwrap();
    assert!(ring.get_sqe().is_some());
    assert!(ring.prep_nop(1));
    assert!(ring.prep_read(0, vec![], 0, 2));
    assert!(ring.prep_write(0, vec![], 0, 3));
    assert!(ring.prep_fsync(0, 4));
    assert!(ring.prep_accept(0, 5));
    assert!(ring.prep_accept_with_addr(
        0,
        Box::new(SockaddrIn {
            sin_family: 0,
            sin_port: 0,
            sin_addr: 0,
            sin_zero: serde_json::json!({})
        }),
        0,
        6
    ));
    assert!(ring.prep_recv(0, vec![], 0, 7));
    assert!(ring.prep_send(0, vec![], 0, 8));
    assert!(ring.submit(0).unwrap() > 0);
    assert!(ring.peek_cqe().is_some());
    assert!(ring.wait_cqe().is_ok());
    let _ = ring.get_stats();
    assert!(ring
        .submit_batch(vec![BatchOp {
            op_type: BatchOpType::nop,
            fd: 0,
            buf: vec![],
            offset: 0,
            user_data: 9
        }])
        .is_ok());
    let _ = ring.wait_batch(1).unwrap();
    ring.close();
    assert!(new_io_uring(IoUringConfig {
        queue_depth: 0,
        flags: 0,
        sq_thread_cpu: 0,
        sq_thread_idle: 0
    })
    .is_ok());
    let fd = create_listen_socket("127.0.0.1".to_string(), 0, 16).unwrap();
    close_socket(fd);
    let mut fb = new_io_uring_fallback();
    let _ = fb.sync_read(std::fs::File::open(&src_path).unwrap(), vec![0; 2], 0);
    let _ = fb.sync_write(std::fs::File::create(&dst_path).unwrap(), vec![1], 0);
    let _ = get_async_io_capabilities();
    assert!(!is_io_uring_available());

    let server = new_io_uring_server(IoUringServerConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        queue_depth: 4,
        backlog: 16,
        max_connections: 10,
        recv_buffer_size: 1024,
        multi_accept: 1,
        use_sqpoll: false,
    })
    .unwrap();
    let mut server = server;
    assert!(server.start().is_ok());
    assert!(server.is_running());
    assert!(server.prepare_recv(0));
    assert!(server.prepare_send(0, vec![1, 2]));
    let _ = server.handle_accept_completion(-1);
    let _ = server.handle_accept_completion(1);
    let _ = server.handle_recv_completion(1, 4);
    let _ = server.handle_send_completion(1, 2);
    let _ = server.get_stats();
    server.close_connection(1);
    assert!(server.submit().is_ok());
    let _ = server.poll();
    server.stop();
    assert!(!server.is_running());
    let ud = encode_user_data(IoUringEventType::recv, 42);
    let (t, fd) = decode_user_data(ud);
    assert_eq!(t, IoUringEventType::recv);
    assert_eq!(fd, 42);
    assert!(!new_io_uring_server_fallback().available);
    assert!(!is_io_uring_server_available());
    let _ = new_io_uring_server(IoUringServerConfig {
        host: "127.0.0.1".to_string(),
        port: 0,
        queue_depth: 2,
        backlog: 4,
        max_connections: 1,
        recv_buffer_size: 64,
        multi_accept: 1,
        use_sqpoll: false,
    })
    .unwrap()
    .stop();

    let mut fb2 = new_fetch_buffer(64);
    assert!(!fb2.has_zero_copy());
    fb2.set_zero_copy(1, 0, 10);
    assert!(fb2.has_zero_copy());
    fb2.release();
    assert!(!fb2.has_zero_copy());
    let mut reqb = new_request_buffer(32);
    reqb.resize(16);
    assert_eq!(reqb.data().len(), 16);
    reqb.release();
    let mut respb = new_response_buffer(32);
    respb.write(vec![1, 2]);
    respb.write_i16_be(3);
    respb.write_i32_be(4);
    assert_eq!(respb.bytes().len(), 8);
    assert_eq!(respb.len(), 8);
    respb.release();
    let mut cb = new_connection_buffers(8, 8);
    assert_eq!(cb.get_read_slice(4).len(), 4);
    assert_eq!(cb.get_write_slice(4).len(), 4);
    cb.release();
    let mut srp = new_storage_record_pool();
    let r = srp.get_record();
    srp.put_record(r);
    let b = srp.get_batch();
    srp.put_batch(b);
    let _ = get_metrics();
    let _ = get_integration_stats();
    with_request_buffer(16, Box::new(|_| {}));
    with_response_buffer(16, Box::new(|_| {}));
    let _ = allocate_request_buffer(16);
    let _ = allocate_response_buffer(16);
    datacore::infra::performance::manager::init_global_performance(default_performance_config());
    let _ = datacore::infra::performance::manager::get_global_performance();

    let mut io = new_io_benchmark_suite(IoBenchmarkConfig {
        iterations: 1,
        warmup_runs: 0,
        data_size: 64,
        file_size: 128,
        test_regular_io: true,
        test_mmap: true,
        test_dma: true,
        test_io_uring: true,
        test_numa: true,
        test_buffer_pools: true,
        verbose: false,
        output_format: datacore::infra::performance::benchmarks::io_benchmark::OutputFormat::text,
    });
    io.run_all();
    assert!(io.results.len() >= 8);
    assert!(!io.format_results().is_empty());
    assert!(!io.format_markdown().is_empty());
    assert!(!io.format_json().is_empty());
    let _ = detect_system_capabilities();
    assert_eq!(pad_right("ab".to_string(), 4), "ab  ");
    let _ = calculate_io_results("x".to_string(), vec![1, 2], 4);
    let _ = create_test_file(16);
    let _ = compare_io_methods(64, 1);
    let _ = compare_memory_strategies(64, 1);
    let _ = run_quick_io_benchmark();
    let _ = run_comprehensive_io_benchmark();
    let _ = std::fs::remove_file(&src_path);
    let _ = std::fs::remove_file(&dst_path);
    let _ = std::fs::remove_file(&path);
    let _ = (Arc::new(Mutex::new(0)), HashMap::<String, String>::new());
}
