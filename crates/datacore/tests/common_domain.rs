use datacore::common;
use datacore::domain;
use std::collections::HashMap;

#[test]
fn test_binary_utils() {
    let mut buf = Vec::new();
    common::binary_utils::write_i16_be(&mut buf, 0x1234);
    common::binary_utils::write_i32_be(&mut buf, 0x12345678);
    common::binary_utils::write_i64_be(&mut buf, 0x0102030405060708);
    assert_eq!(
        common::binary_utils::read_i16_be(buf[0..2].to_vec()).unwrap(),
        0x1234
    );
    assert_eq!(
        common::binary_utils::read_i32_be(buf[2..6].to_vec()).unwrap(),
        0x12345678
    );
    assert_eq!(
        common::binary_utils::read_i64_be(buf[6..14].to_vec()).unwrap(),
        0x0102030405060708
    );
    let mut le = Vec::new();
    common::binary_utils::write_i32_le(&mut le, 0x12345678);
    common::binary_utils::write_i64_le(&mut le, 0x0102030405060708);
    assert_eq!(
        common::binary_utils::read_i32_le(le[0..4].to_vec()),
        0x12345678
    );
    assert_eq!(
        common::binary_utils::read_i64_le(le[4..12].to_vec()),
        0x0102030405060708
    );
    for v in [0i64, 1, -1, 64, 300, -300, i64::MAX, i64::MIN] {
        let enc = common::binary_utils::encode_varint(v);
        let (dec, n) = common::binary_utils::decode_varint(enc.clone());
        assert_eq!(dec, v);
        assert_eq!(n, enc.len() as isize);
        assert_eq!(common::binary_utils::varint_size(v), enc.len() as isize);
    }
    assert_eq!(
        common::binary_utils::escape_json_string("a\"b\\c\nd".to_string()),
        "a\\\"b\\\\c\\nd"
    );
    assert_eq!(common::binary_utils::hex_char_to_nibble(b'f'), 15);
    assert_eq!(common::binary_utils::hex_char_to_nibble(b'G'), -1);
}

#[test]
fn test_crc_and_uuid() {
    let data = b"123456789".to_vec();
    assert_eq!(common::crc32_ieee::crc32_ieee(data.clone()), 0xcbf43926);
    assert_eq!(common::crc32c::crc32c(data), 0xe3069283);
    let uuid = common::uuid::generate_uuid_v4();
    assert_eq!(uuid.len(), 16);
    assert_eq!(uuid[6] & 0xf0, 0x40);
    assert_eq!(uuid[8] & 0xc0, 0x80);
}

#[test]
fn test_config_utils() {
    let mut m = HashMap::new();
    m.insert("retention.ms".to_string(), "12345".to_string());
    assert_eq!(
        common::config_utils::parse_config_i64(m.clone(), "retention.ms".to_string(), 0),
        12345
    );
    assert_eq!(
        common::config_utils::parse_config_int(m, "missing".to_string(), 7),
        7
    );
}

#[test]
fn test_domain_enums_and_auth() {
    assert_eq!(
        domain::ErrorCode::unknown_topic_or_partition.message(),
        "Unknown topic or partition"
    );
    assert_eq!(domain::acl::ResourceType::topic.str(), "Topic");
    assert_eq!(domain::acl::PatternType::prefixed.str(), "Prefixed");
    assert_eq!(domain::acl::AclOperation::write.str(), "Write");
    assert_eq!(domain::acl::PermissionType::deny.str(), "Deny");
    assert!(matches!(
        domain::acl::resource_type_from_i8(2),
        domain::acl::ResourceType::topic
    ));
    assert!(matches!(
        domain::acl::acl_operation_from_i8(4),
        domain::acl::AclOperation::write
    ));
    assert_eq!(
        domain::auth::SaslMechanism::scram_sha_256.str(),
        "SCRAM-SHA-256"
    );
    assert!(domain::auth::sasl_mechanism_from_str("plain".to_string()).is_some());
    let p = domain::auth::new_user_principal("alice".to_string());
    assert_eq!(p.name, "alice");
    let ok = domain::auth::auth_success(p);
    assert!(ok.complete);
    assert!(ok.principal.is_some());
    assert_eq!(domain::schema::SchemaType::avro.str(), "AVRO");
    assert_eq!(
        domain::schema::compatibility_from_str("full".to_string())
            .unwrap()
            .str(),
        "FULL"
    );
    assert_eq!(
        domain::transaction::transaction_state_from_string("Ongoing".to_string()).str(),
        "Ongoing"
    );
    assert!(domain::transaction::TransactionResult::commit.boolean());
    let meta = domain::new_cluster_metadata("c1".to_string());
    assert_eq!(meta.cluster_id, "c1");
    assert_eq!(meta.controller_id, -1);
}

#[test]
fn test_domain_share_group_and_streaming() {
    let cfg = domain::share_group::ShareGroupConfig {
        record_lock_duration_ms: 30000,
        delivery_attempt_limit: 5,
        max_partition_locks: 200,
        heartbeat_interval_ms: 5000,
        session_timeout_ms: 45000,
        max_share_sessions: 1000,
    };
    let group = domain::share_group::new_share_group("g1".to_string(), cfg);
    assert_eq!(group.group_id, "g1");
    assert_eq!(group.state.str(), "EMPTY");
    let mut part =
        domain::share_group::new_share_partition("t".to_string(), 0, "g1".to_string(), 10);
    part.record_states
        .insert(10, domain::share_group::RecordState::acquired);
    let state = part.to_state();
    assert_eq!(state.record_states.get(&10), Some(&1));
    let back = state.to_partition();
    assert_eq!(back.end_offset, 10);
    assert_eq!(back.start_offset, 10);
    assert_eq!(
        domain::share_group::record_state_to_u8(domain::share_group::RecordState::archived),
        3
    );
    assert_eq!(
        domain::share_group::acknowledge_type_from_value(2)
            .unwrap()
            .str(),
        "RELEASE"
    );
    assert!(domain::share_group::is_share_group_type(
        "share".to_string()
    ));

    let ev = domain::streaming::new_sse_message_event("t".to_string(), 1, 5, "hello".to_string());
    let enc = ev.encode();
    assert!(enc.contains("event: message"));
    assert!(enc.contains("data: hello"));
    assert!(enc.contains("id: t:1:5"));
    let hb = domain::streaming::new_sse_heartbeat_event().encode();
    assert!(hb.contains("event: heartbeat"));
    let ws = domain::streaming::new_ws_error_response("E1".to_string(), "bad \"msg\"".to_string());
    let json = ws.to_json();
    assert!(json.contains("\"type\":\"error\""));
    assert!(json.contains("\"code\":\"E1\""));
    assert!(json.contains("bad \\\"msg\\\""));
    assert_eq!(
        domain::streaming::subscription_offset_from_str("beginning".to_string()) as u8,
        domain::streaming::SubscriptionOffset::earliest as u8
    );
    let cfg = domain::streaming::default_ws_config();
    assert_eq!(cfg.max_message_size, 1048576);
    let sse = domain::streaming::default_sse_config();
    assert_eq!(sse.max_connections, 10000);
}

#[test]
fn test_domain_grpc_roundtrip() {
    let mut headers = HashMap::new();
    headers.insert("h".to_string(), vec![1u8, 2]);
    let rec = domain::grpc::GrpcRecord {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        headers,
        timestamp: 1234,
    };
    let encoded = rec.encode();
    let decoded = domain::grpc::decode_grpc_record(encoded).unwrap();
    assert_eq!(decoded.key, b"k");
    assert_eq!(decoded.value, b"v");
    assert_eq!(decoded.timestamp, 1234);
    assert_eq!(decoded.headers.get("h"), Some(&vec![1u8, 2]));
    let dom = decoded.to_domain_record();
    assert_eq!(dom.value, b"v");
    let back = domain::grpc::grpc_record_from_domain(Box::new(dom));
    assert_eq!(back.timestamp, 1234);
    let cfg = domain::grpc::default_grpc_config();
    assert_eq!(cfg.port, 9093);
    assert_eq!(domain::grpc::grpc_error_message(3), "Unknown topic");
    assert_eq!(
        domain::grpc::grpc_stream_request_type_from_int(0) as u8,
        domain::grpc::GrpcStreamRequestType::produce as u8
    );
    let mut b = Vec::new();
    domain::grpc::grpc_write_i16_be(&mut b, 0x1234);
    assert_eq!(domain::grpc::grpc_read_i16_be(b).unwrap(), 0x1234);
}

#[test]
fn test_domain_replication_metrics() {
    let mut m = domain::replication::new_replication_metrics();
    m.record_bytes_in(100);
    m.record_bytes_out(50);
    m.record_lag_sample(10.0);
    m.record_lag_sample(20.0);
    let snap = m.snapshot();
    assert_eq!(snap.avg_replication_lag_ms, 15.0);
    assert_eq!(snap.max_replication_lag_ms, 20.0);
    assert_eq!(snap.p95_replication_lag_ms, 10.0);
    m.increment_pending();
    m.record_failed_request();
    m.record_retried_request();
    let snap = m.snapshot();
    assert_eq!(snap.pending_requests, 1);
    assert_eq!(snap.failed_requests, 1);
    assert_eq!(snap.retried_requests, 1);
    let mut pm = domain::replication::new_partition_metrics("t".to_string(), 0);
    pm.record_sent(10);
    pm.record_acked();
    pm.record_lag(4.0);
    assert_eq!(pm.avg_lag_ms(), 4.0);
    let cfg = domain::replication::ReplicationConfig {
        enabled: false,
        replication_port: 0,
        replica_count: 0,
        replica_timeout_ms: 0,
        heartbeat_interval_ms: 0,
        reassignment_interval_ms: 0,
        orphan_cleanup_interval_ms: 0,
        retry_count: 0,
        replica_buffer_ttl_ms: 0,
        max_replica_buffer_size_bytes: 0,
    };
    let def = cfg.default();
    assert_eq!(def.replication_port, 9094);
    let mut stats = domain::replication::ReplicationStats {
        total_replicated: 0,
        total_ack_received: 0,
        total_flush_ack_sent: 0,
        total_orphans_cleaned: 0,
        last_heartbeat_time: 0,
        replica_lag_ms: 0,
        total_retry_exhausted: 0,
        total_ttl_dropped: 0,
        total_buffer_overflow: 0,
    };
    stats.record_replicate();
    stats.record_ack();
    stats.record_flush_ack();
    stats.record_orphan_cleanup();
    stats.record_retry_exhausted();
    stats.record_ttl_dropped(3);
    stats.record_buffer_overflow();
    stats.update_heartbeat();
    assert_eq!(stats.total_replicated, 1);
    assert_eq!(stats.total_ttl_dropped, 3);
    assert!(stats.last_heartbeat_time > 0);
    assert_eq!(
        domain::replication::percentile_from_sorted(vec![1.0, 2.0, 3.0], 0.5),
        2.0
    );
}
