use datacore::domain::*;
use datacore::infra::protocol::kafka;
use datacore::infra::protocol::kafka::codec::*;
use datacore::infra::protocol::kafka::handler_factory::*;
use datacore::infra::protocol::kafka::*;
use datacore::infra::storage::plugins::memory::*;

fn request(api_key: i16, version: i16, corr: i32, body: Vec<u8>) -> Vec<u8> {
    let mut w = new_writer();
    w.write_i16(api_key);
    w.write_i16(version);
    w.write_i32(corr);
    w.write_nullable_string(Some("test".to_string()));
    if let Ok(key) = ApiKey::from_i16(api_key) {
        if is_flexible_version(key, version) {
            w.write_tagged_fields();
        }
    }
    w.write_raw(body);
    w.bytes()
}

#[test]
fn test_kafka_request_response_and_crc() {
    let req_bytes = request(18, 0, 42, vec![]);
    let req = parse_request(req_bytes.clone()).unwrap();
    assert_eq!(req.header.api_key, 18);
    assert_eq!(req.header.api_version, 0);
    assert_eq!(req.header.correlation_id, 42);
    assert_eq!(req.header.client_id, "test");
    assert!(!is_flexible_version(ApiKey::api_versions, 0));
    assert!(is_flexible_version(ApiKey::api_versions, 3));
    assert_eq!(get_request_header_version(ApiKey::api_versions, 0), 1);
    assert_eq!(get_request_header_version(ApiKey::api_versions, 3), 2);
    assert_eq!(get_response_header_version(ApiKey::metadata, 12), 1);
    let resp = build_response(42, vec![1, 2, 3]);
    assert_eq!(resp, vec![0, 0, 0, 42, 1, 2, 3]);
    let fresp = build_flexible_response(42, vec![9]);
    assert_eq!(fresp, vec![0, 0, 0, 42, 0, 9]);
    assert_eq!(api_key_from_i16(18).unwrap(), ApiKey::api_versions);
    assert!(api_key_from_i16(999).is_err());
    assert!(!get_supported_api_versions().is_empty());
    assert_eq!(crc32c::crc32c::crc32c_sw(b"123456789".to_vec()), 0xe3069283);
    assert_eq!(crc32c::crc32c::calculate(b"123456789".to_vec()), 0xe3069283);
    assert_eq!(
        crc32c::crc32c::crc32c_slicing8(b"123456789".to_vec()),
        0xe3069283
    );
    assert!(!crc32c::crc32c::is_hardware_accelerated());
    assert!(!crc32c::crc32c::cpu_supports_sse42());
    let crc = crc32c::crc32c::finalize(crc32c::crc32c::update(
        crc32c::crc32c::init_crc(),
        b"123456789".to_vec(),
    ));
    assert_eq!(crc, 0xe3069283);
}

#[test]
fn test_api_versions_and_metadata_handlers() {
    let resp = new_api_versions_response();
    assert_eq!(resp.error_code, 0);
    assert!(!resp.api_versions.is_empty());
    let encoded = resp.encode(0);
    assert!(encoded.len() > 4);
    let mut r = new_reader(encoded.clone());
    assert_eq!(r.read_i16().unwrap(), 0);
    assert!(r.read_array_len().unwrap() > 0);
    let parsed = parse_api_versions_request(new_reader(vec![]), 0, false).unwrap();
    assert_eq!(parsed.client_software_name, "");
    let mut cw = new_writer();
    cw.write_compact_string("cli".to_string());
    cw.write_compact_string("1.0".to_string());
    cw.write_tagged_fields();
    let parsed = parse_api_versions_request(new_reader(cw.bytes()), 3, true).unwrap();
    assert_eq!(parsed.client_software_name, "cli");

    let mut handler = new_handler(
        1,
        "localhost".to_string(),
        9092,
        "c1".to_string(),
        new_memory_adapter(),
        new_compression_port_adapter(
            datacore::infra::compression::new_compression_service(
                datacore::infra::compression::CompressionConfig::default(),
            )
            .unwrap(),
        ),
    );
    let av_req = request(18, 0, 1, vec![]);
    let av_resp = handler.handle_request(av_req, None).unwrap();
    assert!(av_resp.len() > 4);
    let create_body = {
        let mut w = new_writer();
        w.write_array_len(1);
        w.write_string("t".to_string());
        w.write_i32(1);
        w.write_i16(1);
        w.write_array_len(0);
        w.write_array_len(0);
        w.write_i32(1000);
        w.bytes()
    };
    let create_resp = handler
        .handle_request(request(19, 0, 2, create_body), None)
        .unwrap();
    assert!(create_resp.len() > 4);
    let mut mw = new_writer();
    mw.write_array_len(1);
    mw.write_string("t".to_string());
    let meta_req = request(3, 0, 3, mw.bytes());
    let meta_resp = handler.handle_request(meta_req, None).unwrap();
    assert!(meta_resp.len() > 10);
    let list_resp = handler
        .handle_request(request(16, 0, 4, vec![]), None)
        .unwrap();
    assert!(list_resp.len() >= 6);
    let desc_resp = handler
        .handle_request(request(60, 0, 5, vec![0, 0]), None)
        .unwrap();
    assert!(desc_resp.len() > 4);
    let summary = handler.get_metrics_summary();
    assert!(!summary.is_empty());
    let _ = handler.get_metrics();
    handler.reset_metrics();
    assert_eq!(empty_consumer_assignment().len(), 10);
}

#[test]
fn test_produce_fetch_and_group_handlers() {
    let storage = new_memory_adapter();
    let mut handler = new_handler(
        1,
        "localhost".to_string(),
        9092,
        "c1".to_string(),
        storage,
        new_compression_port_adapter(
            datacore::infra::compression::new_compression_service(
                datacore::infra::compression::CompressionConfig::default(),
            )
            .unwrap(),
        ),
    );
    handler
        .storage
        .create_topic(
            "t".to_string(),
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
    let rec = Record {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        headers: std::collections::HashMap::new(),
        timestamp: 1,
        compression_type: 0,
        is_control_record: false,
        control_type: ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    };
    let batch = encode_record_batch(vec![rec], 0);
    let mut pw = new_writer();
    pw.write_i16(1);
    pw.write_i32(1000);
    pw.write_array_len(1);
    pw.write_string("t".to_string());
    pw.write_array_len(1);
    pw.write_i32(0);
    pw.write_bytes(batch);
    let produce_resp = handler.handle_produce(pw.bytes(), 0).unwrap();
    assert!(!produce_resp.is_empty());
    let mut fw = new_writer();
    fw.write_i32(-1);
    fw.write_i32(100);
    fw.write_i32(1);
    fw.write_array_len(1);
    fw.write_string("t".to_string());
    fw.write_array_len(1);
    fw.write_i32(0);
    fw.write_i64(0);
    fw.write_i32(1024);
    let fetch_resp = handler.handle_fetch(fw.bytes(), 0).unwrap();
    assert!(!fetch_resp.is_empty());
    let mut fr = new_reader(fetch_resp);
    let _tcount = fr.read_array_len().unwrap();
    let _topic = fr.read_string().unwrap();
    let _pcount = fr.read_array_len().unwrap();
    let _part = fr.read_i32().unwrap();
    assert_eq!(fr.read_i16().unwrap(), 0);
    let _hwm = fr.read_i64().unwrap();
    let records_bytes = fr.read_bytes().unwrap();
    let parsed = parse_record_batch(records_bytes).unwrap();
    assert_eq!(parsed.records.len(), 1);
    assert_eq!(parsed.records[0].value, b"v");

    let mut lw = new_writer();
    lw.write_i32(-1);
    lw.write_array_len(1);
    lw.write_string("t".to_string());
    lw.write_array_len(1);
    lw.write_i32(0);
    lw.write_i64(-2);
    let lo_resp = handler.handle_list_offsets(lw.bytes(), 1).unwrap();
    assert!(!lo_resp.is_empty());

    let mut ow = new_writer();
    ow.write_string("g".to_string());
    ow.write_array_len(1);
    ow.write_string("t".to_string());
    ow.write_array_len(1);
    ow.write_i32(0);
    ow.write_i64(5);
    ow.write_nullable_string(Some(String::new()));
    let oc_resp = handler.handle_offset_commit(ow.bytes(), 0).unwrap();
    assert!(!oc_resp.is_empty());
    let mut ofw = new_writer();
    ofw.write_string("g".to_string());
    ofw.write_array_len(1);
    ofw.write_string("t".to_string());
    ofw.write_array_len(1);
    ofw.write_i32(0);
    let of_resp = handler.handle_offset_fetch(ofw.bytes(), 0).unwrap();
    assert!(!of_resp.is_empty());

    let fc_resp = handler
        .handle_find_coordinator(
            {
                let mut w = new_writer();
                w.write_string("g".to_string());
                w.write_i8(0);
                w.bytes()
            },
            1,
        )
        .unwrap();
    assert!(!fc_resp.is_empty());
    assert_eq!(coordinator_key_type_str(0), "group");

    let handshake = handler
        .handle_sasl_handshake(
            {
                let mut w = new_writer();
                w.write_string("PLAIN".to_string());
                w.bytes()
            },
            0,
        )
        .unwrap();
    assert!(!handshake.is_empty());
    let auth = handler
        .handle_sasl_authenticate(
            {
                let mut w = new_writer();
                w.write_bytes(vec![0, 117, 0, 112]);
                w.bytes()
            },
            0,
            "127.0.0.1".to_string(),
        )
        .unwrap();
    assert!(!auth.response_bytes.is_empty());
    assert_eq!(
        detect_sasl_mechanism(vec![0, 1, 0, 2]),
        SaslMechanism::plain
    );
    assert_eq!(
        detect_sasl_mechanism(b"n,,n=u,r=1".to_vec()),
        SaslMechanism::scram_sha_256
    );
    assert_eq!(
        detect_sasl_mechanism(b"n,,\x01auth=Bearer x".to_vec()),
        SaslMechanism::oauthbearer
    );
}

#[test]
fn test_transaction_share_and_config_handlers() {
    let mut handler = new_handler(
        1,
        "localhost".to_string(),
        9092,
        "c1".to_string(),
        new_memory_adapter(),
        new_compression_port_adapter(
            datacore::infra::compression::new_compression_service(
                datacore::infra::compression::CompressionConfig::default(),
            )
            .unwrap(),
        ),
    );
    handler
        .storage
        .create_topic(
            "t".to_string(),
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
    let init_body = {
        let mut w = new_writer();
        w.write_nullable_string(Some("tx".to_string()));
        w.write_i32(60000);
        w.bytes()
    };
    let resp = handler.handle_init_producer_id(init_body, 0).unwrap();
    assert!(!resp.is_empty());
    let mut txw = new_writer();
    txw.write_string("tx".to_string());
    txw.write_i64(1000);
    txw.write_i16(0);
    txw.write_array_len(1);
    txw.write_string("t".to_string());
    txw.write_array_len(1);
    txw.write_i32(0);
    let ap_resp = handler
        .handle_add_partitions_to_txn(txw.bytes(), 0)
        .unwrap();
    assert!(!ap_resp.is_empty());
    let mut ew = new_writer();
    ew.write_string("tx".to_string());
    ew.write_i64(1000);
    ew.write_i16(0);
    ew.write_i8(1);
    let end_resp = handler.handle_end_txn(ew.bytes(), 0).unwrap();
    assert!(!end_resp.is_empty());
    let markers = convert_to_domain_markers(vec![kafka::WriteTxnMarker {
        producer_id: 1,
        producer_epoch: 0,
        transaction_result: true,
        topics: vec![kafka::WriteTxnMarkerTopic {
            name: "t".to_string(),
            partition_indexes: vec![0],
        }],
        coordinator_epoch: 0,
    }]);
    assert_eq!(markers.len(), 1);
    assert_eq!(
        build_txn_control_records(1, 0, true)[0].control_type,
        ControlRecordType::commit
    );

    let config_body = {
        let mut w = new_writer();
        w.write_array_len(1);
        w.write_i8(2);
        w.write_string("t".to_string());
        w.write_i32(-1);
        w.write_i8(0);
        w.bytes()
    };
    let cfg_resp = handler.handle_describe_configs(config_body, 0).unwrap();
    assert!(!cfg_resp.is_empty());
    let entry = build_config_entry("k".to_string(), "v".to_string(), String::new(), 1);
    assert_eq!(entry.name, "k");
    assert!(is_config_requested("k".to_string(), None));
    let log_dirs = handler
        .handle_describe_log_dirs(vec![0, 0, 0, 0], 0)
        .unwrap();
    assert!(!log_dirs.is_empty());
    let acl_body = {
        let mut w = new_writer();
        w.write_array_len(1);
        w.write_i8(2);
        w.write_string("t".to_string());
        w.write_i8(3);
        w.write_string("User:a".to_string());
        w.write_string("*".to_string());
        w.write_i8(3);
        w.write_i8(2);
        w.bytes()
    };
    let acl_resp = handler.handle_create_acls(acl_body, 0).unwrap();
    assert!(!acl_resp.is_empty());
    let share_hb = {
        let mut w = new_writer();
        w.write_compact_string("sg".to_string());
        w.write_compact_string("m".to_string());
        w.write_i32(0);
        w.write_compact_string("r".to_string());
        w.write_compact_array_len(0);
        w.write_tagged_fields();
        w.bytes()
    };
    let sh_resp = handler.handle_share_group_heartbeat(share_hb, 0).unwrap();
    assert!(!sh_resp.is_empty());
    let init_state = {
        let mut w = new_writer();
        w.write_compact_string("sg".to_string());
        w.write_compact_array_len(0);
        w.write_tagged_fields();
        w.bytes()
    };
    let st_resp = handler
        .handle_initialize_share_group_state(init_state, 0)
        .unwrap();
    assert!(!st_resp.is_empty());
    assert!(convert_state_to_batches(SharePartitionState {
        group_id: "g".to_string(),
        topic_name: "t".to_string(),
        partition: 0,
        start_offset: 0,
        end_offset: 0,
        record_states: std::collections::HashMap::new(),
        acquired_records: std::collections::HashMap::new(),
        delivery_counts: std::collections::HashMap::new(),
        total_acquired: 0,
        total_acknowledged: 0,
        total_released: 0,
        total_rejected: 0
    })
    .is_empty());
    assert_eq!(
        compute_end_offset(
            vec![StateBatch {
                first_offset: 0,
                last_offset: 4,
                delivery_state: 1,
                delivery_count: 1
            }],
            0
        ),
        5
    );
}
