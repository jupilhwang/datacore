use datacore::domain::*;
use datacore::infra::storage::plugins::s3::*;
use datacore::service::port::*;
use std::collections::HashMap;

fn s3_config() -> datacore::config::S3StorageConfig {
    datacore::config::S3StorageConfig {
        endpoint: "http://localhost:9000".to_string(),
        bucket: "test-bucket".to_string(),
        access_key: "AKIA".to_string(),
        secret_key: "SECRET".to_string(),
        region: "us-east-1".to_string(),
        prefix: "data".to_string(),
        timezone: "UTC".to_string(),
        batch_timeout_ms: 1000,
        batch_max_bytes: 1024 * 1024,
        min_flush_bytes: 1,
        max_flush_skip_count: 3,
        compaction_interval_ms: 60000,
        target_segment_bytes: 1024,
        index_cache_ttl_ms: 60000,
        offset_batch_enabled: false,
        offset_flush_interval_ms: 1000,
        offset_flush_threshold_count: 2,
        index_batch_size: 2,
        index_flush_interval_ms: 1000,
        sync_linger_ms: 0,
        use_server_side_copy: true,
        iceberg_enabled: false,
        iceberg_format: "parquet".to_string(),
        iceberg_compression: "snappy".to_string(),
        iceberg_write_mode: "append".to_string(),
        iceberg_partition_by: vec!["key".to_string()],
        iceberg_max_rows_per_file: 2,
        iceberg_max_file_size_mb: 128,
        iceberg_schema_evolution: true,
        iceberg_format_version: 2,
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

#[test]
fn test_s3_adapter_topics_and_records() {
    let mut adapter =
        new_s3_adapter_from_storage_config(s3_config(), 1, "cluster".to_string()).unwrap();
    let meta = adapter
        .create_topic("t".to_string(), 2, topic_config())
        .unwrap();
    assert_eq!(meta.name, "t");
    assert_eq!(meta.partition_count, 2);
    assert!(adapter
        .create_topic("t".to_string(), 1, topic_config())
        .is_err());
    assert_eq!(adapter.list_topics().unwrap().len(), 1);
    assert_eq!(
        adapter.get_topic("t".to_string()).unwrap().partition_count,
        2
    );
    assert_eq!(
        adapter.get_topic_by_id(meta.topic_id.clone()).unwrap().name,
        "t"
    );
    adapter.add_partitions("t".to_string(), 3).unwrap();
    assert_eq!(
        adapter
            .get_partition_info("t".to_string(), 2)
            .unwrap()
            .high_watermark,
        0
    );
    let res = adapter
        .append("t".to_string(), 0, vec![rec("a", 1), rec("b", 2)], 1)
        .unwrap();
    assert_eq!(res.base_offset, 0);
    assert_eq!(res.record_count, 2);
    let fetch = adapter.fetch("t".to_string(), 0, 0, 1024 * 1024).unwrap();
    assert_eq!(fetch.records.len(), 2);
    assert_eq!(fetch.records[1].value, b"b");
    assert_eq!(fetch.records[0].headers.get("h").unwrap(), b"v");
    assert_eq!(fetch.high_watermark, 2);
    let fetch2 = adapter.fetch("t".to_string(), 0, 1, 1024 * 1024).unwrap();
    assert_eq!(fetch2.records.len(), 1);
    assert_eq!(fetch2.records[0].value, b"b");
    adapter.delete_records("t".to_string(), 0, 2).unwrap();
    assert_eq!(
        adapter
            .fetch("t".to_string(), 0, 0, 1024 * 1024)
            .unwrap()
            .records
            .len(),
        0
    );
    // async append + flush
    let res2 = adapter
        .append("t".to_string(), 1, vec![rec("c", 3)], 0)
        .unwrap();
    assert_eq!(res2.base_offset, 0);
    adapter.flush_pending_messages();
    assert_eq!(
        adapter
            .fetch("t".to_string(), 1, 0, 1024 * 1024)
            .unwrap()
            .records
            .len(),
        1
    );
    // group + offsets
    let group = ConsumerGroup {
        group_id: "g".to_string(),
        generation_id: 1,
        protocol_type: "consumer".to_string(),
        protocol: "range".to_string(),
        leader: "m".to_string(),
        state: GroupState::stable,
        members: vec![GroupMember {
            member_id: "m".to_string(),
            group_instance_id: String::new(),
            client_id: "c".to_string(),
            client_host: "h".to_string(),
            metadata: vec![1],
            assignment: vec![2],
        }],
        members_map: HashMap::new(),
    };
    adapter.save_group(group.clone()).unwrap();
    assert_eq!(adapter.load_group("g".to_string()).unwrap().group_id, "g");
    assert_eq!(adapter.list_groups().unwrap().len(), 1);
    adapter
        .commit_offsets(
            "g".to_string(),
            vec![PartitionOffset {
                topic: "t".to_string(),
                partition: 0,
                offset: 5,
                leader_epoch: 1,
                metadata: "m".to_string(),
            }],
        )
        .unwrap();
    let offs = adapter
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
    assert_eq!(offs[0].offset, 5);
    assert_eq!(offs[1].offset, -1);
    adapter.delete_group("g".to_string()).unwrap();
    assert!(adapter.load_group("g".to_string()).is_err());
    // share state
    let state = SharePartitionState {
        group_id: "sg".to_string(),
        topic_name: "t".to_string(),
        partition: 0,
        start_offset: 1,
        end_offset: 5,
        record_states: HashMap::from([(1, 2u8)]),
        acquired_records: HashMap::from([(
            2,
            AcquiredRecordState {
                offset: 2,
                member_id: "m".to_string(),
                delivery_count: 1,
                acquired_at: 10,
                lock_expires_at: 20,
            },
        )]),
        delivery_counts: HashMap::from([(2, 1)]),
        total_acquired: 1,
        total_acknowledged: 1,
        total_released: 0,
        total_rejected: 0,
    };
    adapter.save_share_partition_state(state.clone()).unwrap();
    let loaded = adapter
        .load_share_partition_state("sg".to_string(), "t".to_string(), 0)
        .unwrap();
    assert_eq!(loaded.end_offset, 5);
    assert_eq!(loaded.record_states.get(&1), Some(&2));
    assert_eq!(
        adapter
            .load_all_share_partition_states("sg".to_string())
            .len(),
        1
    );
    adapter
        .delete_share_partition_state("sg".to_string(), "t".to_string(), 0)
        .unwrap();
    assert!(adapter
        .load_share_partition_state("sg".to_string(), "t".to_string(), 0)
        .is_none());
    // delete topic
    adapter.delete_topic("t".to_string()).unwrap();
    assert!(adapter.list_topics().unwrap().is_empty());
    let metrics = adapter.get_metrics();
    assert!(metrics.s3_put_count > 0);
    assert!(adapter.get_metrics_summary().contains("S3 Metrics"));
    adapter.reset_metrics();
    assert_eq!(adapter.get_metrics().s3_put_count, 0);
    assert_eq!(adapter.get_storage_capability().name, "s3");
    assert!(adapter.get_cluster_metadata_port().is_some());
}

#[test]
fn test_s3_client_signing_and_helpers() {
    let mut adapter = new_s3_adapter_from_storage_config(s3_config(), 1, "c".to_string()).unwrap();
    adapter
        .put_object("a/b".to_string(), b"hello".to_vec())
        .unwrap();
    let (data, etag) = adapter.get_object("a/b".to_string(), 1, 4).unwrap();
    assert_eq!(data, b"ell");
    assert!(!etag.is_empty());
    assert!(adapter
        .put_object_if_not_exists("a/b".to_string(), vec![1])
        .is_err());
    adapter
        .put_object_if_match("a/b".to_string(), b"world".to_vec(), etag.clone())
        .unwrap();
    assert!(adapter
        .put_object_if_match("a/b".to_string(), vec![1], "bad".to_string())
        .is_err());
    adapter.put_object("a/c".to_string(), vec![2]).unwrap();
    let list = adapter.list_objects("a/".to_string()).unwrap();
    assert_eq!(list.len(), 2);
    let (url, query) = adapter.build_list_objects_url("a/".to_string(), "tok".to_string());
    assert!(url.contains("test-bucket"));
    assert!(query.contains("prefix=a%2F"));
    adapter
        .delete_objects_with_prefix("a/".to_string())
        .unwrap();
    assert!(adapter.list_objects("a/".to_string()).unwrap().is_empty());
    let headers = adapter.sign_request(
        "PUT".to_string(),
        "a/b".to_string(),
        "x=1&a=2".to_string(),
        b"data".to_vec(),
    );
    assert!(headers
        .get("Authorization")
        .unwrap()
        .contains("AWS4-HMAC-SHA256"));
    assert!(headers.contains_key("x-amz-date"));
    assert_eq!(url_encode_for_sigv4("a b/c".to_string()), "a%20b%2Fc");
    assert_eq!(url_decode("a%20b".to_string()), "a b");
    assert_eq!(u8_to_hex(255), "ff");
    assert_eq!(hex_to_u8("ff".to_string()), 255);
    assert!(is_hex_char(b'a'));
    assert_eq!(xml_escape("<a&b>".to_string()), "&lt;a&amp;b&gt;");
    assert!(parse_partition_key("t:1".to_string()).is_ok());
    assert!(parse_partition_key("bad".to_string()).is_err());
    assert!(validate_identifier("t".to_string(), "topic".to_string()).is_ok());
    // batch delete
    adapter.put_object("d1".to_string(), vec![1]).unwrap();
    adapter.put_object("d2".to_string(), vec![2]).unwrap();
    let xml = build_delete_objects_xml(vec!["d1".to_string(), "d2".to_string()]);
    assert!(xml.contains("<Key>d1</Key>"));
    assert_eq!(
        chunk_keys(vec!["a".to_string(), "b".to_string(), "c".to_string()], 2).len(),
        2
    );
    assert_eq!(
        extract_xml_tag_value("<Key>x</Key>".to_string(), "Key".to_string()),
        "x"
    );
    assert!(parse_delete_objects_errors(
        "<Error><Key>k</Key><Message>m</Message></Error>".to_string()
    )[0]
    .contains("k"));
    adapter
        .delete_objects_batch(vec!["d1".to_string(), "d2".to_string()])
        .unwrap();
    // multipart
    adapter
        .put_object("src".to_string(), b"world".to_vec())
        .unwrap();
    let upload_id = adapter
        .create_multipart_upload("multi".to_string())
        .unwrap();
    let p1 = adapter
        .upload_part_copy(
            "multi".to_string(),
            upload_id.clone(),
            1,
            "src".to_string(),
            "bytes=0-2".to_string(),
        )
        .unwrap();
    let p2 = adapter
        .upload_part_copy(
            "multi".to_string(),
            upload_id.clone(),
            2,
            "src".to_string(),
            "bytes=3-4".to_string(),
        )
        .unwrap();
    adapter
        .complete_multipart_upload(
            "multi".to_string(),
            upload_id,
            vec![
                MultipartPart {
                    part_number: 2,
                    etag: p2,
                },
                MultipartPart {
                    part_number: 1,
                    etag: p1,
                },
            ],
        )
        .unwrap();
    let (multi, _) = adapter.get_object("multi".to_string(), 0, -1).unwrap();
    assert_eq!(multi, b"world");
    assert!(build_complete_multipart_xml(vec![MultipartPart {
        part_number: 1,
        etag: "e".to_string()
    }])
    .contains("<PartNumber>1</PartNumber>"));
    assert_eq!(
        parse_upload_id_from_xml("<UploadId>u1</UploadId>".to_string()).unwrap(),
        "u1"
    );
    assert_eq!(
        parse_copy_part_etag_from_xml("<ETag>\"e1\"</ETag>".to_string()).unwrap(),
        "e1"
    );
    assert!(segments_support_server_side_copy());
    assert_eq!(adapter.build_copy_source("k".to_string()), "/test-bucket/k");
    // offset snapshot
    let mut snap = new_offset_snapshot(1);
    snap.offsets.insert(
        "t:0".to_string(),
        OffsetEntry {
            offset: 10,
            leader_epoch: 1,
            metadata: "m".to_string(),
            committed_at: 100,
        },
    );
    let encoded = encode_offset_snapshot(snap);
    let decoded = decode_offset_snapshot(encoded.clone()).unwrap();
    assert_eq!(decoded.offsets.get("t:0").unwrap().offset, 10);
    assert_eq!(
        parse_snapshot_composite_key("t:3".to_string()),
        ("t".to_string(), 3)
    );
    assert!(verify_snapshot_crc(encoded).is_ok());
    let mut bad = decoded;
    bad.offsets.clear();
    let mut buf = encode_offset_snapshot(bad);
    let len = buf.len();
    buf[len - 1] ^= 1;
    assert!(verify_snapshot_crc(buf).is_err());
    assert_eq!(cas_backoff_ms(0), 50);
    assert_eq!(cas_backoff_ms(5), 200);
    assert!(is_etag_mismatch_error(Box::new(std::io::Error::new(
        std::io::ErrorKind::Other,
        "etag mismatch"
    ))));
    // offset buffer
    let should = adapter.buffer_offset(
        "g".to_string(),
        PartitionOffset {
            topic: "t".to_string(),
            partition: 0,
            offset: 3,
            leader_epoch: 0,
            metadata: String::new(),
        },
    );
    assert!(!should);
    assert_eq!(
        adapter.get_buffered_offset("g".to_string(), "t".to_string(), 0),
        Some(3)
    );
    adapter.flush_pending_offsets();
    assert!(adapter
        .get_buffered_offset("g".to_string(), "t".to_string(), 0)
        .is_none());
}

#[test]
fn test_s3_compaction_and_iceberg() {
    let mut adapter = new_s3_adapter_from_storage_config(s3_config(), 1, "c".to_string()).unwrap();
    adapter
        .create_topic("t".to_string(), 1, topic_config())
        .unwrap();
    for i in 0..4 {
        adapter
            .append(
                "t".to_string(),
                0,
                vec![rec(&format!("v{}", i), i as i64)],
                1,
            )
            .unwrap();
    }
    let index = adapter.get_partition_index("t".to_string(), 0).unwrap();
    assert_eq!(index.log_segments.len(), 4);
    adapter.compact_partition("t".to_string(), 0).unwrap();
    let after = adapter.get_partition_index("t".to_string(), 0).unwrap();
    assert_eq!(after.log_segments.len(), 1);
    let fetch = adapter.fetch("t".to_string(), 0, 0, 1024 * 1024).unwrap();
    assert_eq!(fetch.records.len(), 4);
    assert!(adapter.get_metrics().compaction_success_count >= 1);

    // Iceberg writer
    let mut cfg = s3_config();
    cfg.iceberg_enabled = true;
    let mut adapter2 = new_s3_adapter_from_storage_config(cfg, 1, "c".to_string()).unwrap();
    let mut writer = new_iceberg_writer(
        new_s3_adapter_from_storage_config(s3_config(), 1, "c".to_string()).unwrap(),
        IcebergConfig {
            enabled: true,
            format: "parquet".to_string(),
            compression: "snappy".to_string(),
            write_mode: "append".to_string(),
            partition_by: vec!["key".to_string()],
            max_rows_per_file: 2,
            max_file_size_mb: 128,
            schema_evolution: true,
            format_version: 2,
        },
        "s3://bucket/warehouse/table".to_string(),
    )
    .unwrap();
    writer
        .append_records("t".to_string(), 0, vec![rec("a", 1), rec("b", 2)], 0)
        .unwrap();
    assert!(writer.should_flush());
    let files = writer.flush_all_partitions("t".to_string(), 0).unwrap();
    assert_eq!(files.len(), 1);
    let snaps = writer.list_snapshots();
    assert_eq!(snaps.len(), 1);
    let sid = snaps[0].snapshot_id;
    assert!(writer.time_travel(sid));
    assert!(!writer.time_travel(12345));
    assert!(writer.encode_metadata_json().contains("table_uuid"));
    assert!(!writer.encode_manifest(files.clone()).unwrap().is_empty());
    assert!(!writer
        .encode_manifest_list(IcebergManifest {
            manifest_path: "m".to_string(),
            manifest_length: 1,
            snapshot_id: 1,
            added_files: 1,
            deleted_files: 0,
            added_rows: 1,
            deleted_rows: 0
        })
        .unwrap()
        .is_empty());
    let _ = adapter2.append_to_iceberg("t".to_string(), 0, vec![rec("x", 1)], 0);
    // Hadoop catalog
    let store_adapter =
        new_s3_adapter_from_storage_config(s3_config(), 1, "c".to_string()).unwrap();
    let mut catalog = new_hadoop_catalog(store_adapter, "s3://warehouse".to_string());
    catalog.create_namespace(vec!["db".to_string()]).unwrap();
    assert!(catalog.namespace_exists(vec!["db".to_string()]));
    let schema = create_default_schema();
    let spec = create_partition_spec_from_config(vec!["key".to_string()]);
    let id = IcebergTableIdentifier {
        namespace: vec!["db".to_string()],
        name: "events".to_string(),
    };
    let meta = catalog
        .create_table(
            id.clone(),
            schema.clone(),
            spec.clone(),
            "s3://warehouse/db/events".to_string(),
        )
        .unwrap();
    assert_eq!(meta.location, "s3://warehouse/db/events");
    assert!(catalog.table_exists(id.clone()));
    assert_eq!(
        catalog.load_table(id.clone()).unwrap().table_uuid,
        meta.table_uuid
    );
    assert_eq!(
        catalog.list_tables(vec!["db".to_string()]).unwrap().len(),
        1
    );
    let mut meta2 = meta.clone();
    meta2.current_snapshot_id = 5;
    catalog.update_table(id.clone(), meta2).unwrap();
    assert_eq!(
        catalog.load_table(id.clone()).unwrap().current_snapshot_id,
        5
    );
    catalog.drop_table(id.clone()).unwrap();
    assert!(!catalog.table_exists(id.clone()));
    // Glue catalog
    let glue = new_glue_catalog(
        new_s3_adapter_from_storage_config(s3_config(), 1, "c".to_string()).unwrap(),
        "us-east-1".to_string(),
        "s3://warehouse".to_string(),
    );
    glue.create_namespace(vec!["gdb".to_string()]).unwrap();
    assert!(glue.namespace_exists(vec!["gdb".to_string()]));
    let gid = IcebergTableIdentifier {
        namespace: vec!["gdb".to_string()],
        name: "gt".to_string(),
    };
    glue.create_table(
        gid.clone(),
        schema.clone(),
        spec.clone(),
        "s3://warehouse/gdb/gt".to_string(),
    )
    .unwrap();
    assert_eq!(
        glue.load_table(gid.clone()).unwrap().location,
        "s3://warehouse/gdb/gt"
    );
    assert_eq!(glue.list_tables(vec!["gdb".to_string()]).unwrap().len(), 1);
    let req = glue.build_create_table_request(
        "gdb".to_string(),
        "gt".to_string(),
        "loc".to_string(),
        "{}".to_string(),
        schema,
        spec,
    );
    assert!(req.contains("gdb"));
    assert!(glue
        .sigv4_authorization(
            "POST".to_string(),
            "/".to_string(),
            String::new(),
            HashMap::new(),
            "{}".to_string(),
            "20240101".to_string(),
            "20240101T000000Z".to_string()
        )
        .contains("AWS4-HMAC-SHA256"));
    assert_eq!(
        sha256_hex(b"abc".to_vec()),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    assert_eq!(iceberg_type_to_glue("long".to_string()), "bigint");
    assert!(glue
        .call_glue_api("GetTable".to_string(), "{}".to_string())
        .is_ok());
    glue.drop_table(gid.clone()).unwrap();
    assert!(glue.load_table(gid).is_err());
    assert!(generate_snapshot_id() > 0);
    assert!(is_iceberg_enabled_with_config(IcebergConfig {
        enabled: true,
        format: "parquet".to_string(),
        compression: "snappy".to_string(),
        write_mode: "append".to_string(),
        partition_by: vec![],
        max_rows_per_file: 1,
        max_file_size_mb: 1,
        schema_evolution: true,
        format_version: 2
    }));
    assert!(normalize_s3_location("".to_string()).starts_with("s3://"));
    assert_eq!(
        json_extract_string(r#"{"a":"b"}"#.to_string(), "a".to_string()).unwrap(),
        "b"
    );
    assert_eq!(json_split_array_items("[1,2]".to_string()).len(), 2);
    assert!(json_find_matching_brace("{\"a\":{\"b\":1}}".to_string(), b'{', b'}').is_some());
    assert_eq!(
        json_find_value_start("{\"a\": 1}".to_string(), "a".to_string()),
        6
    );
    assert!(normalize_metadata_json_keys("{\"a\":1}".to_string()).contains("a"));
}
