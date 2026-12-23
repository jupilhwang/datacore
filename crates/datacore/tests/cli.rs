use datacore::infra::protocol::kafka::codec::new_writer;
use datacore::interface::cli::acl::*;
use datacore::interface::cli::cluster::*;
use datacore::interface::cli::cmd::*;
use datacore::interface::cli::consume::*;
use datacore::interface::cli::group::*;
use datacore::interface::cli::health::*;
use datacore::interface::cli::offset::*;
use datacore::interface::cli::produce::*;
use datacore::interface::cli::share_group::*;
use datacore::interface::cli::topic::*;

#[test]
fn test_cli_options_and_builders() {
    let app = new_app();
    assert_eq!(app.name, "datacore");
    assert_eq!(format_duration(90061), "1d 1h 1m 1s");
    assert_eq!(format_duration(61), "1m 1s");
    assert_eq!(format_duration(5), "5s");
    let opts = parse_options(vec![
        "--config=/tmp/a.toml".to_string(),
        "--verbose".to_string(),
        "--daemon".to_string(),
        "--pid".to_string(),
        "/tmp/x.pid".to_string(),
    ]);
    assert_eq!(opts.config_path, "/tmp/a.toml");
    assert_eq!(opts.pid_path, "/tmp/x.pid");
    assert!(opts.verbose && opts.daemon && !opts.force);
    let pid_path = std::env::temp_dir().join(format!("datacore-test-{}.pid", std::process::id()));
    write_pid(pid_path.to_string_lossy().to_string()).unwrap();
    let pid = read_pid(pid_path.to_string_lossy().to_string()).unwrap();
    assert_eq!(pid, std::process::id() as isize);
    assert!(check_pid_running(pid));
    assert!(!check_pid_running(0));
    remove_pid(pid_path.to_string_lossy().to_string());
    assert!(read_pid("/nonexistent/pid".to_string()).is_err());

    let topts = parse_topic_options(vec![
        "--bootstrap-server=host:1234".to_string(),
        "--partitions".to_string(),
        "3".to_string(),
        "mytopic".to_string(),
    ]);
    assert_eq!(topts.bootstrap_server, "host:1234");
    assert_eq!(topts.partitions, 3);
    assert_eq!(topts.topic, "mytopic");
    assert!(!build_create_topic_request("t".to_string(), 2, 1, 1000).is_empty());
    assert!(!build_metadata_request(vec!["t".to_string()]).is_empty());
    assert_eq!(build_metadata_request(vec![]), vec![255, 255, 255, 255]);
    assert!(!build_delete_topic_request("t".to_string(), 1000).is_empty());
    assert!(!build_create_partitions_request("t".to_string(), 2, 1000).is_empty());

    let popts = parse_produce_options(vec![
        "--bootstrap-server".to_string(),
        "b:1".to_string(),
        "--key=k".to_string(),
        "t".to_string(),
        "hello".to_string(),
    ]);
    assert_eq!(popts.topic, "t");
    assert_eq!(popts.value, "hello");
    assert_eq!(popts.key, "k");
    assert_eq!(popts.bootstrap_server, "b:1");
    assert_eq!(encode_varint(300), vec![0xac, 0x02]);
    assert_eq!(encode_signed_varint(-1), vec![1]);
    let msg = ProduceMessage {
        key: b"k".to_vec(),
        value: b"v".to_vec(),
    };
    let rec = encode_record(msg.clone(), 0, 0);
    assert!(rec.len() > 4);
    let batch = build_record_batch(vec![msg.clone()]);
    let parsed =
        datacore::infra::protocol::kafka::codec::parse_record_batch(batch.clone()).unwrap();
    assert_eq!(parsed.records.len(), 1);
    assert_eq!(parsed.records[0].value, b"v");
    assert!(!build_produce_request("t".to_string(), 0, vec![msg], 1, 1000).is_empty());

    let copts = parse_consume_options(vec![
        "--from-beginning".to_string(),
        "--max-messages".to_string(),
        "5".to_string(),
        "--group=g".to_string(),
        "t".to_string(),
    ]);
    assert_eq!(copts.topic, "t");
    assert!(copts.from_beginning);
    assert_eq!(copts.offset, "earliest");
    assert_eq!(copts.max_messages, 5);
    assert_eq!(copts.group, "g");
    assert!(should_stop_consuming(5, 5));
    assert!(!should_stop_consuming(4, 5));
    assert!(!build_list_offsets_request("t".to_string(), 0, -2).is_empty());
    assert!(!build_fetch_request("t".to_string(), 0, 0, 1024, 1000).is_empty());

    let gopts = parse_group_options(vec![
        "--group".to_string(),
        "g".to_string(),
        "--topic=t".to_string(),
        "--to-earliest".to_string(),
    ]);
    assert_eq!(gopts.group_id, "g");
    assert_eq!(gopts.topic, "t");
    assert!(gopts.to_earliest);
    assert!(!build_group_offset_commit_request("g".to_string(), "t".to_string(), 0, 5).is_empty());
    assert!(build_list_groups_request().is_empty());
    assert!(!build_delete_groups_request_v2("g".to_string()).is_empty());
    assert!(!build_describe_groups_request("g".to_string()).is_empty());

    let oopts = parse_offset_options(vec![
        "--group".to_string(),
        "g".to_string(),
        "--topic".to_string(),
        "t".to_string(),
        "--offset".to_string(),
        "9".to_string(),
    ]);
    assert_eq!(oopts.group_id, "g");
    assert_eq!(oopts.offset, 9);
    assert!(!build_offset_fetch_request("g".to_string(), "t".to_string(), 0).is_empty());
    assert!(!build_offset_commit_request("g".to_string(), "t".to_string(), 0, 1).is_empty());

    let sopts = parse_share_group_options(vec![
        "--group=sg".to_string(),
        "--bootstrap-server".to_string(),
        "b:2".to_string(),
    ]);
    assert_eq!(sopts.group_id, "sg");
    assert_eq!(sopts.bootstrap_server, "b:2");
    assert!(build_list_share_groups_request().is_empty());
    assert!(!build_delete_groups_request("sg".to_string()).is_empty());
    let mut w = new_writer();
    w.write_i32(1);
    w.write_i16(0);
    w.write_array_len(1);
    w.write_string("sg".to_string());
    w.write_string("Stable".to_string());
    let groups = parse_list_groups_response(w.bytes());
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].group_id, "sg");
    assert_eq!(groups[0].state, "Stable");

    let aopts = parse_acl_options(vec![
        "--principal=User:alice".to_string(),
        "--resource-name=t".to_string(),
        "--operation=WRITE".to_string(),
    ]);
    assert_eq!(aopts.principal, "User:alice");
    assert_eq!(resource_type_to_code("TOPIC".to_string()), 2);
    assert_eq!(resource_type_from_code(3), "GROUP");
    assert_eq!(operation_to_code("READ".to_string()), 3);
    assert_eq!(operation_from_code(4), "WRITE");
    assert_eq!(permission_to_code("DENY".to_string()), 3);
    assert_eq!(permission_from_code(2), "ALLOW");
    assert_eq!(pattern_type_to_code("PREFIXED".to_string()), 4);
    assert!(!build_create_acls_request(
        "User:a".to_string(),
        "*".to_string(),
        2,
        "t".to_string(),
        3,
        3,
        2
    )
    .is_empty());
    assert!(!build_describe_acls_request(
        "User:a".to_string(),
        "*".to_string(),
        2,
        "t".to_string(),
        3,
        3,
        2
    )
    .is_empty());
    assert!(!build_delete_acls_request(
        "User:a".to_string(),
        "*".to_string(),
        2,
        "t".to_string(),
        3,
        3,
        2
    )
    .is_empty());
    let mut aw = new_writer();
    aw.write_i32(1); // corr
    aw.write_i32(0); // throttle
    aw.write_i16(0); // error
    aw.write_array_len(1);
    aw.write_i8(2);
    aw.write_string("t".to_string());
    aw.write_i8(3);
    aw.write_array_len(1);
    aw.write_string("User:a".to_string());
    aw.write_string("*".to_string());
    aw.write_i8(3);
    aw.write_i8(2);
    let acls = parse_describe_acls_response(aw.bytes());
    assert_eq!(acls.len(), 1);
    assert_eq!(acls[0].resource_type, "TOPIC");
    assert_eq!(acls[0].operation, "READ");

    let copts2 = parse_cluster_options(vec![
        "--bootstrap-server=b:3".to_string(),
        "--config=/tmp/c.toml".to_string(),
    ]);
    assert_eq!(copts2.bootstrap_server, "b:3");
    assert_eq!(copts2.config_path, "/tmp/c.toml");
    let mut cw = new_writer();
    cw.write_i32(1); // corr
    cw.write_array_len(1);
    cw.write_i32(1);
    cw.write_string("localhost".to_string());
    cw.write_i32(9092);
    cw.write_nullable_string(Some("r1".to_string()));
    cw.write_nullable_string(Some("cluster-1".to_string()));
    cw.write_i32(1);
    let cinfo = parse_cluster_metadata_response(cw.bytes());
    assert_eq!(cinfo.cluster_id, "cluster-1");
    assert_eq!(cinfo.controller_id, 1);
    assert_eq!(cinfo.brokers.len(), 1);
    assert_eq!(cinfo.brokers[0].host, "localhost");
    assert!(!build_describe_cluster_configs_request().is_empty());
    assert_eq!(
        get_metric_value_cli(
            "datacore_topics_total 3\n".to_string(),
            "datacore_topics_total".to_string()
        ),
        3
    );

    let hopts = parse_health_options(vec![
        "--bootstrap-server=b:4".to_string(),
        "--timeout=2".to_string(),
    ]);
    assert_eq!(hopts.bootstrap_server, "b:4");
    assert_eq!(hopts.timeout_sec, 2);
    assert!(build_api_versions_request().is_empty());
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    assert!(check_kafka_connectivity(addr, 1));
    assert!(!check_kafka_connectivity("127.0.0.1:1".to_string(), 1));
    assert!(!check_rest_api("http://127.0.0.1:1/health".to_string(), 1));
    let _ = listener;
}
