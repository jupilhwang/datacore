use datacore::infra::observability::*;
use std::collections::HashMap;

#[test]
fn test_log_levels_and_fields() {
    assert_eq!(LogLevel::info.str(), "INFO");
    assert!(matches!(
        log_level_from_string("warning".to_string()),
        LogLevel::warn
    ));
    assert!(matches!(
        log_output_from_string("otlp".to_string()),
        LogOutput::otel
    ));
    assert!(matches!(
        output_format_from_string("text".to_string()),
        OutputFormat::text
    ));
    let f = field_int("count".to_string(), 42);
    assert_eq!(f.key, "count");
    assert_eq!(f.value, "42");
    assert_eq!(field_bool("ok".to_string(), true).value, "true");
    assert_eq!(field_bytes("size".to_string(), 1024).key, "size_bytes");
    assert_eq!(field_err_str("boom".to_string()).key, "error");
    assert_eq!(severity_to_level(9).str(), "INFO");
}

#[test]
fn test_logger_format_and_context() {
    let cfg = LoggerConfig {
        output: LogOutput::none,
        ..Default::default()
    };
    let mut logger = new_logger(cfg);
    logger.log(
        LogLevel::info,
        "hello".to_string(),
        vec![field_string("k".to_string(), "v".to_string())],
    );
    let entry = LogEntry {
        timestamp: 1000,
        level: LogLevel::info,
        message: "test message".to_string(),
        logger_name: "test".to_string(),
        fields: vec![field_string("key".to_string(), "value".to_string())],
        context: LogContext {
            trace_id: "trace-id".to_string(),
            span_id: "span-id".to_string(),
            parent_id: String::new(),
            service: "datacore".to_string(),
            instance: String::new(),
        },
    };
    let json = format_entry_json(entry.clone());
    assert!(json.contains("\"level\":\"INFO\""));
    assert!(json.contains("\"msg\":\"test message\""));
    assert!(json.contains("\"trace_id\":\"trace-id\""));
    assert!(json.contains("\"key\":\"value\""));
    let text = format_entry_text(entry);
    assert!(text.contains("[INFO]"));
    assert!(text.contains("test message"));
    let named = logger.with_name("component".to_string());
    assert_eq!(named.name, "component");
    let with_ctx = logger.with_context(LogContext {
        trace_id: "t".to_string(),
        ..Default::default()
    });
    assert_eq!(with_ctx.context.trace_id, "t");
    assert_eq!(get_level_color(LogLevel::error), "\x1b[31m");
    let payload = build_otlp_logs_payload(
        "svc".to_string(),
        vec![LogEntry {
            timestamp: 5,
            level: LogLevel::warn,
            message: "warn".to_string(),
            logger_name: "l".to_string(),
            fields: vec![],
            context: LogContext::default(),
        }],
    );
    assert!(payload.contains("service.name"));
    assert!(payload.contains("severityNumber\":13"));
    let mut adapter = new_logger_adapter(new_logger(LoggerConfig::default()));
    adapter.info("adapter".to_string(), vec![]);
    let map = HashMap::from([("a".to_string(), "b".to_string())]);
    let _ = logger.map_to_fields(map);
    log_with_context(
        "p".to_string(),
        LogLevel::info,
        "C".to_string(),
        "msg".to_string(),
        HashMap::new(),
    );
}

#[test]
fn test_metrics() {
    let mut reg = new_registry();
    let mut counter = reg.register(
        "test_counter".to_string(),
        "A counter".to_string(),
        MetricType::counter,
    );
    counter.inc();
    counter.inc_by(2.5);
    assert_eq!(counter.get_value(), 3.5);
    let snap = counter.snapshot();
    assert_eq!(snap.value, 3.5);

    let mut gauge = Metric {
        name: "g".to_string(),
        help: "gauge".to_string(),
        metric_type: MetricType::gauge,
        labels: HashMap::new(),
        value: 0.0,
        count: 0,
        sum: 0.0,
        buckets: Vec::new(),
        mu: std::sync::Mutex::new(()),
    };
    gauge.set(10.0);
    gauge.dec();
    gauge.dec_by(2.0);
    assert_eq!(gauge.get_value(), 7.0);

    let mut hist = reg.register(
        "test_hist".to_string(),
        "A histogram".to_string(),
        MetricType::histogram,
    );
    hist.observe(0.02);
    hist.observe(0.5);
    let snap = hist.snapshot();
    assert_eq!(snap.count, 2);
    assert_eq!(snap.sum, 0.52);
    assert!(!snap.buckets.is_empty());
    let prom = reg.export_prometheus();
    assert!(prom.contains("# HELP test_counter A counter"));
    assert!(prom.contains("# TYPE test_counter counter"));
    assert!(reg.get("test_counter".to_string()).is_some());
    let mut timer = hist.start_timer();
    timer.observe_duration();
}

#[test]
fn test_protocol_metrics() {
    let mut m = new_protocol_metrics();
    m.record_request("Produce".to_string(), 10, true, 100, 20);
    m.record_request("Produce".to_string(), 30, false, 50, 0);
    let summary = m.get_summary();
    assert!(summary.contains("Produce: 2 requests, 1 failed"));
    assert!(summary.contains("avg_latency=20.00ms"));
    m.reset();
    let summary = m.get_summary();
    assert!(summary.contains("Total Errors: 0"));
}

#[test]
fn test_atomic_metrics() {
    let mut c = new_sharded_counter();
    c.inc();
    c.inc_by(5);
    c.dec();
    assert_eq!(c.get(), 5);
    c.set(100);
    assert_eq!(c.get(), 100);
    c.reset();
    assert_eq!(c.get(), 0);
    let mut m = new_sharded_metrics();
    m.record_append(2, 100, 5000);
    m.record_fetch(3, 200, 10000);
    m.record_topic_create();
    m.record_topic_delete();
    m.record_topic_lookup();
    m.record_offset_commit(2);
    m.record_offset_fetch(1);
    m.record_group_save();
    m.record_group_load();
    m.record_group_delete();
    m.record_error();
    m.record_delete_records();
    let s = m.get_summary();
    assert_eq!(s.append_count, 1);
    assert_eq!(s.append_record_count, 2);
    assert_eq!(s.fetch_bytes, 200);
    assert_eq!(s.get_append_latency_avg_ms(), 5.0);
    assert!(s.to_string().contains("[ShardedMetrics]"));
    m.reset();
    assert_eq!(m.get_summary().append_count, 0);
}

#[test]
fn test_metrics_helpers() {
    let mut m = new_datacore_metrics();
    m.record_produce("t".to_string(), 100, 2, true, 1.5);
    m.record_fetch("t".to_string(), 50, 1, false, 2.5);
    m.record_connection_open();
    m.record_connection_close();
    m.record_connection_rejected();
    m.record_auth_success();
    m.record_auth_failure();
    m.record_group_state("consumer".to_string(), "stable".to_string(), 1);
    m.record_group_state("classic".to_string(), "stable".to_string(), 1);
    m.record_offset_commit();
    m.record_storage_append(10, 0.1);
    m.record_storage_fetch(20, 0.2);
    m.record_request_timing(1.0, 2.0, 3.0, 4.0);
    m.update_gauges(1, 2, 3, 4);
    m.record_share_group_acquire(1);
    m.record_share_group_ack(1);
    m.record_share_group_release(1);
    m.record_share_group_reject(1);
    m.update_share_group_sessions(2);
    m.record_grpc_request(true, 0.01);
    m.update_grpc_connections(3);
    m.update_partition_metrics(100, 5, 2);
    m.update_consumer_group_metrics(4, 10);
    assert_eq!(m.messages_produced_total.get_value(), 2.0);
    let _ = new_broker_topic_metrics();
    let _ = new_request_metrics();
    let _ = new_socket_server_metrics();
    let _ = new_group_coordinator_metrics();
    let _ = new_log_metrics();
    let _ = new_auth_metrics();
    let _ = new_storage_metrics();
    let _ = new_schema_registry_metrics();
    let _ = new_share_group_metrics();
    let _ = new_grpc_gateway_metrics();
    let _ = new_partition_detail_metrics();
    let _ = new_consumer_group_detail_metrics();
}

#[test]
fn test_tracing_and_otlp() {
    let mut tracer = new_default_tracer();
    let mut span = tracer.start_span(
        "op".to_string(),
        vec![
            with_kind(SpanKind::server),
            with_attributes(vec![attr_string("k".to_string(), "v".to_string())]),
        ],
    );
    assert!(span.context.is_valid());
    span.set_attribute(attr_int("n".to_string(), 3));
    span.set_attribute(attr_bool("b".to_string(), true));
    span.set_attribute(attr_float("f".to_string(), 1.5));
    span.add_event("ev".to_string(), vec![]);
    span.set_status(SpanStatus::ok, String::new());
    span.end();
    assert!(span.ended);
    assert!(span.duration() >= 0);
    assert_eq!(span.attributes.len(), 4);
    let mut headers = HashMap::new();
    inject_context(span.context.clone(), &mut headers);
    let extracted = extract_context(headers);
    assert_eq!(extracted.trace_id, span.context.trace_id);
    assert!(extracted.is_sampled());
    assert_eq!(format_span_value(SpanValue::String("x".to_string())), "x");
    let json = export_span_json(span, new_default_tracer());
    assert!(json.contains("\"name\":\"op\""));

    let cfg = OTLPConfig {
        endpoint: "http://127.0.0.1:1".to_string(),
        batch_size: 1,
        ..Default::default()
    };
    let mut exp = new_otlp_exporter(cfg);
    exp.add_log(LogEntry {
        timestamp: 1,
        level: LogLevel::info,
        message: "m".to_string(),
        logger_name: "l".to_string(),
        fields: vec![field_string("a".to_string(), "b".to_string())],
        context: LogContext::default(),
    });
    let payload = exp.build_logs_payload(vec![LogEntry {
        timestamp: 1,
        level: LogLevel::info,
        message: "m".to_string(),
        logger_name: "l".to_string(),
        fields: vec![],
        context: LogContext::default(),
    }]);
    assert!(payload.contains("service.version"));
    assert!(!now_unix_nano().is_empty());
    let _ = get_otlp_exporter();
    shutdown_otlp_exporter();
}

#[test]
fn test_provider_and_metrics_server() {
    let mut p = new_telemetry_provider_default();
    p.init();
    p.start_metrics_export();
    p.metrics_export_loop();
    p.shutdown();
    let server = new_metrics_server("127.0.0.1".to_string(), 0);
    assert!(server.health_response().contains("healthy"));
    assert!(server.ready_response().contains("ready"));
    assert!(server.not_found_response().contains("404"));
    let _ = server.metrics_response();
}
