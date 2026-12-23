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
