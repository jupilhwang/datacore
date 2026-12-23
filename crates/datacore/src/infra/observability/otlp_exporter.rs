// OTLP exporter for logs, spans, and metrics.

impl OTLPExporter {
    pub fn start(&mut self) {
        self.running = true;
    }
    pub fn stop(&mut self) {
        self.running = false;
        self.flush();
    }
    pub fn flush_loop(&mut self) {
        if self.running {
            self.flush();
        }
    }
    pub fn flush(&mut self) {
        let _flush_g = self.flush_lock.lock().unwrap();
        drop(_flush_g);
        let logs = {
            let _g = self.buffer_lock.lock().unwrap();
            let logs = self.log_buffer.clone();
            self.log_buffer.clear();
            logs
        };
        if !logs.is_empty() {
            self.export_logs(logs);
        }
        let spans = {
            let _g = self.buffer_lock.lock().unwrap();
            let spans = std::mem::take(&mut self.span_buffer);
            spans
        };
        if !spans.is_empty() {
            self.export_spans(spans);
        }
    }
    pub fn add_log(&mut self, entry: crate::infra::observability::LogEntry) {
        let should_flush;
        {
            let _g = self.buffer_lock.lock().unwrap();
            if self.config.max_log_buffer_size > 0
                && self.log_buffer.len() >= self.config.max_log_buffer_size as usize
            {
                let drop_count = (self.log_buffer.len() / 10).max(1);
                self.log_buffer.drain(0..drop_count);
                self.logs_dropped += drop_count as u64;
            }
            self.log_buffer.push(entry);
            should_flush = self.config.batch_size > 0
                && self.log_buffer.len() >= self.config.batch_size as usize;
        }
        if should_flush {
            self.flush();
        }
    }
    pub fn export_logs(&mut self, entries: Vec<crate::infra::observability::LogEntry>) {
        if entries.is_empty() || self.config.endpoint.is_empty() {
            return;
        }
        let payload = self.build_logs_payload(entries);
        let endpoint = format!("{}/v1/logs", self.config.endpoint.trim_end_matches('/'));
        self.send_with_retry(endpoint, payload);
    }
    pub fn build_logs_payload(
        &self,
        entries: Vec<crate::infra::observability::LogEntry>,
    ) -> String {
        let mut sb = String::new();
        sb.push_str("{\"resourceLogs\":[{\"resource\":{\"attributes\":[");
        sb.push_str(&format!(
            "{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(self.config.service_name.clone())
        ));
        sb.push_str(&format!(
            ",{{\"key\":\"service.version\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(self.config.service_version.clone())
        ));
        if !self.config.instance_id.is_empty() {
            sb.push_str(&format!(
                ",{{\"key\":\"service.instance.id\",\"value\":{{\"stringValue\":\"{}\"}}}}",
                crate::common::binary_utils::escape_json_string(self.config.instance_id.clone())
            ));
        }
        sb.push_str(&format!(
            ",{{\"key\":\"deployment.environment\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(self.config.environment.clone())
        ));
        sb.push_str("]},\"scopeLogs\":[{\"scope\":{\"name\":\"datacore\"},\"logRecords\":[");
        for (i, entry) in entries.into_iter().enumerate() {
            if i > 0 {
                sb.push(',');
            }
            sb.push_str(&self.build_log_record(entry));
        }
        sb.push_str("]}]}]}");
        sb
    }
    pub fn build_log_record(&self, entry: crate::infra::observability::LogEntry) -> String {
        let severity_number = match entry.level {
            crate::infra::observability::LogLevel::trace => 1,
            crate::infra::observability::LogLevel::debug => 5,
            crate::infra::observability::LogLevel::info => 9,
            crate::infra::observability::LogLevel::warn => 13,
            crate::infra::observability::LogLevel::error => 17,
            crate::infra::observability::LogLevel::fatal => 21,
        };
        let ts = entry.timestamp.saturating_mul(1_000_000);
        let mut sb = String::new();
        sb.push_str(&format!("{{\"timeUnixNano\":\"{}\"", ts));
        sb.push_str(&format!(",\"observedTimeUnixNano\":\"{}\"", ts));
        sb.push_str(&format!(",\"severityNumber\":{}", severity_number));
        sb.push_str(&format!(",\"severityText\":\"{}\"", entry.level.str()));
        sb.push_str(&format!(
            ",\"body\":{{\"stringValue\":\"{}\"}}",
            crate::common::binary_utils::escape_json_string(entry.message)
        ));
        if !entry.context.trace_id.is_empty() {
            sb.push_str(&format!(",\"traceId\":\"{}\"", entry.context.trace_id));
        }
        if !entry.context.span_id.is_empty() {
            sb.push_str(&format!(",\"spanId\":\"{}\"", entry.context.span_id));
        }
        sb.push_str(",\"attributes\":[");
        sb.push_str(&format!(
            "{{\"key\":\"logger.name\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(entry.logger_name)
        ));
        for f in entry.fields {
            sb.push_str(&format!(
                ",{{\"key\":\"{}\",\"value\":{{\"stringValue\":\"{}\"}}}}",
                crate::common::binary_utils::escape_json_string(f.key),
                crate::common::binary_utils::escape_json_string(f.value)
            ));
        }
        sb.push_str("]}");
        sb
    }
    pub fn add_span(&mut self, span: Box<crate::infra::observability::Span>) {
        let should_flush;
        {
            let _g = self.buffer_lock.lock().unwrap();
            if self.config.max_span_buffer_size > 0
                && self.span_buffer.len() >= self.config.max_span_buffer_size as usize
            {
                let drop_count = (self.span_buffer.len() / 10).max(1);
                self.span_buffer.drain(0..drop_count);
                self.spans_dropped += drop_count as u64;
            }
            self.span_buffer.push(span);
            should_flush = self.config.batch_size > 0
                && self.span_buffer.len() >= self.config.batch_size as usize;
        }
        if should_flush {
            self.flush();
        }
    }
    pub fn export_spans(&mut self, spans: Vec<Box<crate::infra::observability::Span>>) {
        if spans.is_empty() || self.config.endpoint.is_empty() {
            return;
        }
        let payload = self.build_spans_payload(spans);
        let endpoint = format!("{}/v1/traces", self.config.endpoint.trim_end_matches('/'));
        self.send_with_retry(endpoint, payload);
    }
    pub fn build_spans_payload(
        &self,
        spans: Vec<Box<crate::infra::observability::Span>>,
    ) -> String {
        let mut sb = String::new();
        sb.push_str("{\"resourceSpans\":[{\"resource\":{\"attributes\":[");
        sb.push_str(&format!(
            "{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(self.config.service_name.clone())
        ));
        sb.push_str("]},\"scopeSpans\":[{\"scope\":{\"name\":\"datacore\"},\"spans\":[");
        for (i, span) in spans.into_iter().enumerate() {
            if i > 0 {
                sb.push(',');
            }
            sb.push_str(&self.build_span_record(span));
        }
        sb.push_str("]}]}]}");
        sb
    }
    pub fn build_span_record(&self, span: Box<crate::infra::observability::Span>) -> String {
        let mut sb = String::new();
        sb.push_str(&format!(
            "{{\"traceId\":\"{}\",\"spanId\":\"{}\",\"parentSpanId\":\"{}\",\"name\":\"{}\",\"kind\":{}",
            span.context.trace_id,
            span.context.span_id,
            span.context.parent_id,
            crate::common::binary_utils::escape_json_string(span.name.clone()),
            match span.kind {
                crate::infra::observability::SpanKind::internal => 1,
                crate::infra::observability::SpanKind::server => 2,
                crate::infra::observability::SpanKind::client => 3,
                crate::infra::observability::SpanKind::producer => 4,
                crate::infra::observability::SpanKind::consumer => 5,
            }
        ));
        sb.push_str(&format!(
            ",\"startTimeUnixNano\":{},\"endTimeUnixNano\":{}",
            span.start_time.saturating_mul(1_000_000),
            span.end_time.saturating_mul(1_000_000)
        ));
        sb.push_str(&format!(
            ",\"status\":{{\"code\":{},\"message\":\"{}\"}},\"attributes\":[",
            match span.status {
                crate::infra::observability::SpanStatus::unset => 0,
                crate::infra::observability::SpanStatus::ok => 1,
                crate::infra::observability::SpanStatus::error => 2,
            },
            crate::common::binary_utils::escape_json_string(span.status_msg.clone())
        ));
        for (i, a) in span.attributes.iter().enumerate() {
            if i > 0 {
                sb.push(',');
            }
            sb.push_str(&self.build_attribute(a.clone()));
        }
        sb.push_str("]}");
        sb
    }
    pub fn build_attribute(&self, attr: crate::infra::observability::SpanAttribute) -> String {
        let value = crate::infra::observability::tracing::format_span_value(attr.value);
        format!(
            "{{\"key\":\"{}\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(attr.key),
            crate::common::binary_utils::escape_json_string(value)
        )
    }
    pub fn send_with_retry(&self, endpoint: String, payload: String) {
        let attempts = self.config.retry_count.max(1);
        for _ in 0..attempts {
            if self.send_http(endpoint.clone(), payload.clone()) {
                return;
            }
        }
    }
    pub fn send_http(&self, endpoint: String, payload: String) -> bool {
        crate::infra::observability::logger::try_http_post(
            endpoint,
            payload,
            self.config.timeout_ms,
        )
    }
    pub fn export_metrics_snapshot(&mut self) {
        let reg = crate::infra::observability::metrics::get_registry();
        let payload = self.build_metrics_payload(*reg);
        let endpoint = format!("{}/v1/metrics", self.config.endpoint.trim_end_matches('/'));
        self.send_with_retry(endpoint, payload);
    }
    pub fn build_metrics_payload(
        &self,
        reg: crate::infra::observability::MetricsRegistry,
    ) -> String {
        let mut sb = String::new();
        sb.push_str("{\"resourceMetrics\":[{\"resource\":{\"attributes\":[");
        sb.push_str(&format!(
            "{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"{}\"}}}}",
            crate::common::binary_utils::escape_json_string(self.config.service_name.clone())
        ));
        sb.push_str("]},\"scopeMetrics\":[{\"scope\":{\"name\":\"datacore\"},\"metrics\":[");
        let mut names: Vec<&String> = reg.metrics.keys().collect();
        names.sort();
        for (i, name) in names.into_iter().enumerate() {
            if i > 0 {
                sb.push(',');
            }
            let metric = reg.metrics.get(name).unwrap();
            sb.push_str(
                &self.build_metric_record(name.clone(), Box::new(clone_metric_snapshot(metric))),
            );
        }
        sb.push_str("]}]}]}");
        sb
    }
    pub fn build_metric_record(
        &self,
        name: String,
        metric: Box<crate::infra::observability::Metric>,
    ) -> String {
        let snap = metric.snapshot();
        format!(
            "{{\"name\":\"{}\",\"description\":\"{}\",\"gauge\":{{\"dataPoints\":[{{\"asDouble\":{}}}]}}}}",
            crate::common::binary_utils::escape_json_string(name),
            crate::common::binary_utils::escape_json_string(metric.help.clone()),
            snap.value
        )
    }
}

#[derive(Clone)]
pub struct OTLPConfig {
    pub endpoint: String,
    pub service_name: String,
    pub service_version: String,
    pub instance_id: String,
    pub environment: String,
    pub timeout_ms: isize,
    pub batch_size: isize,
    pub flush_interval_ms: isize,
    pub retry_count: isize,
    pub retry_delay_ms: isize,
    pub max_log_buffer_size: isize,
    pub max_span_buffer_size: isize,
}

impl Default for OTLPConfig {
    fn default() -> Self {
        Self {
            endpoint: "http://localhost:4318".to_string(),
            service_name: "datacore".to_string(),
            service_version: "0.28.0".to_string(),
            instance_id: String::new(),
            environment: "development".to_string(),
            timeout_ms: 5000,
            batch_size: 100,
            flush_interval_ms: 1000,
            retry_count: 3,
            retry_delay_ms: 1000,
            max_log_buffer_size: 10000,
            max_span_buffer_size: 5000,
        }
    }
}

pub struct OTLPExporter {
    pub config: OTLPConfig,
    pub log_buffer: Vec<crate::infra::observability::LogEntry>,
    pub span_buffer: Vec<Box<crate::infra::observability::Span>>,
    pub buffer_lock: std::sync::Mutex<()>,
    pub running: bool,
    pub flush_lock: std::sync::Mutex<()>,
    pub logs_dropped: u64,
    pub spans_dropped: u64,
}

pub fn new_otlp_exporter(config: OTLPConfig) -> Box<OTLPExporter> {
    Box::new(OTLPExporter {
        config,
        log_buffer: Vec::new(),
        span_buffer: Vec::new(),
        buffer_lock: std::sync::Mutex::new(()),
        running: false,
        flush_lock: std::sync::Mutex::new(()),
        logs_dropped: 0,
        spans_dropped: 0,
    })
}

pub struct OTLPExporterHolder {
    pub exporter: Box<OTLPExporter>,
    pub lock: std::sync::Mutex<()>,
}

pub const otlp_holder: &'static str = "";

static GLOBAL_OTLP_CONFIG: std::sync::OnceLock<std::sync::Mutex<Option<OTLPConfig>>> =
    std::sync::OnceLock::new();

pub fn init_otlp_exporter(config: OTLPConfig) {
    let cell = GLOBAL_OTLP_CONFIG.get_or_init(|| std::sync::Mutex::new(None));
    let mut guard = cell.lock().unwrap();
    *guard = Some(config);
}

pub fn get_otlp_exporter() -> Option<Box<OTLPExporter>> {
    let cell = GLOBAL_OTLP_CONFIG.get_or_init(|| std::sync::Mutex::new(None));
    let guard = cell.lock().unwrap();
    guard.as_ref().map(|c| new_otlp_exporter(clone_config(c)))
}

pub fn shutdown_otlp_exporter() {
    let cell = GLOBAL_OTLP_CONFIG.get_or_init(|| std::sync::Mutex::new(None));
    let mut guard = cell.lock().unwrap();
    if let Some(cfg) = guard.take() {
        let mut exp = new_otlp_exporter(cfg);
        exp.stop();
    }
}

pub fn now_unix_nano() -> String {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos().to_string())
        .unwrap_or_else(|_| "0".to_string())
}

fn clone_config(c: &OTLPConfig) -> OTLPConfig {
    OTLPConfig {
        endpoint: c.endpoint.clone(),
        service_name: c.service_name.clone(),
        service_version: c.service_version.clone(),
        instance_id: c.instance_id.clone(),
        environment: c.environment.clone(),
        timeout_ms: c.timeout_ms,
        batch_size: c.batch_size,
        flush_interval_ms: c.flush_interval_ms,
        retry_count: c.retry_count,
        retry_delay_ms: c.retry_delay_ms,
        max_log_buffer_size: c.max_log_buffer_size,
        max_span_buffer_size: c.max_span_buffer_size,
    }
}

fn clone_metric_snapshot(
    m: &crate::infra::observability::Metric,
) -> crate::infra::observability::Metric {
    crate::infra::observability::Metric {
        name: m.name.clone(),
        help: m.help.clone(),
        metric_type: m.metric_type,
        labels: m.labels.clone(),
        value: m.value,
        count: m.count,
        sum: m.sum,
        buckets: m.buckets.clone(),
        mu: std::sync::Mutex::new(()),
    }
}
