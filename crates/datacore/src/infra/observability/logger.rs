// Structured logging (JSON/text) with context propagation and OTLP payload builders.

impl LogLevel {
    pub fn str(&self) -> String {
        match self {
            LogLevel::trace => "TRACE",
            LogLevel::debug => "DEBUG",
            LogLevel::info => "INFO",
            LogLevel::warn => "WARN",
            LogLevel::error => "ERROR",
            LogLevel::fatal => "FATAL",
        }
        .to_string()
    }
}

impl Logger {
    pub fn with_name(&self, name: String) -> Box<Logger> {
        let mut l = clone_logger(self);
        l.name = name;
        Box::new(l)
    }
    pub fn with_context(&self, ctx: LogContext) -> Box<Logger> {
        let mut l = clone_logger(self);
        l.context = ctx;
        Box::new(l)
    }
    pub fn with_fields(&self, fields: Vec<crate::service::port::LogField>) -> Box<Logger> {
        let mut l = clone_logger(self);
        l.fields.extend(fields);
        Box::new(l)
    }
    pub fn should_log(&self, level: LogLevel) -> bool {
        (level as i32) >= (self.level as i32)
    }
    pub fn log(
        &mut self,
        level: LogLevel,
        msg: String,
        fields: Vec<crate::service::port::LogField>,
    ) {
        if !self.should_log(level) {
            return;
        }
        if matches!(self.output, LogOutput::none) {
            return;
        }
        let mut all_fields = self.fields.clone();
        all_fields.extend(fields);
        let entry = LogEntry {
            timestamp: now_millis(),
            level,
            message: msg,
            logger_name: self.name.clone(),
            fields: all_fields,
            context: self.context.clone(),
        };
        if matches!(self.output, LogOutput::stdout | LogOutput::both) {
            let output = if matches!(self.format, OutputFormat::json) {
                format_entry_json(clone_entry(&entry))
            } else {
                format_entry_text(clone_entry(&entry))
            };
            if (level as i32) >= (LogLevel::error as i32) {
                eprint!("{}", output);
            } else {
                print!("{}", output);
            }
        }
        if matches!(self.output, LogOutput::otel | LogOutput::both) {
            let _g = self.buffer_lock.lock().unwrap();
            self.otlp_buffer.push(entry);
        }
    }
    pub fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        if (self.level as i32) <= (LogLevel::debug as i32) {
            self.log(LogLevel::debug, msg, fields);
        }
    }
    pub fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        if (self.level as i32) <= (LogLevel::info as i32) {
            self.log(LogLevel::info, msg, fields);
        }
    }
    pub fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        if (self.level as i32) <= (LogLevel::warn as i32) {
            self.log(LogLevel::warn, msg, fields);
        }
    }
    pub fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.log(LogLevel::error, msg, fields);
    }
    pub fn fatal(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.log(LogLevel::fatal, msg, fields);
    }
    pub fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        if (self.level as i32) <= (LogLevel::trace as i32) {
            self.log(LogLevel::trace, msg, fields);
        }
    }
    pub fn map_to_fields(
        &self,
        m: std::collections::HashMap<String, String>,
    ) -> Vec<crate::service::port::LogField> {
        m.into_iter()
            .map(|(k, v)| crate::service::port::LogField { key: k, value: v })
            .collect()
    }
    pub fn debug_map(&mut self, msg: String, m: std::collections::HashMap<String, String>) {
        if (self.level as i32) <= (LogLevel::debug as i32) {
            let fields = self.map_to_fields(m);
            self.log(LogLevel::debug, msg, fields);
        }
    }
    pub fn info_map(&mut self, msg: String, m: std::collections::HashMap<String, String>) {
        if (self.level as i32) <= (LogLevel::info as i32) {
            let fields = self.map_to_fields(m);
            self.log(LogLevel::info, msg, fields);
        }
    }
    pub fn warn_map(&mut self, msg: String, m: std::collections::HashMap<String, String>) {
        if (self.level as i32) <= (LogLevel::warn as i32) {
            let fields = self.map_to_fields(m);
            self.log(LogLevel::warn, msg, fields);
        }
    }
    pub fn error_map(&mut self, msg: String, m: std::collections::HashMap<String, String>) {
        let fields = self.map_to_fields(m);
        self.log(LogLevel::error, msg, fields);
    }
    pub fn fatal_map(&mut self, msg: String, m: std::collections::HashMap<String, String>) {
        let fields = self.map_to_fields(m);
        self.log(LogLevel::fatal, msg, fields);
    }
    pub fn flush(&mut self) {
        if self.otlp_endpoint.is_empty() {
            return;
        }
        let entries = {
            let _g = self.buffer_lock.lock().unwrap();
            if self.otlp_buffer.is_empty() {
                return;
            }
            let entries = self.otlp_buffer.clone();
            self.otlp_buffer.clear();
            entries
        };
        export_logs_to_otlp(
            self.otlp_endpoint.clone(),
            self.context.service.clone(),
            entries,
        );
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    trace = 0,
    debug = 1,
    info = 2,
    warn = 3,
    error = 4,
    fatal = 5,
}

pub fn log_level_from_string(s: String) -> LogLevel {
    match s.to_lowercase().as_str() {
        "trace" => LogLevel::trace,
        "debug" => LogLevel::debug,
        "info" => LogLevel::info,
        "warn" | "warning" => LogLevel::warn,
        "error" => LogLevel::error,
        "fatal" => LogLevel::fatal,
        _ => LogLevel::info,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOutput {
    stdout,
    otel,
    both,
    none,
}

pub fn log_output_from_string(s: String) -> LogOutput {
    match s.to_lowercase().as_str() {
        "stdout" | "console" => LogOutput::stdout,
        "otel" | "otlp" | "opentelemetry" => LogOutput::otel,
        "both" | "all" => LogOutput::both,
        "none" | "off" | "disabled" => LogOutput::none,
        _ => LogOutput::stdout,
    }
}

pub type LogField = crate::service::port::LogField;

pub fn field_string(key: String, value: String) -> crate::service::port::LogField {
    crate::service::port::LogField { key, value }
}

pub fn field_int(key: String, value: i64) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key,
        value: value.to_string(),
    }
}

pub fn field_uint(key: String, value: u64) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key,
        value: value.to_string(),
    }
}

pub fn field_float(key: String, value: f64) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key,
        value: format!("{:.6}", value),
    }
}

pub fn field_bool(key: String, value: bool) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key,
        value: if value { "true" } else { "false" }.to_string(),
    }
}

pub fn field_error(
    err: Box<dyn std::error::Error + Send + Sync>,
) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key: "error".to_string(),
        value: err.to_string(),
    }
}

pub fn field_err_str(err_msg: String) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key: "error".to_string(),
        value: err_msg,
    }
}

pub fn field_duration(key: String, d: i64) -> crate::service::port::LogField {
    let ms = d as f64 / 1_000_000.0;
    crate::service::port::LogField {
        key: format!("{}_ms", key),
        value: format!("{:.3}", ms),
    }
}

pub fn field_bytes(key: String, size: i64) -> crate::service::port::LogField {
    crate::service::port::LogField {
        key: format!("{}_bytes", key),
        value: size.to_string(),
    }
}

#[derive(Clone)]
pub struct LogContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_id: String,
    pub service: String,
    pub instance: String,
}

impl Default for LogContext {
    fn default() -> Self {
        Self {
            trace_id: String::new(),
            span_id: String::new(),
            parent_id: String::new(),
            service: String::new(),
            instance: String::new(),
        }
    }
}

#[derive(Clone)]
pub struct LogEntry {
    pub timestamp: i64,
    pub level: LogLevel,
    pub message: String,
    pub logger_name: String,
    pub fields: Vec<crate::service::port::LogField>,
    pub context: LogContext,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputFormat {
    json,
    text,
}

pub fn output_format_from_string(s: String) -> OutputFormat {
    match s.to_lowercase().as_str() {
        "json" => OutputFormat::json,
        "text" | "plain" | "console" => OutputFormat::text,
        _ => OutputFormat::json,
    }
}

pub struct LoggerConfig {
    pub name: String,
    pub level: LogLevel,
    pub format: OutputFormat,
    pub output: LogOutput,
    pub service: String,
    pub instance_id: String,
    pub otlp_endpoint: String,
}

impl Default for LoggerConfig {
    fn default() -> Self {
        Self {
            name: "datacore".to_string(),
            level: LogLevel::info,
            format: OutputFormat::json,
            output: LogOutput::stdout,
            service: "datacore".to_string(),
            instance_id: String::new(),
            otlp_endpoint: String::new(),
        }
    }
}

pub struct Logger {
    pub name: String,
    pub level: LogLevel,
    pub format: OutputFormat,
    pub output: LogOutput,
    pub context: LogContext,
    pub fields: Vec<crate::service::port::LogField>,
    pub otlp_endpoint: String,
    pub otlp_buffer: Vec<LogEntry>,
    pub buffer_lock: std::sync::Mutex<()>,
}

pub fn new_logger(config: LoggerConfig) -> Box<Logger> {
    Box::new(Logger {
        name: config.name,
        level: config.level,
        format: config.format,
        output: config.output,
        context: LogContext {
            trace_id: String::new(),
            span_id: String::new(),
            parent_id: String::new(),
            service: config.service,
            instance: config.instance_id,
        },
        fields: Vec::new(),
        otlp_endpoint: config.otlp_endpoint,
        otlp_buffer: Vec::new(),
        buffer_lock: std::sync::Mutex::new(()),
    })
}

pub fn new_default_logger() -> Box<Logger> {
    new_logger(LoggerConfig::default())
}

pub struct LoggerHolder {
    pub logger: Box<Logger>,
    pub lock: std::sync::Mutex<()>,
}

pub const logger_holder: &'static str = "";

static GLOBAL_LOGGER: std::sync::OnceLock<std::sync::Mutex<Box<Logger>>> =
    std::sync::OnceLock::new();

pub fn init_global_logger(config: LoggerConfig) {
    let logger = new_logger(config);
    let cell = GLOBAL_LOGGER.get_or_init(|| std::sync::Mutex::new(new_default_logger()));
    let mut guard = cell.lock().unwrap();
    *guard = logger;
}

pub fn get_logger() -> Box<Logger> {
    let cell = GLOBAL_LOGGER.get_or_init(|| std::sync::Mutex::new(new_default_logger()));
    let guard = cell.lock().unwrap();
    Box::new(clone_logger(&guard))
}

pub fn get_named_logger(name: String) -> Box<Logger> {
    get_logger().with_name(name)
}

pub fn log_trace(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().trace(msg, fields);
}
pub fn log_debug(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().debug(msg, fields);
}
pub fn log_info(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().info(msg, fields);
}
pub fn log_warn(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().warn(msg, fields);
}
pub fn log_error(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().error(msg, fields);
}
pub fn log_fatal(msg: String, fields: Vec<crate::service::port::LogField>) {
    get_logger().fatal(msg, fields);
}

pub const log_builder_initial_cap: i64 = 1024;

pub const json_timestamp_prefix: &'static [u8] = "{\"timestamp\":\"".as_bytes();
pub const json_level_prefix: &'static [u8] = "\",\"level\":\"".as_bytes();
pub const json_logger_prefix: &'static [u8] = "\",\"logger\":\"".as_bytes();
pub const json_msg_prefix: &'static [u8] = "\",\"msg\":\"".as_bytes();
pub const json_quote_close: &'static [u8] = "\"".as_bytes();
pub const json_trace_id_prefix: &'static [u8] = ",\"trace_id\":\"".as_bytes();
pub const json_span_id_prefix: &'static [u8] = ",\"span_id\":\"".as_bytes();
pub const json_service_prefix: &'static [u8] = ",\"service\":\"".as_bytes();
pub const json_field_key_prefix: &'static [u8] = ",\"".as_bytes();
pub const json_field_kv_sep: &'static [u8] = "\":\"".as_bytes();
pub const json_entry_suffix: &'static [u8] = "}\n".as_bytes();

pub fn format_entry_json(entry: LogEntry) -> String {
    let mut sb = String::new();
    sb.push_str("{\"timestamp\":\"");
    sb.push_str(&entry.timestamp.to_string());
    sb.push_str("\",\"level\":\"");
    sb.push_str(&entry.level.str());
    sb.push_str("\",\"logger\":\"");
    sb.push_str(&crate::common::binary_utils::escape_json_string(
        entry.logger_name,
    ));
    sb.push_str("\",\"msg\":\"");
    sb.push_str(&crate::common::binary_utils::escape_json_string(
        entry.message,
    ));
    sb.push('"');
    if !entry.context.trace_id.is_empty() {
        sb.push_str(",\"trace_id\":\"");
        sb.push_str(&entry.context.trace_id);
        sb.push('"');
    }
    if !entry.context.span_id.is_empty() {
        sb.push_str(",\"span_id\":\"");
        sb.push_str(&entry.context.span_id);
        sb.push('"');
    }
    if !entry.context.service.is_empty() {
        sb.push_str(",\"service\":\"");
        sb.push_str(&entry.context.service);
        sb.push('"');
    }
    for f in entry.fields {
        sb.push_str(",\"");
        sb.push_str(&crate::common::binary_utils::escape_json_string(f.key));
        sb.push_str("\":\"");
        sb.push_str(&crate::common::binary_utils::escape_json_string(f.value));
        sb.push('"');
    }
    sb.push_str("}\n");
    sb
}

pub fn format_entry_text(entry: LogEntry) -> String {
    let mut sb = String::new();
    let secs = entry.timestamp / 1000;
    let millis = entry.timestamp % 1000;
    sb.push_str(&format!("{}.{:03} ", secs, millis));
    sb.push_str(&get_level_color(entry.level));
    sb.push('[');
    sb.push_str(&entry.level.str());
    sb.push_str("]\x1b[0m ");
    sb.push('[');
    sb.push_str(&entry.logger_name);
    sb.push_str("] ");
    sb.push_str(&entry.message);
    if !entry.fields.is_empty() {
        sb.push_str(" |");
        for f in entry.fields {
            sb.push_str(&format!(" {}={}", f.key, f.value));
        }
    }
    if !entry.context.trace_id.is_empty() {
        sb.push_str(&format!(" trace_id={}", entry.context.trace_id));
    }
    sb.push('\n');
    sb
}

pub fn get_level_color(level: LogLevel) -> String {
    match level {
        LogLevel::trace => "\x1b[90m",
        LogLevel::debug => "\x1b[36m",
        LogLevel::info => "\x1b[32m",
        LogLevel::warn => "\x1b[33m",
        LogLevel::error => "\x1b[31m",
        LogLevel::fatal => "\x1b[35m",
    }
    .to_string()
}

pub fn export_logs_to_otlp(endpoint: String, service_name: String, entries: Vec<LogEntry>) {
    if entries.is_empty() || endpoint.is_empty() {
        return;
    }
    let payload = build_otlp_logs_payload(service_name, entries);
    send_otlp_http(endpoint, payload);
}

pub fn build_otlp_logs_payload(service_name: String, entries: Vec<LogEntry>) -> String {
    let mut sb = String::new();
    sb.push_str("{\"resourceLogs\":[{\"resource\":{\"attributes\":[");
    sb.push_str(&format!(
        "{{\"key\":\"service.name\",\"value\":{{\"stringValue\":\"{}\"}}}}",
        crate::common::binary_utils::escape_json_string(service_name)
    ));
    sb.push_str("]},\"scopeLogs\":[{\"logRecords\":[");
    for (i, entry) in entries.into_iter().enumerate() {
        if i > 0 {
            sb.push(',');
        }
        sb.push_str(&build_otlp_log_record(entry));
    }
    sb.push_str("]}]}]}");
    sb
}

pub fn build_otlp_log_record(entry: LogEntry) -> String {
    let severity_number = match entry.level {
        LogLevel::trace => 1,
        LogLevel::debug => 5,
        LogLevel::info => 9,
        LogLevel::warn => 13,
        LogLevel::error => 17,
        LogLevel::fatal => 21,
    };
    let mut sb = String::new();
    sb.push_str(&format!(
        "{{\"timeUnixNano\":\"{}\"",
        entry.timestamp.saturating_mul(1_000_000)
    ));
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
        "{{\"key\":\"logger\",\"value\":{{\"stringValue\":\"{}\"}}}}",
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

pub fn try_http_post(endpoint: String, _payload: String, _timeout_ms: isize) -> bool {
    if endpoint.is_empty() {
        return false;
    }
    // Lightweight synchronous HTTP POST; returns true only on 2xx response.
    let rest = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"));
    let Some(rest) = rest else {
        return false;
    };
    let (host_port, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let addr = if host_port.contains(':') {
        host_port.to_string()
    } else {
        format!("{}:80", host_port)
    };
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return false;
    };
    let req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        path,
        host_port,
        _payload.len(),
        _payload
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut resp = String::new();
    let _ = stream.read_to_string(&mut resp);
    resp.starts_with("HTTP/1.1 2") || resp.starts_with("HTTP/1.0 2")
}

pub fn send_otlp_http(endpoint: String, payload: String) {
    if endpoint.is_empty() {
        return;
    }
    let _ = try_http_post(endpoint, payload, 5000);
}

pub fn severity_to_level(severity: isize) -> LogLevel {
    if severity <= 4 {
        LogLevel::trace
    } else if severity <= 8 {
        LogLevel::debug
    } else if severity <= 12 {
        LogLevel::info
    } else if severity <= 16 {
        LogLevel::warn
    } else if severity <= 20 {
        LogLevel::error
    } else {
        LogLevel::fatal
    }
}

fn clone_logger(l: &Logger) -> Logger {
    Logger {
        name: l.name.clone(),
        level: l.level,
        format: l.format,
        output: l.output,
        context: l.context.clone(),
        fields: l.fields.clone(),
        otlp_endpoint: l.otlp_endpoint.clone(),
        otlp_buffer: Vec::new(),
        buffer_lock: std::sync::Mutex::new(()),
    }
}

fn clone_entry(e: &LogEntry) -> LogEntry {
    LogEntry {
        timestamp: e.timestamp,
        level: e.level,
        message: e.message.clone(),
        logger_name: e.logger_name.clone(),
        fields: e.fields.clone(),
        context: e.context.clone(),
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
