// Distributed tracing implementation (OpenTelemetry-compatible).

impl SpanContext {
    pub fn is_valid(&self) -> bool {
        self.trace_id.len() == 32 && self.span_id.len() == 16
    }
    pub fn is_sampled(&self) -> bool {
        (self.trace_flags & 0x01) != 0
    }
}

impl Span {
    pub fn set_attribute(&mut self, attr: SpanAttribute) {
        if self.ended {
            return;
        }
        for a in &mut self.attributes {
            if a.key == attr.key {
                *a = attr;
                return;
            }
        }
        self.attributes.push(attr);
    }
    pub fn set_attributes(&mut self, attrs: Vec<SpanAttribute>) {
        for a in attrs {
            self.set_attribute(a);
        }
    }
    pub fn add_event(&mut self, name: String, attrs: Vec<SpanAttribute>) {
        if self.ended {
            return;
        }
        self.events.push(SpanEvent {
            name,
            timestamp: now_millis(),
            attributes: attrs,
        });
    }
    pub fn set_status(&mut self, status: SpanStatus, msg: String) {
        if self.ended {
            return;
        }
        self.status = status;
        self.status_msg = msg;
    }
    pub fn record_error(&mut self, err: Box<dyn std::error::Error + Send + Sync>) {
        if self.ended {
            return;
        }
        let msg = err.to_string();
        self.add_event(
            "exception".to_string(),
            vec![
                attr_string("exception.type".to_string(), "error".to_string()),
                attr_string("exception.message".to_string(), msg.clone()),
            ],
        );
        self.set_status(SpanStatus::error, msg);
    }
    pub fn end(&mut self) {
        if self.ended {
            return;
        }
        self.end_time = now_millis();
        self.ended = true;
    }
    pub fn duration(&self) -> i64 {
        if self.ended {
            self.end_time - self.start_time
        } else {
            now_millis() - self.start_time
        }
    }
}

impl Tracer {
    pub fn start_span(&mut self, name: String, opts: Vec<Box<dyn SpanOption>>) -> Box<Span> {
        let mut span_opts = SpanOptions::default();
        for opt in opts {
            opt.apply(&mut span_opts);
        }
        let ctx = if span_opts.parent_ctx.is_valid() {
            SpanContext {
                trace_id: span_opts.parent_ctx.trace_id.clone(),
                span_id: generate_span_id(),
                parent_id: span_opts.parent_ctx.span_id.clone(),
                trace_flags: span_opts.parent_ctx.trace_flags,
                trace_state: span_opts.parent_ctx.trace_state.clone(),
            }
        } else {
            let sampled = self.config.sampler.should_sample();
            SpanContext {
                trace_id: generate_trace_id(),
                span_id: generate_span_id(),
                parent_id: String::new(),
                trace_flags: if sampled { 0x01 } else { 0x00 },
                trace_state: String::new(),
            }
        };
        let start_time = if span_opts.start_time > 0 {
            span_opts.start_time
        } else {
            now_millis()
        };
        let span = Box::new(Span {
            name,
            context: ctx,
            kind: span_opts.kind,
            start_time,
            end_time: 0,
            status: SpanStatus::unset,
            status_msg: String::new(),
            attributes: span_opts.attributes,
            events: Vec::new(),
            links: span_opts.links,
            ended: false,
        });
        let _g = self.lock.lock().unwrap();
        self.spans.push(Box::new(clone_span(&span)));
        span
    }
    pub fn end_span(&mut self, span: Span) {
        let _ = span;
    }
}

impl WithParent {
    pub fn apply(&self, opts: &mut SpanOptions) {
        opts.parent_ctx = self.ctx.clone();
    }
}
impl WithKind {
    pub fn apply(&self, opts: &mut SpanOptions) {
        opts.kind = self.kind;
    }
}
impl WithAttributes {
    pub fn apply(&self, opts: &mut SpanOptions) {
        opts.attributes.extend(self.attrs.clone());
    }
}
impl WithLinks {
    pub fn apply(&self, opts: &mut SpanOptions) {
        opts.links.extend(self.links.clone());
    }
}

impl AlwaysOnSampler {
    pub fn should_sample(&self) -> bool {
        true
    }
}
impl AlwaysOffSampler {
    pub fn should_sample(&self) -> bool {
        false
    }
}
impl RatioSampler {
    pub fn should_sample(&self) -> bool {
        if self.ratio <= 0.0 {
            return false;
        }
        if self.ratio >= 1.0 {
            return true;
        }
        pseudo_random_unit() < self.ratio
    }
}

impl crate::infra::observability::tracing::SpanOption for WithParent {
    fn apply(&self, opts: &mut SpanOptions) {
        WithParent::apply(self, opts);
    }
}
impl crate::infra::observability::tracing::SpanOption for WithKind {
    fn apply(&self, opts: &mut SpanOptions) {
        WithKind::apply(self, opts);
    }
}
impl crate::infra::observability::tracing::SpanOption for WithAttributes {
    fn apply(&self, opts: &mut SpanOptions) {
        WithAttributes::apply(self, opts);
    }
}
impl crate::infra::observability::tracing::SpanOption for WithLinks {
    fn apply(&self, opts: &mut SpanOptions) {
        WithLinks::apply(self, opts);
    }
}
impl crate::infra::observability::tracing::Sampler for AlwaysOnSampler {
    fn should_sample(&mut self) -> bool {
        true
    }
}
impl crate::infra::observability::tracing::Sampler for AlwaysOffSampler {
    fn should_sample(&mut self) -> bool {
        false
    }
}
impl crate::infra::observability::tracing::Sampler for RatioSampler {
    fn should_sample(&mut self) -> bool {
        RatioSampler::should_sample(self)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanKind {
    internal,
    server,
    client,
    producer,
    consumer,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpanStatus {
    unset,
    ok,
    error,
}

#[derive(Clone)]
pub struct SpanContext {
    pub trace_id: String,
    pub span_id: String,
    pub parent_id: String,
    pub trace_flags: u8,
    pub trace_state: String,
}

impl Default for SpanContext {
    fn default() -> Self {
        Self {
            trace_id: String::new(),
            span_id: String::new(),
            parent_id: String::new(),
            trace_flags: 0,
            trace_state: String::new(),
        }
    }
}

#[derive(Clone)]
pub struct SpanAttribute {
    pub key: String,
    pub value: SpanValue,
}

#[derive(Clone)]
pub enum SpanValue {
    Bool(bool),
    F64(f64),
    I64(i64),
    String(String),
    String2(Vec<String>),
}

pub fn attr_string(key: String, value: String) -> SpanAttribute {
    SpanAttribute {
        key,
        value: SpanValue::String(value),
    }
}
pub fn attr_int(key: String, value: i64) -> SpanAttribute {
    SpanAttribute {
        key,
        value: SpanValue::I64(value),
    }
}
pub fn attr_float(key: String, value: f64) -> SpanAttribute {
    SpanAttribute {
        key,
        value: SpanValue::F64(value),
    }
}
pub fn attr_bool(key: String, value: bool) -> SpanAttribute {
    SpanAttribute {
        key,
        value: SpanValue::Bool(value),
    }
}

#[derive(Clone)]
pub struct SpanEvent {
    pub name: String,
    pub timestamp: i64,
    pub attributes: Vec<SpanAttribute>,
}

#[derive(Clone)]
pub struct SpanLink {
    pub context: SpanContext,
    pub attributes: Vec<SpanAttribute>,
}

pub struct Span {
    pub name: String,
    pub context: SpanContext,
    pub kind: SpanKind,
    pub start_time: i64,
    pub end_time: i64,
    pub status: SpanStatus,
    pub status_msg: String,
    pub attributes: Vec<SpanAttribute>,
    pub events: Vec<SpanEvent>,
    pub links: Vec<SpanLink>,
    pub ended: bool,
}

pub struct TracerConfig {
    pub service_name: String,
    pub service_version: String,
    pub environment: String,
    pub sampler: Box<dyn Sampler>,
}

pub struct Tracer {
    pub config: TracerConfig,
    pub spans: Vec<Box<Span>>,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_tracer(config: TracerConfig) -> Box<Tracer> {
    Box::new(Tracer {
        config,
        spans: Vec::new(),
        lock: std::sync::Mutex::new(()),
    })
}

pub fn new_default_tracer() -> Box<Tracer> {
    new_tracer(TracerConfig {
        service_name: "datacore".to_string(),
        service_version: "0.1.0".to_string(),
        environment: "development".to_string(),
        sampler: Box::new(AlwaysOnSampler {}),
    })
}

#[derive(Clone)]
pub struct SpanOptions {
    pub parent_ctx: SpanContext,
    pub kind: SpanKind,
    pub start_time: i64,
    pub attributes: Vec<SpanAttribute>,
    pub links: Vec<SpanLink>,
}

impl Default for SpanOptions {
    fn default() -> Self {
        Self {
            parent_ctx: SpanContext::default(),
            kind: SpanKind::internal,
            start_time: 0,
            attributes: Vec::new(),
            links: Vec::new(),
        }
    }
}

pub trait SpanOption {
    fn apply(&self, opts: &mut SpanOptions);
}

pub struct WithParent {
    pub ctx: SpanContext,
}
pub fn with_parent(ctx: SpanContext) -> Box<dyn SpanOption> {
    Box::new(WithParent { ctx })
}
pub struct WithKind {
    pub kind: SpanKind,
}
pub fn with_kind(kind: SpanKind) -> Box<dyn SpanOption> {
    Box::new(WithKind { kind })
}
pub struct WithAttributes {
    pub attrs: Vec<SpanAttribute>,
}
pub fn with_attributes(attrs: Vec<SpanAttribute>) -> Box<dyn SpanOption> {
    Box::new(WithAttributes { attrs })
}
pub struct WithLinks {
    pub links: Vec<SpanLink>,
}
pub fn with_links(links: Vec<SpanLink>) -> Box<dyn SpanOption> {
    Box::new(WithLinks { links })
}

pub trait Sampler {
    fn should_sample(&mut self) -> bool;
}

pub struct AlwaysOnSampler {}
pub struct AlwaysOffSampler {}
pub struct RatioSampler {
    pub ratio: f64,
}

pub fn new_ratio_sampler(ratio: f64) -> RatioSampler {
    RatioSampler {
        ratio: ratio.clamp(0.0, 1.0),
    }
}

static ID_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_id_bytes() -> u64 {
    let c = ID_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut x = now ^ c.wrapping_mul(0x9e3779b97f4a7c15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    x
}

pub fn generate_trace_id() -> String {
    format!("{:016x}{:016x}", next_id_bytes(), next_id_bytes())
}

pub fn generate_span_id() -> String {
    format!("{:016x}", next_id_bytes())
}

pub fn extract_context(headers: std::collections::HashMap<String, String>) -> SpanContext {
    if let Some(tp) = headers.get("traceparent") {
        let parts: Vec<&str> = tp.split('-').collect();
        if parts.len() >= 4 {
            let flags = u8::from_str_radix(parts[3], 16).unwrap_or(0);
            return SpanContext {
                trace_id: parts[1].to_string(),
                span_id: parts[2].to_string(),
                parent_id: String::new(),
                trace_flags: flags,
                trace_state: headers.get("tracestate").cloned().unwrap_or_default(),
            };
        }
    }
    SpanContext {
        trace_id: headers.get("trace_id").cloned().unwrap_or_default(),
        span_id: headers.get("span_id").cloned().unwrap_or_default(),
        parent_id: String::new(),
        trace_flags: 0,
        trace_state: String::new(),
    }
}

pub fn inject_context(ctx: SpanContext, headers: &mut std::collections::HashMap<String, String>) {
    if ctx.is_valid() {
        headers.insert(
            "traceparent".to_string(),
            format!(
                "00-{}-{}-{:02x}",
                ctx.trace_id, ctx.span_id, ctx.trace_flags
            ),
        );
        if !ctx.trace_state.is_empty() {
            headers.insert("tracestate".to_string(), ctx.trace_state);
        }
    }
}

pub fn export_span_json(span: Box<Span>, tracer: Box<Tracer>) -> String {
    let mut s = String::new();
    s.push_str(&format!(
        "{{\"name\":\"{}\",\"traceId\":\"{}\",\"spanId\":\"{}\",\"serviceName\":\"{}\",\"startTimeUnixNano\":{},\"endTimeUnixNano\":{},\"status\":{{\"code\":\"{:?}\",\"message\":\"{}\"}},\"attributes\":[",
        span.name, span.context.trace_id, span.context.span_id, tracer.config.service_name,
        span.start_time.saturating_mul(1_000_000), span.end_time.saturating_mul(1_000_000),
        span.status, crate::common::binary_utils::escape_json_string(span.status_msg.clone())
    ));
    for (i, a) in span.attributes.iter().enumerate() {
        if i > 0 {
            s.push(',');
        }
        s.push_str(&format!(
            "{{\"key\":\"{}\",\"value\":\"{}\"}}",
            crate::common::binary_utils::escape_json_string(a.key.clone()),
            format_span_value(a.value.clone())
        ));
    }
    s.push_str("]}");
    s
}

pub fn format_span_value(v: SpanValue) -> String {
    match v {
        SpanValue::Bool(b) => b.to_string(),
        SpanValue::F64(f) => f.to_string(),
        SpanValue::I64(i) => i.to_string(),
        SpanValue::String(s) => s,
        SpanValue::String2(v) => v.join(","),
    }
}

pub fn trace_operation(
    mut tracer: Tracer,
    name: String,
    op: Box<dyn Fn() -> Result<serde_json::Value, String>>,
) -> Result<serde_json::Value, String> {
    let mut span = tracer.start_span(name, Vec::new());
    match op() {
        Ok(v) => {
            span.set_status(SpanStatus::ok, String::new());
            span.end();
            Ok(v)
        }
        Err(e) => {
            span.add_event(
                "exception".to_string(),
                vec![
                    attr_string("exception.type".to_string(), "error".to_string()),
                    attr_string("exception.message".to_string(), e.clone()),
                ],
            );
            span.set_status(SpanStatus::error, e.clone());
            span.end();
            Err(e)
        }
    }
}

fn clone_span(s: &Span) -> Span {
    Span {
        name: s.name.clone(),
        context: s.context.clone(),
        kind: s.kind,
        start_time: s.start_time,
        end_time: s.end_time,
        status: s.status,
        status_msg: s.status_msg.clone(),
        attributes: s.attributes.clone(),
        events: s.events.clone(),
        links: s.links.clone(),
        ended: s.ended,
    }
}

fn pseudo_random_unit() -> f64 {
    (next_id_bytes() % 10_000) as f64 / 10_000.0
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
