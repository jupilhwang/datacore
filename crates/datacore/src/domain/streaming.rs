// DataCore Rust implementation.

impl SSEEventType {
    pub fn str(&self) -> String {
        match self {
            SSEEventType::message => "message",
            SSEEventType::heartbeat => "heartbeat",
            SSEEventType::error => "error",
            SSEEventType::close => "close",
            SSEEventType::subscribed => "subscribed",
        }
        .to_string()
    }
}

impl SSEEvent {
    pub fn encode(&self) -> String {
        let mut result = String::new();
        if !self.id.is_empty() {
            result.push_str(&format!("id: {}\n", self.id));
        }
        result.push_str(&format!("event: {}\n", self.event_type.str()));
        result.push_str(&format!("data: {}\n", self.data));
        if self.retry > 0 {
            result.push_str(&format!("retry: {}\n", self.retry));
        }
        result.push('\n');
        result
    }
}

impl WebSocketResponse {
    pub fn to_json(&self) -> String {
        let mut json = format!("{{\"type\":\"{}\"", self.response_type);
        if !self.topic.is_empty() {
            json.push_str(&format!(
                ",\"topic\":\"{}\"",
                streaming_escape_json(self.topic.clone())
            ));
        }
        if self.partition >= 0 {
            json.push_str(&format!(",\"partition\":{}", self.partition));
        }
        if self.offset > 0
            || matches!(
                self.response_type.as_str(),
                "message" | "subscribed" | "produced"
            )
        {
            json.push_str(&format!(",\"offset\":{}", self.offset));
        }
        json.push_str(&format!(",\"timestamp\":{}", self.timestamp));
        if let Some(key) = &self.key {
            json.push_str(&format!(
                ",\"key\":\"{}\"",
                streaming_escape_json(key.clone())
            ));
        }
        if !self.value.is_empty() {
            json.push_str(&format!(
                ",\"value\":\"{}\"",
                streaming_escape_json(self.value.clone())
            ));
        }
        if !self.headers.is_empty() {
            json.push_str(",\"headers\":{");
            let mut first = true;
            for (k, v) in &self.headers {
                if !first {
                    json.push(',');
                }
                json.push_str(&format!(
                    "\"{}\":\"{}\"",
                    streaming_escape_json(k.clone()),
                    streaming_escape_json(v.clone())
                ));
                first = false;
            }
            json.push('}');
        }
        if let Some(code) = &self.error_code {
            json.push_str(&format!(",\"code\":\"{}\"", code));
        }
        if let Some(msg) = &self.error_message {
            json.push_str(&format!(
                ",\"message\":\"{}\"",
                streaming_escape_json(msg.clone())
            ));
        }
        json.push('}');
        json
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SSEEventType {
    message,
    heartbeat,
    error,
    close,
    subscribed,
}

#[derive(Clone, Debug)]
pub struct SSEEvent {
    pub id: String,
    pub event_type: SSEEventType,
    pub data: String,
    pub retry: isize,
}

pub fn new_sse_message_event(topic: String, partition: i32, offset: i64, data: String) -> SSEEvent {
    SSEEvent {
        id: format!("{}:{}:{}", topic, partition, offset),
        event_type: SSEEventType::message,
        data,
        retry: 0,
    }
}

pub fn new_sse_heartbeat_event() -> SSEEvent {
    SSEEvent {
        id: "heartbeat".to_string(),
        event_type: SSEEventType::heartbeat,
        data: format!("{{\"timestamp\":{}}}", now_millis()),
        retry: 0,
    }
}

pub fn new_sse_error_event(code: String, message: String) -> SSEEvent {
    SSEEvent {
        id: "error".to_string(),
        event_type: SSEEventType::error,
        data: format!("{{\"code\":\"{}\",\"message\":\"{}\"}}", code, message),
        retry: 0,
    }
}

pub fn new_sse_close_event(reason: String) -> SSEEvent {
    SSEEvent {
        id: "close".to_string(),
        event_type: SSEEventType::close,
        data: format!("{{\"reason\":\"{}\"}}", reason),
        retry: 0,
    }
}

#[derive(Clone, Debug)]
pub struct SSEMessageData {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: String,
    pub headers: std::collections::HashMap<String, String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubscriptionOffset {
    earliest,
    latest,
    specific,
}

pub fn subscription_offset_from_str(s: String) -> SubscriptionOffset {
    match s.to_lowercase().as_str() {
        "earliest" | "beginning" | "0" => SubscriptionOffset::earliest,
        "latest" | "end" | "-1" => SubscriptionOffset::latest,
        _ => SubscriptionOffset::specific,
    }
}

#[derive(Clone, Debug)]
pub struct Subscription {
    pub id: String,
    pub topic: String,
    pub partition: Option<i32>,
    pub offset_type: SubscriptionOffset,
    pub offset: i64,
    pub group_id: Option<String>,
    pub client_id: String,
    pub created_at: i64,
    pub current_offset: i64,
    pub last_activity: i64,
}

pub fn new_subscription(
    topic: String,
    partition: Option<i32>,
    offset_type: SubscriptionOffset,
    offset: i64,
    group_id: Option<String>,
    client_id: String,
) -> Subscription {
    let now = now_millis();
    Subscription {
        id: generate_subscription_id(),
        topic,
        partition,
        offset_type,
        offset,
        group_id,
        client_id,
        created_at: now,
        current_offset: offset,
        last_activity: now,
    }
}

pub fn generate_subscription_id() -> String {
    format!("sub-{}", now_nanos())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SSEConnectionState {
    connecting,
    connected,
    paused,
    closing,
    closed,
}

#[derive(Clone, Debug)]
pub struct SSEConnection {
    pub id: String,
    pub client_ip: String,
    pub user_agent: String,
    pub created_at: i64,
    pub state: SSEConnectionState,
    pub subscriptions: Vec<Subscription>,
    pub last_event_id: String,
    pub messages_sent: i64,
    pub bytes_sent: i64,
    pub last_activity: i64,
}

pub fn new_sse_connection(client_ip: String, user_agent: String) -> SSEConnection {
    let now = now_millis();
    SSEConnection {
        id: format!("sse-{}", now_nanos()),
        client_ip,
        user_agent,
        created_at: now,
        state: SSEConnectionState::connecting,
        subscriptions: Vec::new(),
        last_event_id: String::new(),
        messages_sent: 0,
        bytes_sent: 0,
        last_activity: now,
    }
}

#[derive(Clone, Debug)]
pub struct SSEConfig {
    pub heartbeat_interval_ms: isize,
    pub connection_timeout_ms: isize,
    pub max_connections: isize,
    pub max_subscriptions: isize,
    pub buffer_size: isize,
    pub retry_interval_ms: isize,
}

pub fn default_sse_config() -> SSEConfig {
    SSEConfig {
        heartbeat_interval_ms: 30000,
        connection_timeout_ms: 300000,
        max_connections: 10000,
        max_subscriptions: 100,
        buffer_size: 1000,
        retry_interval_ms: 3000,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebSocketAction {
    subscribe,
    unsubscribe,
    produce,
    commit,
    ping,
}

pub fn websocket_action_from_str(s: String) -> Option<WebSocketAction> {
    match s.to_lowercase().as_str() {
        "subscribe" => Some(WebSocketAction::subscribe),
        "unsubscribe" => Some(WebSocketAction::unsubscribe),
        "produce" => Some(WebSocketAction::produce),
        "commit" => Some(WebSocketAction::commit),
        "ping" => Some(WebSocketAction::ping),
        _ => None,
    }
}

#[derive(Clone, Debug)]
pub struct WebSocketMessage {
    pub action: WebSocketAction,
    pub topic: String,
    pub partition: Option<i32>,
    pub offset: Option<String>,
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: std::collections::HashMap<String, String>,
    pub group_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WebSocketResponse {
    pub response_type: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub key: Option<String>,
    pub value: String,
    pub headers: std::collections::HashMap<String, String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
}

pub fn new_ws_message_response(
    topic: String,
    partition: i32,
    offset: i64,
    timestamp: i64,
    key: Option<String>,
    value: String,
    headers: std::collections::HashMap<String, String>,
) -> WebSocketResponse {
    WebSocketResponse {
        response_type: "message".to_string(),
        topic,
        partition,
        offset,
        timestamp,
        key,
        value,
        headers,
        error_code: None,
        error_message: None,
    }
}

pub fn new_ws_subscribed_response(topic: String, partition: i32, offset: i64) -> WebSocketResponse {
    WebSocketResponse {
        response_type: "subscribed".to_string(),
        topic,
        partition,
        offset,
        timestamp: now_millis(),
        key: None,
        value: String::new(),
        headers: std::collections::HashMap::new(),
        error_code: None,
        error_message: None,
    }
}

pub fn new_ws_produced_response(topic: String, partition: i32, offset: i64) -> WebSocketResponse {
    WebSocketResponse {
        response_type: "produced".to_string(),
        topic,
        partition,
        offset,
        timestamp: now_millis(),
        key: None,
        value: String::new(),
        headers: std::collections::HashMap::new(),
        error_code: None,
        error_message: None,
    }
}

pub fn new_ws_error_response(code: String, message: String) -> WebSocketResponse {
    WebSocketResponse {
        response_type: "error".to_string(),
        topic: String::new(),
        partition: 0,
        offset: 0,
        timestamp: now_millis(),
        key: None,
        value: String::new(),
        headers: std::collections::HashMap::new(),
        error_code: Some(code),
        error_message: Some(message),
    }
}

pub fn new_ws_pong_response() -> WebSocketResponse {
    WebSocketResponse {
        response_type: "pong".to_string(),
        topic: String::new(),
        partition: 0,
        offset: 0,
        timestamp: now_millis(),
        key: None,
        value: String::new(),
        headers: std::collections::HashMap::new(),
        error_code: None,
        error_message: None,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WebSocketConnectionState {
    connecting,
    open,
    closing,
    closed,
}

#[derive(Clone, Debug)]
pub struct WebSocketConnection {
    pub id: String,
    pub client_ip: String,
    pub user_agent: String,
    pub created_at: i64,
    pub state: WebSocketConnectionState,
    pub subscriptions: Vec<Subscription>,
    pub messages_sent: i64,
    pub messages_recv: i64,
    pub bytes_sent: i64,
    pub bytes_recv: i64,
    pub last_activity: i64,
    pub last_ping: i64,
    pub last_pong: i64,
}

pub fn new_ws_connection(client_ip: String, user_agent: String) -> WebSocketConnection {
    let now = now_millis();
    WebSocketConnection {
        id: format!("ws-{}", now_nanos()),
        client_ip,
        user_agent,
        created_at: now,
        state: WebSocketConnectionState::connecting,
        subscriptions: Vec::new(),
        messages_sent: 0,
        messages_recv: 0,
        bytes_sent: 0,
        bytes_recv: 0,
        last_activity: now,
        last_ping: 0,
        last_pong: 0,
    }
}

#[derive(Clone, Debug)]
pub struct WebSocketConfig {
    pub ping_interval_ms: isize,
    pub pong_timeout_ms: isize,
    pub connection_timeout_ms: isize,
    pub max_connections: isize,
    pub max_subscriptions: isize,
    pub max_message_size: isize,
}

pub fn default_ws_config() -> WebSocketConfig {
    WebSocketConfig {
        ping_interval_ms: 30000,
        pong_timeout_ms: 10000,
        connection_timeout_ms: 300000,
        max_connections: 10000,
        max_subscriptions: 100,
        max_message_size: 1048576,
    }
}

pub fn streaming_escape_json(s: String) -> String {
    let mut result = String::with_capacity(s.len() + 10);
    for c in s.chars() {
        match c {
            '"' => result.push_str("\\\""),
            '\\' => result.push_str("\\\\"),
            '\n' => result.push_str("\\n"),
            '\r' => result.push_str("\\r"),
            '\t' => result.push_str("\\t"),
            _ => result.push(c),
        }
    }
    result
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}
