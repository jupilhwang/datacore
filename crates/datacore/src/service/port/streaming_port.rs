// DataCore Rust implementation.

impl SubscriptionFilter {
    pub fn matches(&self, record: crate::domain::Record) -> bool {
        if let Some(pattern) = &self.key_pattern {
            let key = String::from_utf8_lossy(&record.key);
            if !key.contains(pattern.as_str()) {
                return false;
            }
        }
        for (k, v) in &self.header_filters {
            match record.headers.get(k) {
                Some(val) if String::from_utf8_lossy(val) == *v => {}
                _ => return false,
            }
        }
        if let Some(needle) = &self.value_contains {
            let val = String::from_utf8_lossy(&record.value);
            if !val.contains(needle.as_str()) {
                return false;
            }
        }
        true
    }
}

pub trait StreamingPort {
    fn register_connection(&mut self, conn: crate::domain::SSEConnection)
        -> Result<String, String>;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>;
    fn get_connection(&mut self, conn_id: String) -> Result<crate::domain::SSEConnection, String>;
    fn list_connections(&mut self) -> Vec<crate::domain::SSEConnection>;
    fn subscribe(
        &mut self,
        conn_id: String,
        sub: crate::domain::Subscription,
    ) -> Result<(), String>;
    fn unsubscribe(
        &mut self,
        conn_id: String,
        topic: String,
        partition: Option<i32>,
    ) -> Result<(), String>;
    fn get_subscriptions(&mut self, conn_id: String) -> Vec<crate::domain::Subscription>;
    fn send_event(&mut self, conn_id: String, event: crate::domain::SSEEvent)
        -> Result<(), String>;
    fn broadcast_event(
        &mut self,
        topic: String,
        partition: i32,
        event: crate::domain::SSEEvent,
    ) -> Result<(), String>;
    fn get_stats(&mut self) -> StreamingStats;
}

#[derive(Clone, Debug, Default)]
pub struct StreamingStats {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub messages_sent: i64,
    pub bytes_sent: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
}

pub trait SSEWriterPort {
    fn write_event(&mut self, event: crate::domain::SSEEvent) -> Result<(), String>;
    fn flush(&mut self) -> Result<(), String>;
    fn is_alive(&mut self) -> bool;
    fn close(&mut self) -> Result<(), String>;
}

pub struct SubscriptionFilter {
    pub key_pattern: Option<String>,
    pub header_filters: std::collections::HashMap<String, String>,
    pub value_contains: Option<String>,
}

pub enum StreamingError {
    connection_not_found,
    subscription_not_found,
    max_connections_reached,
    max_subscriptions_reached,
    topic_not_found,
    partition_not_found,
    invalid_offset,
    connection_closed,
    write_failed,
}

pub fn streaming_error_message(err: StreamingError) -> String {
    match err {
        StreamingError::connection_not_found => "connection not found",
        StreamingError::subscription_not_found => "subscription not found",
        StreamingError::max_connections_reached => "max connections reached",
        StreamingError::max_subscriptions_reached => "max subscriptions reached",
        StreamingError::topic_not_found => "topic not found",
        StreamingError::partition_not_found => "partition not found",
        StreamingError::invalid_offset => "invalid offset",
        StreamingError::connection_closed => "connection closed",
        StreamingError::write_failed => "write failed",
    }
    .to_string()
}

pub trait GrpcServicePort {
    fn register_connection(
        &mut self,
        conn: crate::domain::GrpcConnection,
    ) -> Result<String, String>;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>;
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<crate::domain::GrpcStreamResponse>, String>;
    fn get_connection(&mut self, conn_id: String) -> Result<crate::domain::GrpcConnection, String>;
    fn poll_and_send(&mut self);
    fn handle_stream_request(
        &mut self,
        conn_id: String,
        req: crate::domain::GrpcStreamRequest,
    ) -> crate::domain::GrpcStreamResponse;
    fn get_stats(&mut self) -> GrpcServiceStats;
    fn list_connections(&mut self) -> Vec<crate::domain::GrpcConnection>;
}

#[derive(Clone, Debug, Default)]
pub struct GrpcServiceStats {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub produce_requests: i64,
    pub consume_requests: i64,
    pub messages_produced: i64,
    pub messages_consumed: i64,
    pub bytes_produced: i64,
    pub bytes_consumed: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
    pub errors: i64,
}

pub trait WebSocketServicePort {
    fn register_connection(
        &mut self,
        conn: crate::domain::WebSocketConnection,
    ) -> Result<String, String>;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>;
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<String>, String>;
    fn get_connection(
        &mut self,
        conn_id: String,
    ) -> Result<crate::domain::WebSocketConnection, String>;
    fn poll_and_send(&mut self);
    fn send_message(
        &mut self,
        conn_id: String,
        response: crate::domain::WebSocketResponse,
    ) -> Result<(), String>;
    fn handle_message(
        &mut self,
        conn_id: String,
        msg: crate::domain::WebSocketMessage,
    ) -> Result<crate::domain::WebSocketResponse, String>;
    fn get_stats(&mut self) -> WebSocketServiceStats;
    fn list_connections(&mut self) -> Vec<crate::domain::WebSocketConnection>;
}

#[derive(Clone, Debug, Default)]
pub struct WebSocketServiceStats {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub messages_sent: i64,
    pub messages_received: i64,
    pub bytes_sent: i64,
    pub bytes_received: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
}

pub trait SSEServicePort {
    fn register_connection(&mut self, conn: crate::domain::SSEConnection)
        -> Result<String, String>;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>;
    fn subscribe(
        &mut self,
        conn_id: String,
        sub: crate::domain::Subscription,
    ) -> Result<(), String>;
    fn set_writer(&mut self, conn_id: String, writer: Box<dyn SSEWriterPort>)
        -> Result<(), String>;
    fn get_subscriptions(&mut self, conn_id: String) -> Vec<crate::domain::Subscription>;
    fn stream_messages(&mut self, conn_id: String, sub_id: String) -> Result<(), String>;
    fn poll_messages_for_connection(&mut self, conn_id: serde_json::Value, arg1: i64);
    fn get_stats(&mut self) -> StreamingStats;
    fn list_connections(&mut self) -> Vec<crate::domain::SSEConnection>;
}
