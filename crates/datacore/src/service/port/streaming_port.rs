// @generated from src/service/port/streaming_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl SubscriptionFilter {
    pub fn matches(&self, record: crate::domain::Record) -> bool {
        todo!()
    }
}

pub trait StreamingPort {
    fn register_connection(&mut self, conn: crate::domain::SSEConnection) -> Result<String, String>
    where
        Self: Sized;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn get_connection(&mut self, conn_id: String) -> Result<crate::domain::SSEConnection, String>
    where
        Self: Sized;
    fn list_connections(&mut self) -> Vec<crate::domain::SSEConnection>
    where
        Self: Sized;
    fn subscribe(
        &mut self,
        conn_id: String,
        sub: crate::domain::Subscription,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn unsubscribe(
        &mut self,
        conn_id: String,
        topic: String,
        partition: Option<i32>,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn get_subscriptions(&mut self, conn_id: String) -> Vec<crate::domain::Subscription>
    where
        Self: Sized;
    fn send_event(&mut self, conn_id: String, event: crate::domain::SSEEvent) -> Result<(), String>
    where
        Self: Sized;
    fn broadcast_event(
        &mut self,
        topic: String,
        partition: i32,
        event: crate::domain::SSEEvent,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn get_stats(&mut self) -> StreamingStats
    where
        Self: Sized;
}

pub struct StreamingStats {
    pub active_connections: isize,
    pub total_subscriptions: isize,
    pub messages_sent: i64,
    pub bytes_sent: i64,
    pub connections_created: i64,
    pub connections_closed: i64,
}

pub trait SSEWriterPort {
    fn write_event(&mut self, event: crate::domain::SSEEvent) -> Result<(), String>
    where
        Self: Sized;
    fn flush(&mut self) -> Result<(), String>
    where
        Self: Sized;
    fn is_alive(&mut self) -> bool
    where
        Self: Sized;
    fn close(&mut self) -> Result<(), String>
    where
        Self: Sized;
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
    todo!()
}

pub trait GrpcServicePort {
    fn register_connection(
        &mut self,
        conn: crate::domain::GrpcConnection,
    ) -> Result<String, String>
    where
        Self: Sized;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<crate::domain::GrpcStreamResponse>, String>
    where
        Self: Sized;
    fn get_connection(&mut self, conn_id: String) -> Result<crate::domain::GrpcConnection, String>
    where
        Self: Sized;
    fn poll_and_send(&mut self)
    where
        Self: Sized;
    fn handle_stream_request(
        &mut self,
        conn_id: String,
        req: crate::domain::GrpcStreamRequest,
    ) -> crate::domain::GrpcStreamResponse
    where
        Self: Sized;
    fn get_stats(&mut self) -> GrpcServiceStats
    where
        Self: Sized;
    fn list_connections(&mut self) -> Vec<crate::domain::GrpcConnection>
    where
        Self: Sized;
}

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
    ) -> Result<String, String>
    where
        Self: Sized;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<String>, String>
    where
        Self: Sized;
    fn get_connection(
        &mut self,
        conn_id: String,
    ) -> Result<crate::domain::WebSocketConnection, String>
    where
        Self: Sized;
    fn poll_and_send(&mut self)
    where
        Self: Sized;
    fn send_message(
        &mut self,
        conn_id: String,
        response: crate::domain::WebSocketResponse,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn handle_message(
        &mut self,
        conn_id: String,
        msg: crate::domain::WebSocketMessage,
    ) -> Result<crate::domain::WebSocketResponse, String>
    where
        Self: Sized;
    fn get_stats(&mut self) -> WebSocketServiceStats
    where
        Self: Sized;
    fn list_connections(&mut self) -> Vec<crate::domain::WebSocketConnection>
    where
        Self: Sized;
}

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
    fn register_connection(&mut self, conn: crate::domain::SSEConnection) -> Result<String, String>
    where
        Self: Sized;
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn subscribe(
        &mut self,
        conn_id: String,
        sub: crate::domain::Subscription,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn set_writer(&mut self, conn_id: String, writer: Box<dyn SSEWriterPort>) -> Result<(), String>
    where
        Self: Sized;
    fn get_subscriptions(&mut self, conn_id: String) -> Vec<crate::domain::Subscription>
    where
        Self: Sized;
    fn stream_messages(&mut self, conn_id: String, sub_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn poll_messages_for_connection(&mut self, conn_id: serde_json::Value, arg1: i64)
    where
        Self: Sized;
    fn get_stats(&mut self) -> StreamingStats
    where
        Self: Sized;
    fn list_connections(&mut self) -> Vec<crate::domain::SSEConnection>
    where
        Self: Sized;
}
