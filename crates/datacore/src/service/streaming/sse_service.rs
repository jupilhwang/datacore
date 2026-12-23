// Server-Sent Events streaming service.

use crate::domain::{
    new_sse_connection, new_sse_heartbeat_event, new_sse_message_event,
    subscription_offset_from_str, SSEConnection, SSEEvent, SSEEventType, SSEMessageData,
    Subscription, SubscriptionOffset,
};
use crate::service::port::{SSEWriterPort, StreamingStats};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl SSEService {
    pub fn register_connection(&mut self, mut conn: SSEConnection) -> Result<String, String> {
        if self.connections.len() as isize >= self.config.max_connections {
            return Err("max connections reached".to_string());
        }
        if conn.id.is_empty() {
            conn = new_sse_connection(conn.client_ip.clone(), conn.user_agent.clone());
        }
        conn.state = crate::domain::SSEConnectionState::connected;
        conn.last_activity = now_ms();
        let id = conn.id.clone();
        self.connections.insert(
            id.clone(),
            Box::new(SSEConnectionState {
                connection: conn,
                subscriptions: HashMap::new(),
                writer: None,
                last_ping: now_ms(),
            }),
        );
        self.stats.connections_created += 1;
        self.stats.active_connections = self.connections.len() as isize;
        Ok(id)
    }

    pub fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        let Some(state) = self.connections.remove(&conn_id) else {
            return Err("connection not found".to_string());
        };
        for sub in state.subscriptions.values() {
            self.remove_topic_subscription(sub.topic.clone(), conn_id.clone());
        }
        self.stats.connections_closed += 1;
        self.stats.active_connections = self.connections.len() as isize;
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(())
    }

    pub fn get_connection(&mut self, conn_id: String) -> Result<SSEConnection, String> {
        self.connections
            .get(&conn_id)
            .map(|s| s.connection.clone())
            .ok_or_else(|| "connection not found".to_string())
    }

    pub fn list_connections(&mut self) -> Vec<SSEConnection> {
        let mut list: Vec<SSEConnection> = self
            .connections
            .values()
            .map(|s| s.connection.clone())
            .collect();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    pub fn set_writer(
        &mut self,
        conn_id: String,
        writer: Box<dyn SSEWriterPort>,
    ) -> Result<(), String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        state.writer = Some(writer);
        Ok(())
    }

    pub fn subscribe(&mut self, conn_id: String, mut sub: Subscription) -> Result<(), String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        if state.subscriptions.len() as isize >= self.config.max_subscriptions {
            return Err("max subscriptions reached".to_string());
        }
        if sub.id.is_empty() {
            sub.id = crate::domain::generate_subscription_id();
        }
        let id = sub.id.clone();
        let topic = sub.topic.clone();
        state.subscriptions.insert(id, sub);
        self.add_topic_subscription(topic, conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(())
    }

    pub fn unsubscribe(
        &mut self,
        conn_id: String,
        topic: String,
        partition: Option<i32>,
    ) -> Result<(), String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        let before = state.subscriptions.len();
        state.subscriptions.retain(|_, s| {
            !(s.topic == topic && (partition.is_none() || s.partition == partition))
        });
        if state.subscriptions.len() == before {
            return Err("subscription not found".to_string());
        }
        self.remove_topic_subscription(topic, conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(())
    }

    pub fn get_subscriptions(&mut self, conn_id: String) -> Vec<Subscription> {
        self.connections
            .get(&conn_id)
            .map(|s| s.subscriptions.values().cloned().collect())
            .unwrap_or_default()
    }

    pub fn send_event(&mut self, conn_id: String, event: SSEEvent) -> Result<(), String> {
        let encoded = event.encode();
        let bytes = encoded.len() as i64;
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        let Some(writer) = state.writer.as_mut() else {
            return Err("connection writer not set".to_string());
        };
        if !writer.is_alive() {
            return Err("connection closed".to_string());
        }
        writer.write_event(event)?;
        writer.flush()?;
        state.connection.messages_sent += 1;
        state.connection.bytes_sent += bytes;
        state.connection.last_activity = now_ms();
        if state.connection.messages_sent == 1 {
            state.connection.state = crate::domain::SSEConnectionState::connected;
        }
        self.stats.messages_sent += 1;
        self.stats.bytes_sent += bytes;
        Ok(())
    }

    pub fn broadcast_event(
        &mut self,
        topic: String,
        partition: i32,
        event: SSEEvent,
    ) -> Result<(), String> {
        let conns = self.topic_subs.get(&topic).cloned().unwrap_or_default();
        for conn_id in conns {
            let matches = self
                .connections
                .get(&conn_id)
                .map(|s| {
                    s.subscriptions.values().any(|sub| {
                        sub.topic == topic
                            && (sub.partition.is_none() || sub.partition == Some(partition))
                    })
                })
                .unwrap_or(false);
            if matches {
                let _ = self.send_event(conn_id, event.clone());
            }
        }
        Ok(())
    }

    pub fn stream_messages(&mut self, conn_id: String, sub_id: String) -> Result<(), String> {
        self.poll_subscription_inner(conn_id, sub_id).map(|_| ())
    }

    fn poll_subscription_inner(
        &mut self,
        conn_id: String,
        sub_id: String,
    ) -> Result<(isize, i64), String> {
        let Some(state) = self.connections.get(&conn_id) else {
            return Err("connection not found".to_string());
        };
        let Some(mut sub) = state.subscriptions.get(&sub_id).cloned() else {
            return Err("subscription not found".to_string());
        };
        let partition = sub.partition.unwrap_or(0);
        let max_bytes = (self.config.buffer_size.max(1) as isize) * 1024;
        let fetch = self
            .storage
            .fetch(
                sub.topic.clone(),
                partition as isize,
                sub.current_offset,
                max_bytes,
            )
            .map_err(|e| e)?;
        let mut count = 0isize;
        let mut bytes = 0i64;
        for (i, record) in fetch.records.iter().enumerate() {
            let offset = fetch.first_offset + i as i64;
            let data = SSEMessageData {
                topic: sub.topic.clone(),
                partition,
                offset,
                timestamp: record.timestamp,
                key: if record.key.is_empty() {
                    None
                } else {
                    Some(String::from_utf8_lossy(&record.key).to_string())
                },
                value: String::from_utf8_lossy(&record.value).to_string(),
                headers: self.headers_to_map(record.headers.clone()),
            };
            let event = new_sse_message_event(
                sub.topic.clone(),
                partition,
                offset,
                encode_message_data(data),
            );
            let event_bytes = event.encode().len() as i64;
            self.send_event(conn_id.clone(), event)?;
            count += 1;
            bytes += event_bytes;
            sub.current_offset = offset + 1;
            sub.last_activity = now_ms();
            if let Some(state) = self.connections.get_mut(&conn_id) {
                state.subscriptions.insert(sub_id.clone(), sub.clone());
            }
        }
        Ok((count, bytes))
    }

    pub fn poll_messages(&mut self) -> Result<(), String> {
        let conn_ids: Vec<String> = self.connections.keys().cloned().collect();
        for conn_id in conn_ids {
            let sub_ids: Vec<String> = self
                .connections
                .get(&conn_id)
                .map(|s| s.subscriptions.keys().cloned().collect())
                .unwrap_or_default();
            for sub_id in sub_ids {
                let _ = self.poll_subscription_inner(conn_id.clone(), sub_id);
            }
        }
        Ok(())
    }

    pub fn poll_subscription(
        &mut self,
        conn_id: String,
        sub_id: String,
        _sub: Subscription,
    ) -> Result<(), String> {
        self.poll_subscription_inner(conn_id, sub_id).map(|_| ())
    }

    pub fn poll_messages_for_connection(
        &mut self,
        conn_id: String,
    ) -> Result<(isize, i64), String> {
        if !self.connections.contains_key(&conn_id) {
            return Err("connection not found".to_string());
        }
        let sub_ids: Vec<String> = self
            .connections
            .get(&conn_id)
            .map(|s| s.subscriptions.keys().cloned().collect())
            .unwrap_or_default();
        let mut total_count = 0isize;
        let mut total_bytes = 0i64;
        for sub_id in sub_ids {
            if let Ok((c, b)) = self.poll_subscription_inner(conn_id.clone(), sub_id) {
                total_count += c;
                total_bytes += b;
            }
        }
        Ok((total_count, total_bytes))
    }

    pub fn send_heartbeats(&mut self) {
        let now = now_ms();
        let ids: Vec<String> = self.connections.keys().cloned().collect();
        for id in ids {
            let should = self
                .connections
                .get(&id)
                .map(|s| now - s.last_ping >= self.config.heartbeat_interval_ms as i64)
                .unwrap_or(false);
            if should {
                if let Some(s) = self.connections.get_mut(&id) {
                    s.last_ping = now;
                }
                let _ = self.send_event(id, new_sse_heartbeat_event());
            }
        }
    }

    pub fn cleanup_stale_connections(&mut self) {
        let now = now_ms();
        let timeout = self.config.connection_timeout_ms as i64;
        let stale: Vec<String> = self
            .connections
            .iter()
            .filter(|(_, s)| now - s.connection.last_activity > timeout)
            .map(|(id, _)| id.clone())
            .collect();
        for id in stale {
            let _ = self.unregister_connection(id);
        }
    }

    pub fn get_stats(&mut self) -> StreamingStats {
        self.stats.active_connections = self.connections.len() as isize;
        self.stats.total_subscriptions = self.count_subscriptions();
        self.stats.clone()
    }

    pub fn add_topic_subscription(&mut self, topic: String, conn_id: String) {
        let list = self.topic_subs.entry(topic).or_default();
        if !list.contains(&conn_id) {
            list.push(conn_id);
        }
    }

    pub fn remove_topic_subscription(&mut self, topic: String, conn_id: String) {
        if let Some(list) = self.topic_subs.get_mut(&topic) {
            list.retain(|id| id != &conn_id);
            if list.is_empty() {
                self.topic_subs.remove(&topic);
            }
        }
    }

    pub fn count_subscriptions(&self) -> isize {
        self.connections
            .values()
            .map(|s| s.subscriptions.len() as isize)
            .sum()
    }

    pub fn resolve_offset(&mut self, sub: Subscription) -> Result<i64, String> {
        let partition = sub.partition.unwrap_or(0);
        if let Some(group_id) = &sub.group_id {
            if let Ok(offsets) = self.storage.fetch_offsets(
                group_id.clone(),
                vec![crate::domain::TopicPartition {
                    topic: sub.topic.clone(),
                    partition: partition as isize,
                }],
            ) {
                if let Some(o) = offsets.first() {
                    if o.offset >= 0 {
                        return Ok(o.offset);
                    }
                }
            }
        }
        let info = self
            .storage
            .get_partition_info(sub.topic.clone(), partition as isize)?;
        match sub.offset_type {
            SubscriptionOffset::earliest => Ok(info.earliest_offset),
            SubscriptionOffset::latest => Ok(info.latest_offset),
            SubscriptionOffset::specific => Ok(sub.offset.max(0)),
        }
    }

    pub fn headers_to_map(&self, headers: HashMap<String, Vec<u8>>) -> HashMap<String, String> {
        headers
            .into_iter()
            .map(|(k, v)| (k, String::from_utf8_lossy(&v).to_string()))
            .collect()
    }
}

pub struct SSEService {
    pub config: crate::domain::SSEConfig,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub connections: HashMap<String, Box<SSEConnectionState>>,
    pub topic_subs: HashMap<String, Vec<String>>,
    pub mutex: std::sync::RwLock<()>,
    pub stats: StreamingStats,
    pub running: bool,
}

pub struct SSEConnectionState {
    pub connection: SSEConnection,
    pub subscriptions: HashMap<String, Subscription>,
    pub writer: Option<Box<dyn SSEWriterPort>>,
    pub last_ping: i64,
}

pub fn new_sse_service(
    storage: Box<dyn crate::service::port::StoragePort>,
    config: crate::domain::SSEConfig,
) -> Box<SSEService> {
    Box::new(SSEService {
        config,
        storage,
        connections: HashMap::new(),
        topic_subs: HashMap::new(),
        mutex: std::sync::RwLock::new(()),
        stats: StreamingStats::default(),
        running: true,
    })
}

pub fn encode_message_data(data: SSEMessageData) -> String {
    let esc = crate::domain::streaming_escape_json;
    let mut json = format!(
        "{{\"topic\":\"{}\",\"partition\":{},\"offset\":{},\"timestamp\":{}",
        esc(data.topic),
        data.partition,
        data.offset,
        data.timestamp
    );
    if let Some(k) = &data.key {
        json.push_str(&format!(",\"key\":\"{}\"", esc(k.clone())));
    }
    json.push_str(&format!(",\"value\":\"{}\"", esc(data.value)));
    if !data.headers.is_empty() {
        json.push_str(",\"headers\":{");
        let mut first = true;
        for (k, v) in &data.headers {
            if !first {
                json.push(',');
            }
            json.push_str(&format!("\"{}\":\"{}\"", esc(k.clone()), esc(v.clone())));
            first = false;
        }
        json.push('}');
    }
    json.push('}');
    json
}

#[allow(dead_code)]
fn _use_event_type(_: SSEEventType, _: fn(String) -> SubscriptionOffset) {
    let _ = subscription_offset_from_str;
}

impl crate::service::port::SSEServicePort for SSEService {
    fn register_connection(&mut self, conn: SSEConnection) -> Result<String, String> {
        SSEService::register_connection(self, conn)
    }
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        SSEService::unregister_connection(self, conn_id)
    }
    fn subscribe(&mut self, conn_id: String, sub: Subscription) -> Result<(), String> {
        SSEService::subscribe(self, conn_id, sub)
    }
    fn set_writer(
        &mut self,
        conn_id: String,
        writer: Box<dyn crate::service::port::SSEWriterPort>,
    ) -> Result<(), String> {
        SSEService::set_writer(self, conn_id, writer)
    }
    fn get_subscriptions(&mut self, conn_id: String) -> Vec<Subscription> {
        SSEService::get_subscriptions(self, conn_id)
    }
    fn stream_messages(&mut self, conn_id: String, sub_id: String) -> Result<(), String> {
        SSEService::stream_messages(self, conn_id, sub_id)
    }
    fn poll_messages_for_connection(&mut self, _conn_id: serde_json::Value, _arg1: i64) {
        let _ = SSEService::poll_messages(self);
    }
    fn get_stats(&mut self) -> StreamingStats {
        SSEService::get_stats(self)
    }
    fn list_connections(&mut self) -> Vec<SSEConnection> {
        SSEService::list_connections(self)
    }
}
