// WebSocket streaming service.

use crate::domain::{
    new_subscription, new_ws_connection, new_ws_error_response, new_ws_message_response,
    new_ws_pong_response, new_ws_produced_response, new_ws_subscribed_response,
    subscription_offset_from_str, ControlRecordType, PartitionOffset, Record, Subscription,
    SubscriptionOffset, TopicPartition, WebSocketAction, WebSocketConnection, WebSocketMessage,
    WebSocketResponse,
};
use crate::service::port::WebSocketServiceStats;
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl WebSocketService {
    pub fn register_connection(&mut self, mut conn: WebSocketConnection) -> Result<String, String> {
        if self.connections.len() as isize >= self.config.max_connections {
            return Err("max connections reached".to_string());
        }
        if conn.id.is_empty() {
            conn = new_ws_connection(conn.client_ip.clone(), conn.user_agent.clone());
        }
        conn.state = crate::domain::WebSocketConnectionState::open;
        conn.last_activity = now_ms();
        let id = conn.id.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        self.connections.insert(
            id.clone(),
            Box::new(WebSocketConnectionState {
                connection: conn,
                subscriptions: HashMap::new(),
                send_chan: tx,
                receiver: Some(rx),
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

    pub fn get_connection(&mut self, conn_id: String) -> Result<WebSocketConnection, String> {
        self.connections
            .get(&conn_id)
            .map(|s| s.connection.clone())
            .ok_or_else(|| "connection not found".to_string())
    }

    pub fn list_connections(&mut self) -> Vec<WebSocketConnection> {
        let mut list: Vec<WebSocketConnection> = self
            .connections
            .values()
            .map(|s| s.connection.clone())
            .collect();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    pub fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<String>, String> {
        self.connections
            .get(&conn_id)
            .map(|s| s.send_chan.clone())
            .ok_or_else(|| "connection not found".to_string())
    }

    pub fn handle_message(
        &mut self,
        conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        let size = msg.value.as_ref().map(|v| v.len()).unwrap_or(0) as i64;
        if let Some(state) = self.connections.get_mut(&conn_id) {
            state.connection.messages_recv += 1;
            state.connection.bytes_recv += size;
            state.connection.last_activity = now_ms();
        } else {
            return Err("connection not found".to_string());
        }
        self.stats.messages_received += 1;
        self.stats.bytes_received += size;
        match msg.action {
            WebSocketAction::subscribe => self.handle_subscribe(conn_id, msg),
            WebSocketAction::unsubscribe => self.handle_unsubscribe(conn_id, msg),
            WebSocketAction::produce => self.handle_produce(conn_id, msg),
            WebSocketAction::commit => self.handle_commit(conn_id, msg),
            WebSocketAction::ping => self.handle_ping(conn_id),
        }
    }

    pub fn handle_subscribe(
        &mut self,
        conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        if msg.topic.is_empty() {
            return Ok(new_ws_error_response(
                "invalid_topic".to_string(),
                "topic is required".to_string(),
            ));
        }
        let offset_str = msg.offset.clone().unwrap_or_else(|| "latest".to_string());
        let offset_type = subscription_offset_from_str(offset_str.clone());
        let offset = offset_str.parse::<i64>().unwrap_or(0);
        let partition = msg.partition;
        let mut sub = new_subscription(
            msg.topic.clone(),
            partition,
            offset_type,
            offset,
            msg.group_id.clone(),
            conn_id.clone(),
        );
        let resolved = self.resolve_offset_unlocked(sub.clone()).unwrap_or(offset);
        sub.current_offset = resolved;
        sub.offset = resolved;
        let sub_id = sub.id.clone();
        let topic = sub.topic.clone();
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        if state.subscriptions.len() as isize >= self.config.max_subscriptions {
            return Ok(new_ws_error_response(
                "max_subscriptions".to_string(),
                "max subscriptions reached".to_string(),
            ));
        }
        state.subscriptions.insert(sub_id, sub);
        self.add_topic_subscription(topic, conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(new_ws_subscribed_response(
            msg.topic,
            partition.unwrap_or(0),
            resolved,
        ))
    }

    pub fn handle_unsubscribe(
        &mut self,
        conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        let partition = msg.partition;
        state.subscriptions.retain(|_, s| {
            !(s.topic == msg.topic && (partition.is_none() || s.partition == partition))
        });
        self.remove_topic_subscription(msg.topic.clone(), conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(WebSocketResponse {
            response_type: "unsubscribed".to_string(),
            topic: msg.topic,
            partition: partition.unwrap_or(0),
            offset: 0,
            timestamp: now_ms(),
            key: None,
            value: String::new(),
            headers: HashMap::new(),
            error_code: None,
            error_message: None,
        })
    }

    pub fn handle_produce(
        &mut self,
        _conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        if msg.topic.is_empty() {
            return Ok(new_ws_error_response(
                "invalid_topic".to_string(),
                "topic is required".to_string(),
            ));
        }
        let partition = msg.partition.unwrap_or(0);
        let mut headers = HashMap::new();
        for (k, v) in &msg.headers {
            headers.insert(k.clone(), v.as_bytes().to_vec());
        }
        let record = Record {
            key: msg.key.clone().unwrap_or_default().into_bytes(),
            value: msg.value.clone().unwrap_or_default().into_bytes(),
            headers,
            timestamp: now_ms(),
            compression_type: 0,
            is_control_record: false,
            control_type: ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        };
        match self
            .storage
            .append(msg.topic.clone(), partition as isize, vec![record], -1)
        {
            Ok(res) => Ok(new_ws_produced_response(
                msg.topic,
                partition,
                res.base_offset,
            )),
            Err(e) => Ok(new_ws_error_response("produce_failed".to_string(), e)),
        }
    }

    pub fn handle_commit(
        &mut self,
        conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        let Some(group_id) = msg.group_id.clone() else {
            return Ok(new_ws_error_response(
                "invalid_group".to_string(),
                "group_id is required".to_string(),
            ));
        };
        let state = self
            .connections
            .get(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        let offsets: Vec<PartitionOffset> = state
            .subscriptions
            .values()
            .filter(|s| s.group_id.as_deref() == Some(group_id.as_str()))
            .filter(|s| msg.topic.is_empty() || s.topic == msg.topic)
            .map(|s| PartitionOffset {
                topic: s.topic.clone(),
                partition: s.partition.unwrap_or(0) as isize,
                offset: s.current_offset,
                leader_epoch: -1,
                metadata: String::new(),
            })
            .collect();
        match self.storage.commit_offsets(group_id, offsets) {
            Ok(()) => Ok(WebSocketResponse {
                response_type: "committed".to_string(),
                topic: msg.topic,
                partition: msg.partition.unwrap_or(0),
                offset: 0,
                timestamp: now_ms(),
                key: None,
                value: String::new(),
                headers: HashMap::new(),
                error_code: None,
                error_message: None,
            }),
            Err(e) => Ok(new_ws_error_response("commit_failed".to_string(), e)),
        }
    }

    pub fn handle_ping(&mut self, conn_id: String) -> Result<WebSocketResponse, String> {
        if let Some(state) = self.connections.get_mut(&conn_id) {
            state.connection.last_pong = now_ms();
            state.connection.last_activity = now_ms();
        }
        Ok(new_ws_pong_response())
    }

    pub fn send_message(
        &mut self,
        conn_id: String,
        response: WebSocketResponse,
    ) -> Result<(), String> {
        let json = response.to_json();
        let bytes = json.len() as i64;
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        state
            .send_chan
            .send(json)
            .map_err(|e| format!("send failed: {}", e))?;
        state.connection.messages_sent += 1;
        state.connection.bytes_sent += bytes;
        state.connection.last_activity = now_ms();
        self.stats.messages_sent += 1;
        self.stats.bytes_sent += bytes;
        Ok(())
    }

    pub fn broadcast_to_topic(
        &mut self,
        topic: String,
        partition: i32,
        response: WebSocketResponse,
    ) {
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
                let _ = self.send_message(conn_id, response.clone());
            }
        }
    }

    pub fn poll_and_send(&mut self) {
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
        let fetch = self
            .storage
            .fetch(
                sub.topic.clone(),
                partition as isize,
                sub.current_offset,
                self.config.max_message_size.max(1024) as isize,
            )
            .map_err(|e| e)?;
        let mut count = 0isize;
        let mut bytes = 0i64;
        for (i, record) in fetch.records.iter().enumerate() {
            let offset = fetch.first_offset + i as i64;
            let key = if record.key.is_empty() {
                None
            } else {
                Some(String::from_utf8_lossy(&record.key).to_string())
            };
            let response = new_ws_message_response(
                sub.topic.clone(),
                partition,
                offset,
                record.timestamp,
                key,
                String::from_utf8_lossy(&record.value).to_string(),
                self.headers_to_map(record.headers.clone()),
            );
            let size = response.to_json().len() as i64;
            self.send_message(conn_id.clone(), response)?;
            count += 1;
            bytes += size;
            sub.current_offset = offset + 1;
            sub.last_activity = now_ms();
            if let Some(state) = self.connections.get_mut(&conn_id) {
                state.subscriptions.insert(sub_id.clone(), sub.clone());
            }
        }
        Ok((count, bytes))
    }

    pub fn poll_subscription(
        &mut self,
        conn_id: String,
        sub_id: String,
        _sub: Subscription,
    ) -> Result<(), String> {
        self.poll_subscription_inner(conn_id, sub_id).map(|_| ())
    }

    pub fn send_pings(&mut self) {
        let now = now_ms();
        let ids: Vec<String> = self.connections.keys().cloned().collect();
        for id in ids {
            let should = self
                .connections
                .get(&id)
                .map(|s| now - s.last_ping >= self.config.ping_interval_ms as i64)
                .unwrap_or(false);
            if should {
                if let Some(s) = self.connections.get_mut(&id) {
                    s.last_ping = now;
                    s.connection.last_ping = now;
                }
                let ping = WebSocketResponse {
                    response_type: "ping".to_string(),
                    topic: String::new(),
                    partition: 0,
                    offset: 0,
                    timestamp: now,
                    key: None,
                    value: String::new(),
                    headers: HashMap::new(),
                    error_code: None,
                    error_message: None,
                };
                let _ = self.send_message(id, ping);
            }
        }
    }

    pub fn cleanup_stale_connections(&mut self) -> Vec<String> {
        let now = now_ms();
        let timeout = self.config.connection_timeout_ms as i64;
        let stale: Vec<String> = self
            .connections
            .iter()
            .filter(|(_, s)| now - s.connection.last_activity > timeout)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &stale {
            let _ = self.unregister_connection(id.clone());
        }
        stale
    }

    pub fn get_stats(&mut self) -> WebSocketServiceStats {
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

    pub fn resolve_offset_unlocked(&mut self, sub: Subscription) -> Result<i64, String> {
        let partition = sub.partition.unwrap_or(0);
        if let Some(group_id) = &sub.group_id {
            if let Ok(offsets) = self.storage.fetch_offsets(
                group_id.clone(),
                vec![TopicPartition {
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

pub struct WebSocketService {
    pub config: crate::domain::WebSocketConfig,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub connections: HashMap<String, Box<WebSocketConnectionState>>,
    pub topic_subs: HashMap<String, Vec<String>>,
    pub mutex: std::sync::RwLock<()>,
    pub stats: WebSocketStats,
    pub running: bool,
}

pub struct WebSocketConnectionState {
    pub connection: WebSocketConnection,
    pub subscriptions: HashMap<String, Subscription>,
    pub send_chan: std::sync::mpsc::Sender<String>,
    pub receiver: Option<std::sync::mpsc::Receiver<String>>,
    pub last_ping: i64,
}

pub type WebSocketStats = WebSocketServiceStats;

pub fn new_websocket_service(
    storage: Box<dyn crate::service::port::StoragePort>,
    config: crate::domain::WebSocketConfig,
) -> Box<WebSocketService> {
    Box::new(WebSocketService {
        config,
        storage,
        connections: HashMap::new(),
        topic_subs: HashMap::new(),
        mutex: std::sync::RwLock::new(()),
        stats: WebSocketStats::default(),
        running: true,
    })
}

impl crate::service::port::WebSocketServicePort for WebSocketService {
    fn register_connection(&mut self, conn: WebSocketConnection) -> Result<String, String> {
        WebSocketService::register_connection(self, conn)
    }
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        WebSocketService::unregister_connection(self, conn_id)
    }
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<String>, String> {
        WebSocketService::get_send_channel(self, conn_id)
    }
    fn get_connection(&mut self, conn_id: String) -> Result<WebSocketConnection, String> {
        WebSocketService::get_connection(self, conn_id)
    }
    fn poll_and_send(&mut self) {
        WebSocketService::poll_and_send(self)
    }
    fn send_message(&mut self, conn_id: String, response: WebSocketResponse) -> Result<(), String> {
        WebSocketService::send_message(self, conn_id, response)
    }
    fn handle_message(
        &mut self,
        conn_id: String,
        msg: WebSocketMessage,
    ) -> Result<WebSocketResponse, String> {
        WebSocketService::handle_message(self, conn_id, msg)
    }
    fn get_stats(&mut self) -> WebSocketServiceStats {
        WebSocketService::get_stats(self)
    }
    fn list_connections(&mut self) -> Vec<WebSocketConnection> {
        WebSocketService::list_connections(self)
    }
}
