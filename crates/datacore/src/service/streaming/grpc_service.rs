// gRPC streaming service (bidirectional produce/consume stream).

use crate::domain::{
    grpc_record_from_domain, new_grpc_consume_error, new_grpc_consume_response,
    new_grpc_produce_error, new_grpc_produce_response, ControlRecordType, GrpcAckRequest,
    GrpcCommitRequest, GrpcCommitResponse, GrpcConnection, GrpcConsumeRequest, GrpcConsumeResponse,
    GrpcErrorResponse, GrpcMessageResponse, GrpcPartitionOffset, GrpcPongResponse,
    GrpcProduceRequest, GrpcProduceResponse, GrpcRecord, GrpcStreamRequest, GrpcStreamRequestType,
    GrpcStreamResponse, GrpcStreamResponseType, PartitionOffset, Record, Subscription,
    SubscriptionOffset, TopicPartition,
};
use crate::service::port::GrpcServiceStats;
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl GrpcService {
    pub fn register_connection(&mut self, mut conn: GrpcConnection) -> Result<String, String> {
        if self.connections.len() as isize >= self.config.max_connections {
            return Err("max connections reached".to_string());
        }
        if conn.id.is_empty() {
            conn = crate::domain::new_grpc_connection(conn.client_ip.clone(), conn.stream_type);
        }
        conn.state = crate::domain::GrpcConnectionState::ready;
        conn.last_activity = now_ms();
        let id = conn.id.clone();
        let (tx, rx) = std::sync::mpsc::channel();
        self.connections.insert(
            id.clone(),
            Box::new(GrpcConnectionState {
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

    pub fn get_connection(&mut self, conn_id: String) -> Result<GrpcConnection, String> {
        self.connections
            .get(&conn_id)
            .map(|s| s.connection.clone())
            .ok_or_else(|| "connection not found".to_string())
    }

    pub fn list_connections(&mut self) -> Vec<GrpcConnection> {
        let mut list: Vec<GrpcConnection> = self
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
    ) -> Result<std::sync::mpsc::Sender<GrpcStreamResponse>, String> {
        self.connections
            .get(&conn_id)
            .map(|s| s.send_chan.clone())
            .ok_or_else(|| "connection not found".to_string())
    }

    pub fn produce(&mut self, conn_id: String, req: GrpcProduceRequest) -> GrpcProduceResponse {
        if !self.connections.contains_key(&conn_id) {
            return new_grpc_produce_error(
                req.topic,
                req.partition.unwrap_or(0),
                crate::domain::grpc_error_unknown as i32,
                "connection not found".to_string(),
            );
        }
        let topic = match self.storage.get_topic(req.topic.clone()) {
            Ok(t) => t,
            Err(e) => {
                self.stats.errors += 1;
                return new_grpc_produce_error(
                    req.topic,
                    req.partition.unwrap_or(0),
                    crate::domain::grpc_error_unknown_topic as i32,
                    e,
                );
            }
        };
        let partition = req.partition.unwrap_or(0);
        if partition < 0 || partition as isize >= topic.partition_count {
            self.stats.errors += 1;
            return new_grpc_produce_error(
                req.topic,
                partition,
                crate::domain::grpc_error_invalid_partition as i32,
                "invalid partition".to_string(),
            );
        }
        let records: Vec<Record> = req
            .records
            .into_iter()
            .map(|r| r.to_domain_record())
            .collect();
        let bytes: i64 = records
            .iter()
            .map(|r| (r.key.len() + r.value.len()) as i64)
            .sum();
        let count = records.len() as isize;
        match self
            .storage
            .append(req.topic.clone(), partition as isize, records, -1)
        {
            Ok(res) => {
                self.stats.produce_requests += 1;
                self.stats.messages_produced += count as i64;
                self.stats.bytes_produced += bytes;
                new_grpc_produce_response(req.topic, partition, res.base_offset, count)
            }
            Err(e) => {
                self.stats.errors += 1;
                new_grpc_produce_error(
                    req.topic,
                    partition,
                    crate::domain::grpc_error_unknown as i32,
                    e,
                )
            }
        }
    }

    pub fn subscribe(
        &mut self,
        conn_id: String,
        req: GrpcConsumeRequest,
    ) -> Result<GrpcConsumeResponse, String> {
        let state = self
            .connections
            .get(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        if state.subscriptions.len() as isize >= self.config.max_subscriptions() {
            return Err("max subscriptions reached".to_string());
        }
        let topic = self.storage.get_topic(req.topic.clone())?;
        let partition = req.partition;
        if partition < 0 || partition as isize >= topic.partition_count {
            return Err("invalid partition".to_string());
        }
        let offset_type = match req.offset {
            -2 => SubscriptionOffset::earliest,
            -1 => SubscriptionOffset::latest,
            _ => SubscriptionOffset::specific,
        };
        let mut sub = crate::domain::new_subscription(
            req.topic.clone(),
            Some(partition),
            offset_type,
            if req.offset >= 0 { req.offset } else { 0 },
            req.group_id.clone(),
            conn_id.clone(),
        );
        let resolved = self
            .resolve_offset_unlocked(sub.clone())
            .unwrap_or(req.offset.max(0));
        sub.current_offset = resolved;
        sub.offset = resolved;
        let sub_id = sub.id.clone();
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        state.subscriptions.insert(sub_id, sub);
        self.add_topic_subscription(req.topic.clone(), conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        let hwm = self
            .storage
            .get_partition_info(req.topic.clone(), partition as isize)
            .map(|i| i.high_watermark)
            .unwrap_or(0);
        Ok(new_grpc_consume_response(
            req.topic,
            partition,
            Vec::new(),
            hwm,
            resolved,
        ))
    }

    pub fn unsubscribe(
        &mut self,
        conn_id: String,
        topic: String,
        partition: i32,
    ) -> Result<(), String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        let before = state.subscriptions.len();
        state
            .subscriptions
            .retain(|_, s| !(s.topic == topic && s.partition.unwrap_or(0) == partition));
        if state.subscriptions.len() == before {
            return Err("subscription not found".to_string());
        }
        self.remove_topic_subscription(topic, conn_id);
        self.stats.total_subscriptions = self.count_subscriptions();
        Ok(())
    }

    pub fn fetch_messages(
        &mut self,
        conn_id: String,
        req: GrpcConsumeRequest,
    ) -> GrpcConsumeResponse {
        if !self.connections.contains_key(&conn_id) {
            return new_grpc_consume_error(
                req.topic,
                req.partition,
                crate::domain::grpc_error_unknown as i32,
                "connection not found".to_string(),
            );
        }
        let max_bytes = if req.max_bytes > 0 {
            req.max_bytes
        } else {
            self.config.max_message_size as isize
        };
        match self.storage.fetch(
            req.topic.clone(),
            req.partition as isize,
            req.offset,
            max_bytes,
        ) {
            Ok(fetch) => {
                let limit = if req.max_records > 0 {
                    req.max_records as usize
                } else {
                    fetch.records.len()
                };
                let records: Vec<GrpcRecord> = fetch
                    .records
                    .iter()
                    .take(limit)
                    .map(|r| grpc_record_from_domain(Box::new(r.clone())))
                    .collect();
                let bytes: i64 = records
                    .iter()
                    .map(|r| (r.key.len() + r.value.len()) as i64)
                    .sum();
                let next = if records.is_empty() {
                    req.offset
                } else {
                    fetch.first_offset + records.len() as i64
                };
                self.stats.consume_requests += 1;
                self.stats.messages_consumed += records.len() as i64;
                self.stats.bytes_consumed += bytes;
                new_grpc_consume_response(
                    req.topic,
                    req.partition,
                    records,
                    fetch.high_watermark,
                    next,
                )
            }
            Err(e) => {
                self.stats.errors += 1;
                new_grpc_consume_error(
                    req.topic,
                    req.partition,
                    crate::domain::grpc_error_unknown_topic as i32,
                    e,
                )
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
                self.config.max_message_size as isize,
            )
            .map_err(|e| e)?;
        let mut count = 0isize;
        let mut bytes = 0i64;
        for (i, record) in fetch.records.iter().enumerate() {
            let offset = fetch.first_offset + i as i64;
            let msg = GrpcMessageResponse {
                topic: sub.topic.clone(),
                partition,
                offset,
                timestamp: record.timestamp,
                key: record.key.clone(),
                value: record.value.clone(),
                headers: record.headers.clone(),
            };
            let resp = GrpcStreamResponse {
                response_type: GrpcStreamResponseType::message,
                produce: None,
                message: Some(msg),
                commit: None,
                error: None,
                pong: None,
            };
            let size = (record.key.len() + record.value.len()) as i64;
            self.send_response(conn_id.clone(), resp)?;
            count += 1;
            bytes += size;
            sub.current_offset = offset + 1;
            sub.last_activity = now_ms();
            if let Some(state) = self.connections.get_mut(&conn_id) {
                state.subscriptions.insert(sub_id.clone(), sub.clone());
            }
        }
        if count > 0 {
            self.stats.messages_consumed += count as i64;
            self.stats.bytes_consumed += bytes;
        }
        Ok((count, bytes))
    }

    fn send_response(&mut self, conn_id: String, resp: GrpcStreamResponse) -> Result<(), String> {
        let state = self
            .connections
            .get_mut(&conn_id)
            .ok_or_else(|| "connection not found".to_string())?;
        state
            .send_chan
            .send(resp)
            .map_err(|e| format!("send failed: {}", e))?;
        state.connection.responses_sent += 1;
        state.connection.last_activity = now_ms();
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

    pub fn handle_stream_request(
        &mut self,
        conn_id: String,
        req: GrpcStreamRequest,
    ) -> GrpcStreamResponse {
        if let Some(state) = self.connections.get_mut(&conn_id) {
            state.connection.requests_recv += 1;
            state.connection.last_activity = now_ms();
        } else {
            return self.create_error_response(
                crate::domain::grpc_error_unknown as i32,
                "connection not found".to_string(),
            );
        }
        match req.request_type {
            GrpcStreamRequestType::produce => {
                let Some(p) = req.produce else {
                    return self.create_error_response(
                        crate::domain::grpc_error_invalid_message as i32,
                        "missing produce request".to_string(),
                    );
                };
                let resp = self.produce(conn_id, p);
                let is_err = resp.error_code != 0;
                if is_err {
                    self.create_error_response(resp.error_code, resp.error_msg.clone())
                } else {
                    GrpcStreamResponse {
                        response_type: GrpcStreamResponseType::produce_ack,
                        produce: Some(resp),
                        message: None,
                        commit: None,
                        error: None,
                        pong: None,
                    }
                }
            }
            GrpcStreamRequestType::subscribe => {
                let Some(c) = req.consume else {
                    return self.create_error_response(
                        crate::domain::grpc_error_invalid_message as i32,
                        "missing consume request".to_string(),
                    );
                };
                match self.subscribe(conn_id, c) {
                    Ok(resp) => GrpcStreamResponse {
                        response_type: GrpcStreamResponseType::message,
                        produce: None,
                        message: resp.records.first().map(|_| GrpcMessageResponse {
                            topic: resp.topic.clone(),
                            partition: resp.partition,
                            offset: resp.next_offset,
                            timestamp: now_ms(),
                            key: Vec::new(),
                            value: Vec::new(),
                            headers: HashMap::new(),
                        }),
                        commit: None,
                        error: None,
                        pong: None,
                    },
                    Err(e) => self
                        .create_error_response(crate::domain::grpc_error_invalid_message as i32, e),
                }
            }
            GrpcStreamRequestType::commit => {
                let Some(c) = req.commit else {
                    return self.create_error_response(
                        crate::domain::grpc_error_invalid_message as i32,
                        "missing commit request".to_string(),
                    );
                };
                let resp = self.handle_commit(conn_id, c);
                GrpcStreamResponse {
                    response_type: GrpcStreamResponseType::commit_ack,
                    produce: None,
                    message: None,
                    commit: Some(resp),
                    error: None,
                    pong: None,
                }
            }
            GrpcStreamRequestType::ack => {
                if let Some(a) = req.ack {
                    self.handle_ack(conn_id, a);
                }
                GrpcStreamResponse {
                    response_type: GrpcStreamResponseType::pong,
                    produce: None,
                    message: None,
                    commit: None,
                    error: None,
                    pong: Some(GrpcPongResponse {
                        timestamp: now_ms(),
                    }),
                }
            }
            GrpcStreamRequestType::ping => GrpcStreamResponse {
                response_type: GrpcStreamResponseType::pong,
                produce: None,
                message: None,
                commit: None,
                error: None,
                pong: Some(GrpcPongResponse {
                    timestamp: now_ms(),
                }),
            },
        }
    }

    pub fn handle_commit(&mut self, conn_id: String, req: GrpcCommitRequest) -> GrpcCommitResponse {
        if req.group_id.is_empty() {
            return GrpcCommitResponse {
                success: false,
                message: "group_id is required".to_string(),
            };
        }
        let offsets: Vec<PartitionOffset> = req
            .offsets
            .into_iter()
            .map(|o: GrpcPartitionOffset| PartitionOffset {
                topic: o.topic,
                partition: o.partition as isize,
                offset: o.offset,
                leader_epoch: -1,
                metadata: o.metadata,
            })
            .collect();
        let _ = conn_id;
        match self.storage.commit_offsets(req.group_id, offsets) {
            Ok(()) => GrpcCommitResponse {
                success: true,
                message: "committed".to_string(),
            },
            Err(e) => GrpcCommitResponse {
                success: false,
                message: e,
            },
        }
    }

    pub fn handle_ack(&mut self, conn_id: String, req: GrpcAckRequest) {
        if let Some(state) = self.connections.get_mut(&conn_id) {
            for sub in state.subscriptions.values_mut() {
                if sub.topic == req.topic && sub.partition.unwrap_or(0) == req.partition {
                    sub.current_offset = req.offset + 1;
                    sub.last_activity = now_ms();
                }
            }
        }
    }

    pub fn create_error_response(&self, code: i32, msg: String) -> GrpcStreamResponse {
        GrpcStreamResponse {
            response_type: GrpcStreamResponseType::error,
            produce: None,
            message: None,
            commit: None,
            error: Some(GrpcErrorResponse { code, message: msg }),
            pong: None,
        }
    }

    pub fn send_keepalives(&mut self) {
        let ids: Vec<String> = self.connections.keys().cloned().collect();
        let now = now_ms();
        for id in ids {
            let should = self
                .connections
                .get(&id)
                .map(|s| now - s.last_ping >= self.config.keepalive_time_ms as i64)
                .unwrap_or(false);
            if should {
                if let Some(s) = self.connections.get_mut(&id) {
                    s.last_ping = now;
                }
                let resp = GrpcStreamResponse {
                    response_type: GrpcStreamResponseType::pong,
                    produce: None,
                    message: None,
                    commit: None,
                    error: None,
                    pong: Some(GrpcPongResponse { timestamp: now }),
                };
                let _ = self.send_response(id, resp);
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

    pub fn get_stats(&mut self) -> GrpcServiceStats {
        self.stats.active_connections = self.connections.len() as isize;
        self.stats.total_subscriptions = self.count_subscriptions();
        GrpcServiceStats {
            active_connections: self.stats.active_connections,
            total_subscriptions: self.stats.total_subscriptions,
            produce_requests: self.stats.produce_requests,
            consume_requests: self.stats.consume_requests,
            messages_produced: self.stats.messages_produced,
            messages_consumed: self.stats.messages_consumed,
            bytes_produced: self.stats.bytes_produced,
            bytes_consumed: self.stats.bytes_consumed,
            connections_created: self.stats.connections_created,
            connections_closed: self.stats.connections_closed,
            errors: self.stats.errors,
        }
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
}

pub struct GrpcService {
    pub config: crate::domain::GrpcConfig,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub connections: HashMap<String, Box<GrpcConnectionState>>,
    pub topic_subs: HashMap<String, Vec<String>>,
    pub mutex: std::sync::RwLock<()>,
    pub stats: GrpcStats,
    pub running: bool,
}

pub struct GrpcConnectionState {
    pub connection: GrpcConnection,
    pub subscriptions: HashMap<String, Subscription>,
    pub send_chan: std::sync::mpsc::Sender<GrpcStreamResponse>,
    pub receiver: Option<std::sync::mpsc::Receiver<GrpcStreamResponse>>,
    pub last_ping: i64,
}

pub struct GrpcStats {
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

pub fn new_grpc_service(
    storage: Box<dyn crate::service::port::StoragePort>,
    config: crate::domain::GrpcConfig,
) -> Box<GrpcService> {
    Box::new(GrpcService {
        config,
        storage,
        connections: HashMap::new(),
        topic_subs: HashMap::new(),
        mutex: std::sync::RwLock::new(()),
        stats: GrpcStats {
            active_connections: 0,
            total_subscriptions: 0,
            produce_requests: 0,
            consume_requests: 0,
            messages_produced: 0,
            messages_consumed: 0,
            bytes_produced: 0,
            bytes_consumed: 0,
            connections_created: 0,
            connections_closed: 0,
            errors: 0,
        },
        running: true,
    })
}

trait GrpcConfigExt {
    fn max_subscriptions(&self) -> isize;
}

impl GrpcConfigExt for crate::domain::GrpcConfig {
    fn max_subscriptions(&self) -> isize {
        100
    }
}

impl crate::service::port::GrpcServicePort for GrpcService {
    fn register_connection(&mut self, conn: GrpcConnection) -> Result<String, String> {
        GrpcService::register_connection(self, conn)
    }
    fn unregister_connection(&mut self, conn_id: String) -> Result<(), String> {
        GrpcService::unregister_connection(self, conn_id)
    }
    fn get_send_channel(
        &mut self,
        conn_id: String,
    ) -> Result<std::sync::mpsc::Sender<GrpcStreamResponse>, String> {
        GrpcService::get_send_channel(self, conn_id)
    }
    fn get_connection(&mut self, conn_id: String) -> Result<GrpcConnection, String> {
        GrpcService::get_connection(self, conn_id)
    }
    fn poll_and_send(&mut self) {
        GrpcService::poll_and_send(self)
    }
    fn handle_stream_request(
        &mut self,
        conn_id: String,
        req: GrpcStreamRequest,
    ) -> GrpcStreamResponse {
        GrpcService::handle_stream_request(self, conn_id, req)
    }
    fn get_stats(&mut self) -> GrpcServiceStats {
        GrpcService::get_stats(self)
    }
    fn list_connections(&mut self) -> Vec<GrpcConnection> {
        GrpcService::list_connections(self)
    }
}
