// gRPC-style binary streaming protocol handler.

use crate::domain::{
    new_grpc_connection, GrpcAckRequest, GrpcCommitRequest, GrpcCommitResponse, GrpcConnection,
    GrpcConsumeRequest, GrpcErrorResponse, GrpcMessageResponse, GrpcPartitionOffset,
    GrpcPongResponse, GrpcProduceRequest, GrpcProduceResponse, GrpcRecord, GrpcStreamRequest,
    GrpcStreamRequestType, GrpcStreamResponse, GrpcStreamResponseType,
};
use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::service::port::GrpcServiceStats;
use std::io::{Read, Write};
use std::net::TcpStream;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl GrpcHandler {
    pub fn handle_connection(&mut self, mut conn: TcpStream, client_ip: String) {
        let connection =
            new_grpc_connection(client_ip, crate::domain::GrpcStreamType::bidirectional);
        let conn_id = match self.grpc_service.register_connection(connection) {
            Ok(id) => id,
            Err(_) => return,
        };
        loop {
            match self.read_frame(&mut conn) {
                Ok(frame) => {
                    let response = self.handle_frame(conn_id.clone(), frame);
                    let _ = self.send_response(&mut conn, response);
                }
                Err(_) => break,
            }
        }
        let _ = self.grpc_service.unregister_connection(conn_id);
    }

    pub fn receiver_loop(&mut self, conn_id: String, mut conn: TcpStream) {
        while let Ok(frame) = self.read_frame(&mut conn) {
            let response = self.handle_frame(conn_id.clone(), frame);
            if self.send_response(&mut conn, response).is_err() {
                break;
            }
        }
    }

    pub fn sender_loop(
        &mut self,
        _conn_id: String,
        _conn: TcpStream,
        _recv_chan: std::sync::mpsc::Sender<GrpcStreamResponse>,
    ) {
    }

    pub fn poll_loop(&mut self, _conn_id: String) {
        self.grpc_service.poll_and_send();
    }

    pub fn read_frame(&mut self, conn: &mut TcpStream) -> Result<GrpcFrame, String> {
        let mut header = [0u8; 5];
        conn.read_exact(&mut header)
            .map_err(|e| format!("read frame header failed: {}", e))?;
        let compressed = header[0] != 0;
        let length = u32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        let max = self.config.max_message_size.max(1) as usize;
        if length as usize > max {
            return Err("frame too large".to_string());
        }
        let mut data = vec![0u8; length as usize];
        conn.read_exact(&mut data)
            .map_err(|e| format!("read frame body failed: {}", e))?;
        Ok(GrpcFrame {
            compressed,
            length,
            data,
        })
    }

    pub fn send_frame(
        &mut self,
        conn: &mut TcpStream,
        data: Vec<u8>,
        compressed: bool,
    ) -> Result<(), String> {
        let mut frame = Vec::with_capacity(5 + data.len());
        frame.push(if compressed { 1 } else { 0 });
        frame.extend_from_slice(&(data.len() as u32).to_be_bytes());
        frame.extend_from_slice(&data);
        conn.write_all(&frame)
            .map_err(|e| format!("write frame failed: {}", e))?;
        conn.flush().map_err(|e| e.to_string())
    }

    pub fn handle_frame(&mut self, conn_id: String, frame: GrpcFrame) -> GrpcStreamResponse {
        let start = std::time::Instant::now();
        match self.parse_stream_request(frame.data) {
            Ok(req) => {
                let resp = self.grpc_service.handle_stream_request(conn_id, req);
                let success = resp.error.is_none();
                let bytes = self.encode_stream_response(resp.clone()).len() as isize;
                self.metrics.record_request(
                    "grpc".to_string(),
                    start.elapsed().as_millis() as i64,
                    success,
                    frame.length as isize,
                    bytes,
                );
                resp
            }
            Err(e) => {
                self.metrics.record_request(
                    "grpc".to_string(),
                    start.elapsed().as_millis() as i64,
                    false,
                    frame.length as isize,
                    0,
                );
                self.create_error_response(crate::domain::grpc_error_invalid_message as i32, e)
            }
        }
    }

    fn create_error_response(&self, code: i32, msg: String) -> GrpcStreamResponse {
        GrpcStreamResponse {
            response_type: GrpcStreamResponseType::error,
            produce: None,
            message: None,
            commit: None,
            error: Some(GrpcErrorResponse { code, message: msg }),
            pong: None,
        }
    }

    pub fn parse_stream_request(&self, data: Vec<u8>) -> Result<GrpcStreamRequest, String> {
        if data.is_empty() {
            return Err("empty grpc request".to_string());
        }
        let req_type = crate::domain::grpc_stream_request_type_from_int(data[0] as isize);
        let payload = data[1..].to_vec();
        match req_type {
            GrpcStreamRequestType::produce => self.parse_produce_request(payload),
            GrpcStreamRequestType::subscribe => self.parse_consume_request(payload),
            GrpcStreamRequestType::commit => self.parse_commit_request(payload),
            GrpcStreamRequestType::ack => self.parse_ack_request(payload),
            GrpcStreamRequestType::ping => Ok(GrpcStreamRequest {
                request_type: GrpcStreamRequestType::ping,
                produce: None,
                consume: None,
                commit: None,
                ack: None,
            }),
        }
    }

    pub fn parse_produce_request(&self, data: Vec<u8>) -> Result<GrpcStreamRequest, String> {
        let mut r = new_reader(data);
        let topic = r.read_string()?;
        let partition = r.read_i32()?;
        let count = r.read_i32()?.max(0);
        let mut records = Vec::new();
        for _ in 0..count {
            let key = r.read_bytes()?;
            let value = r.read_bytes()?;
            let timestamp = r.read_i64()?;
            let header_count = r.read_i32()?.max(0);
            let mut headers = std::collections::HashMap::new();
            for _ in 0..header_count {
                let hk = r.read_string()?;
                let hv = r.read_bytes()?;
                headers.insert(hk, hv);
            }
            records.push(GrpcRecord {
                key,
                value,
                headers,
                timestamp,
            });
        }
        Ok(GrpcStreamRequest {
            request_type: GrpcStreamRequestType::produce,
            produce: Some(GrpcProduceRequest {
                topic,
                partition: if partition < 0 { None } else { Some(partition) },
                records,
            }),
            consume: None,
            commit: None,
            ack: None,
        })
    }

    pub fn parse_consume_request(&self, data: Vec<u8>) -> Result<GrpcStreamRequest, String> {
        let mut r = new_reader(data);
        let topic = r.read_string()?;
        let partition = r.read_i32()?;
        let offset = r.read_i64()?;
        let max_records = r.read_i32()? as isize;
        let max_bytes = r.read_i32()? as isize;
        let group_id = {
            let s = r.read_nullable_string()?;
            if s.is_empty() {
                None
            } else {
                Some(s)
            }
        };
        Ok(GrpcStreamRequest {
            request_type: GrpcStreamRequestType::subscribe,
            produce: None,
            consume: Some(GrpcConsumeRequest {
                topic,
                partition,
                offset,
                max_records,
                max_bytes,
                group_id,
            }),
            commit: None,
            ack: None,
        })
    }

    pub fn parse_commit_request(&self, data: Vec<u8>) -> Result<GrpcStreamRequest, String> {
        let mut r = new_reader(data);
        let group_id = r.read_string()?;
        let count = r.read_i32()?.max(0);
        let mut offsets = Vec::new();
        for _ in 0..count {
            let topic = r.read_string()?;
            let partition = r.read_i32()?;
            let offset = r.read_i64()?;
            let metadata = r.read_string()?;
            offsets.push(GrpcPartitionOffset {
                topic,
                partition,
                offset,
                metadata,
            });
        }
        Ok(GrpcStreamRequest {
            request_type: GrpcStreamRequestType::commit,
            produce: None,
            consume: None,
            commit: Some(GrpcCommitRequest { group_id, offsets }),
            ack: None,
        })
    }

    pub fn parse_ack_request(&self, data: Vec<u8>) -> Result<GrpcStreamRequest, String> {
        let mut r = new_reader(data);
        let topic = r.read_string()?;
        let partition = r.read_i32()?;
        let offset = r.read_i64()?;
        Ok(GrpcStreamRequest {
            request_type: GrpcStreamRequestType::ack,
            produce: None,
            consume: None,
            commit: None,
            ack: Some(GrpcAckRequest {
                topic,
                partition,
                offset,
            }),
        })
    }

    pub fn send_response(
        &mut self,
        conn: &mut TcpStream,
        response: GrpcStreamResponse,
    ) -> Result<(), String> {
        let data = self.encode_stream_response(response);
        self.send_frame(conn, data, false)
    }

    pub fn encode_stream_response(&self, response: GrpcStreamResponse) -> Vec<u8> {
        let mut w = new_writer();
        let type_id: i8 = match response.response_type {
            GrpcStreamResponseType::produce_ack => 0,
            GrpcStreamResponseType::message => 1,
            GrpcStreamResponseType::commit_ack => 2,
            GrpcStreamResponseType::error => 3,
            GrpcStreamResponseType::pong => 4,
        };
        w.write_i8(type_id);
        match response.response_type {
            GrpcStreamResponseType::produce_ack => {
                if let Some(p) = response.produce {
                    w.write_raw(self.encode_produce_response(p));
                }
            }
            GrpcStreamResponseType::message => {
                if let Some(m) = response.message {
                    w.write_raw(self.encode_message_response(m));
                }
            }
            GrpcStreamResponseType::commit_ack => {
                if let Some(c) = response.commit {
                    w.write_raw(self.encode_commit_response(c));
                }
            }
            GrpcStreamResponseType::error => {
                if let Some(e) = response.error {
                    w.write_raw(self.encode_error_response(e.code, e.message));
                }
            }
            GrpcStreamResponseType::pong => {
                if let Some(p) = response.pong {
                    w.write_raw(self.encode_pong_response(p));
                }
            }
        }
        w.bytes()
    }

    pub fn encode_produce_response(&self, resp: GrpcProduceResponse) -> Vec<u8> {
        let mut w = new_writer();
        w.write_string(resp.topic);
        w.write_i32(resp.partition);
        w.write_i64(resp.base_offset);
        w.write_i32(resp.record_count as i32);
        w.write_i64(resp.timestamp);
        w.write_i32(resp.error_code);
        w.write_string(resp.error_msg);
        w.bytes()
    }

    pub fn encode_message_response(&self, resp: GrpcMessageResponse) -> Vec<u8> {
        let mut w = new_writer();
        w.write_string(resp.topic);
        w.write_i32(resp.partition);
        w.write_i64(resp.offset);
        w.write_i64(resp.timestamp);
        w.write_bytes(resp.key);
        w.write_bytes(resp.value);
        w.write_i32(resp.headers.len() as i32);
        for (k, v) in resp.headers {
            w.write_string(k);
            w.write_bytes(v);
        }
        w.bytes()
    }

    pub fn encode_commit_response(&self, resp: GrpcCommitResponse) -> Vec<u8> {
        let mut w = new_writer();
        w.write_i8(if resp.success { 1 } else { 0 });
        w.write_string(resp.message);
        w.bytes()
    }

    pub fn encode_error_response(&self, code: i32, message: String) -> Vec<u8> {
        let mut w = new_writer();
        w.write_i32(code);
        w.write_string(message);
        w.bytes()
    }

    pub fn encode_pong_response(&self, resp: GrpcPongResponse) -> Vec<u8> {
        let mut w = new_writer();
        w.write_i64(resp.timestamp);
        w.bytes()
    }

    pub fn send_error(&mut self, conn: &mut TcpStream, code: i32, message: String) {
        let resp = self.create_error_response(code, message);
        let _ = self.send_response(conn, resp);
    }

    pub fn get_stats(&mut self) -> GrpcServiceStats {
        self.grpc_service.get_stats()
    }

    pub fn get_connections(&mut self) -> Vec<GrpcConnection> {
        self.grpc_service.list_connections()
    }

    pub fn get_metrics_summary(&mut self) -> String {
        self.metrics.get_summary()
    }

    pub fn get_metrics(&mut self) -> Box<crate::infra::observability::ProtocolMetrics> {
        let _g = self.metrics.lock.lock().unwrap();
        Box::new(crate::infra::observability::ProtocolMetrics {
            api_requests_total: self.metrics.api_requests_total.clone(),
            api_requests_failed: self.metrics.api_requests_failed.clone(),
            api_latency_sum: self.metrics.api_latency_sum.clone(),
            api_latency_count: self.metrics.api_latency_count.clone(),
            errors_total: self.metrics.errors_total,
            bytes_received_total: self.metrics.bytes_received_total,
            bytes_sent_total: self.metrics.bytes_sent_total,
            lock: std::sync::Mutex::new(()),
        })
    }

    pub fn reset_metrics(&mut self) {
        self.metrics.reset();
    }
}

pub const default_grpc_max_bytes: i64 = 1048576;

pub const grpc_send_poll_interval: i64 = 50000000;

pub struct GrpcHandler {
    pub config: crate::domain::GrpcConfig,
    pub grpc_service: Box<dyn crate::service::port::GrpcServicePort>,
    pub storage: Box<dyn crate::service::port::StoragePort>,
    pub metrics: Box<crate::infra::observability::ProtocolMetrics>,
}

pub fn new_grpc_handler(
    grpc_service: Box<dyn crate::service::port::GrpcServicePort>,
    storage: Box<dyn crate::service::port::StoragePort>,
    config: crate::domain::GrpcConfig,
) -> Box<GrpcHandler> {
    Box::new(GrpcHandler {
        config,
        grpc_service,
        storage,
        metrics: crate::infra::observability::protocol_metrics::new_protocol_metrics(),
    })
}

pub struct GrpcFrame {
    pub compressed: bool,
    pub length: u32,
    pub data: Vec<u8>,
}

#[allow(dead_code)]
fn _use_now(_: fn() -> i64) {
    let _ = now_ms;
}
