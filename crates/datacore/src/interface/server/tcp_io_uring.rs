// io_uring TCP server wrapper (falls back to synchronous TCP when unavailable).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl IoUringConnInfo {
    pub fn is_authenticated(&self) -> bool {
        self.auth_state == crate::domain::AuthState::authenticated
    }
    pub fn set_authenticated(&mut self, principal: crate::domain::Principal) {
        self.auth_state = crate::domain::AuthState::authenticated;
        self.principal = Some(principal);
    }
}

impl IoUringTcpServer {
    pub fn start(&mut self) -> Result<(), String> {
        if self.config.use_io_uring && is_io_uring_available() {
            return self.start_io_uring_mode();
        }
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let listener =
            TcpListener::bind(&addr).map_err(|e| format!("bind {} failed: {}", addr, e))?;
        self.state = crate::interface::server::ServerState::running;
        self.metrics.io_uring_enabled = false;
        for stream in listener.incoming() {
            if self.state != crate::interface::server::ServerState::running {
                break;
            }
            if let Ok(conn) = stream {
                self.serve_sync_connection(conn);
            }
        }
        self.state = crate::interface::server::ServerState::stopped;
        Ok(())
    }
    fn serve_sync_connection(&mut self, conn: TcpStream) {
        let remote = conn
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        self.metrics.active_connections += 1;
        self.metrics.total_connections += 1;
        let mut reader = match conn.try_clone() {
            Ok(c) => c,
            Err(_) => return,
        };
        let mut writer = conn;
        loop {
            let mut len_buf = [0u8; 4];
            if reader.read_exact(&mut len_buf).is_err() {
                break;
            }
            let size = i32::from_be_bytes(len_buf);
            if size < 0 || size as isize > self.config.max_request_size {
                break;
            }
            let mut body = vec![0u8; size as usize];
            if reader.read_exact(&mut body).is_err() {
                break;
            }
            let response = self
                .handler
                .handle_request(body.clone(), None)
                .unwrap_or_else(|_| self.create_error_response(body.clone()));
            self.metrics.total_requests += 1;
            self.metrics.total_bytes_received += body.len() as u64;
            self.metrics.total_bytes_sent += response.len() as u64;
            if writer
                .write_all(&(response.len() as i32).to_be_bytes())
                .is_err()
                || writer.write_all(&response).is_err()
            {
                break;
            }
            let _ = writer.flush();
        }
        let _ = remote;
        self.metrics.active_connections = (self.metrics.active_connections - 1).max(0);
    }
    pub fn start_io_uring_mode(&mut self) -> Result<(), String> {
        let cfg = crate::infra::performance::engines::IoUringServerConfig {
            host: self.config.host.clone(),
            port: self.config.port,
            queue_depth: self.config.io_uring_queue_depth,
            backlog: 1024,
            max_connections: self.config.max_connections,
            recv_buffer_size: io_uring_recv_buf_size as isize,
            multi_accept: 1,
            use_sqpoll: self.config.io_uring_sqpoll,
        };
        let server = crate::infra::performance::engines::new_io_uring_server(cfg)?;
        self.uring_server = Some(server);
        self.state = crate::interface::server::ServerState::running;
        self.metrics.io_uring_enabled = true;
        Ok(())
    }
    pub fn io_uring_event_loop(&mut self) {
        if let Some(server) = self.uring_server.as_mut() {
            let _ = server.poll();
        }
    }
    pub fn handle_io_uring_accept(&mut self, client_fd: isize) {
        let now = now_ms();
        let info = IoUringConnInfo {
            fd: client_fd,
            remote_addr: String::new(),
            connected_at: now,
            last_active_at: now,
            request_count: 0,
            bytes_received: 0,
            bytes_sent: 0,
            auth_state: crate::domain::AuthState::initial,
            principal: None,
            recv_buf: Vec::new(),
            recv_offset: 0,
            expected_size: 0,
        };
        self.conn_info.insert(client_fd, Box::new(info));
        self.metrics.active_connections = self.conn_info.len() as isize;
        self.metrics.total_connections += 1;
    }
    pub fn handle_io_uring_recv(&mut self, fd: isize, data: Vec<u8>) {
        let mut bodies: Vec<Vec<u8>> = Vec::new();
        if let Some(info) = self.conn_info.get_mut(&fd) {
            info.recv_buf.extend_from_slice(&data);
            info.bytes_received += data.len() as u64;
            info.last_active_at = now_ms();
            while info.recv_buf.len() >= 4 {
                if info.expected_size == 0 {
                    let len = i32::from_be_bytes([
                        info.recv_buf[0],
                        info.recv_buf[1],
                        info.recv_buf[2],
                        info.recv_buf[3],
                    ]);
                    if len < 0 {
                        break;
                    }
                    info.expected_size = len as isize;
                    info.recv_buf.drain(0..4);
                }
                if info.recv_buf.len() < info.expected_size as usize {
                    break;
                }
                let body: Vec<u8> = info
                    .recv_buf
                    .drain(0..info.expected_size as usize)
                    .collect();
                info.expected_size = 0;
                info.request_count += 1;
                bodies.push(body);
            }
        }
        self.metrics.total_bytes_received += data.len() as u64;
        for body in bodies {
            let response = self
                .handler
                .handle_request(body.clone(), None)
                .unwrap_or_else(|_| self.create_error_response(body.clone()));
            if let Some(info) = self.conn_info.get_mut(&fd) {
                info.bytes_sent += response.len() as u64;
            }
            self.metrics.total_requests += 1;
            self.metrics.total_bytes_sent += response.len() as u64;
            if let Some(server) = self.uring_server.as_mut() {
                let _ = server.prepare_send(fd, response);
            }
        }
    }
    pub fn process_recv_buffer(
        &mut self,
        fd: isize,
        _conn: IoUringConnInfo,
        _uring: crate::infra::performance::engines::IoUringServer,
    ) {
        let data = self
            .conn_info
            .get(&fd)
            .map(|c| c.recv_buf.clone())
            .unwrap_or_default();
        if !data.is_empty() {
            self.handle_io_uring_recv(fd, data);
        }
    }
    pub fn create_error_response(&self, request_data: Vec<u8>) -> Vec<u8> {
        let correlation_id = if request_data.len() >= 8 {
            i32::from_be_bytes([
                request_data[4],
                request_data[5],
                request_data[6],
                request_data[7],
            ])
        } else {
            0
        };
        let mut out = Vec::with_capacity(6);
        out.extend_from_slice(&correlation_id.to_be_bytes());
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }
    pub fn handle_io_uring_close(&mut self, fd: isize) {
        self.conn_info.remove(&fd);
        self.metrics.active_connections = self.conn_info.len() as isize;
    }
    pub fn stop(&mut self) {
        self.state = crate::interface::server::ServerState::stopped;
        if let Some(server) = self.uring_server.as_mut() {
            server.stop();
        }
        self.conn_info.clear();
        self.metrics.active_connections = 0;
    }
    pub fn is_running(&mut self) -> bool {
        self.state == crate::interface::server::ServerState::running
    }
    pub fn get_metrics(&self) -> IoUringServerMetrics {
        self.metrics.clone()
    }
}

pub const io_uring_recv_buf_size: i64 = 65536;

pub struct IoUringTcpServer {
    pub config: crate::interface::server::ServerConfig,
    pub state: crate::interface::server::ServerState,
    pub handler: Box<dyn crate::interface::server::RequestHandler>,
    pub state_lock: std::sync::Mutex<()>,
    pub logger: Box<crate::infra::observability::Logger>,
    pub uring_server: Option<Box<crate::infra::performance::engines::IoUringServer>>,
    pub conn_info: std::collections::HashMap<isize, Box<IoUringConnInfo>>,
    pub metrics: IoUringServerMetrics,
}

pub struct IoUringConnInfo {
    pub fd: isize,
    pub remote_addr: String,
    pub connected_at: i64,
    pub last_active_at: i64,
    pub request_count: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub auth_state: crate::domain::AuthState,
    pub principal: Option<crate::domain::Principal>,
    pub recv_buf: Vec<u8>,
    pub recv_offset: isize,
    pub expected_size: isize,
}

#[derive(Clone, Debug, Default)]
pub struct IoUringServerMetrics {
    pub active_connections: isize,
    pub total_connections: u64,
    pub total_requests: u64,
    pub total_bytes_received: u64,
    pub total_bytes_sent: u64,
    pub io_uring_enabled: bool,
}

pub fn new_io_uring_tcp_server(
    config: crate::interface::server::ServerConfig,
    handler: Box<dyn crate::interface::server::RequestHandler>,
) -> Box<IoUringTcpServer> {
    Box::new(IoUringTcpServer {
        config,
        state: crate::interface::server::ServerState::stopped,
        handler,
        state_lock: std::sync::Mutex::new(()),
        logger: crate::infra::observability::new_default_logger(),
        uring_server: None,
        conn_info: std::collections::HashMap::new(),
        metrics: IoUringServerMetrics::default(),
    })
}

pub fn is_io_uring_available() -> bool {
    false
}

pub fn get_recommended_server_mode() -> String {
    "tcp".to_string()
}
