// TCP server event loop and request framing.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

impl NoopHandler {
    pub fn handle_request(
        &self,
        data: Vec<u8>,
        _conn: Option<AuthConnection>,
    ) -> Result<Vec<u8>, String> {
        Ok(data)
    }
}

impl crate::interface::server::RequestHandler for NoopHandler {
    fn handle_request(
        &mut self,
        data: Vec<u8>,
        conn: Option<Box<dyn crate::domain::AuthConnection>>,
    ) -> Result<Vec<u8>, String> {
        NoopHandler::handle_request(self, data, conn)
    }
}

impl Server {
    pub fn set_rate_limiter(&mut self, rl: Box<crate::interface::server::RateLimiter>) {
        self.rate_limiter = Some(rl);
    }
    pub fn start(&mut self) -> Result<(), String> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let listener =
            TcpListener::bind(&addr).map_err(|e| format!("bind {} failed: {}", addr, e))?;
        self.state = ServerState::running;
        self.running_flag = 1;
        for stream in listener.incoming() {
            if self.running_flag == 0 {
                break;
            }
            if let Ok(conn) = stream {
                self.handle_connection(conn);
            }
        }
        self.state = ServerState::stopped;
        Ok(())
    }
    pub fn stop(&mut self) {
        self.running_flag = 0;
        self.state = ServerState::stopped;
        let _ = self.shutdown_chan.send(true);
        self.conn_mgr.close_all();
        self.worker_pool.shutdown();
    }
    pub fn is_running(&mut self) -> bool {
        self.running_flag != 0
    }
    pub fn get_state(&mut self) -> ServerState {
        self.state
    }
    pub fn get_metrics(&mut self) -> crate::interface::server::ConnectionMetrics {
        self.conn_mgr.get_metrics()
    }
    pub fn get_worker_pool_metrics(&mut self) -> crate::interface::server::WorkerPoolMetrics {
        self.worker_pool.get_metrics()
    }
    pub fn handle_connection_with_pool(&mut self, conn: TcpStream) {
        if !self.worker_pool.try_acquire() {
            return;
        }
        self.handle_connection(conn);
        self.worker_pool.release();
    }
    pub fn read_request_size(
        &self,
        conn: TcpStream,
        _client_addr: String,
    ) -> Result<isize, String> {
        let mut stream = conn.try_clone().map_err(|e| e.to_string())?;
        let mut size_buf = [0u8; 4];
        stream
            .read_exact(&mut size_buf)
            .map_err(|e| format!("read request size failed: {}", e))?;
        let size = i32::from_be_bytes(size_buf) as isize;
        if size < 0 || size > self.config.max_request_size {
            return Err(format!("invalid request size: {}", size));
        }
        Ok(size)
    }
    pub fn read_request_body(
        &self,
        conn: TcpStream,
        buf: Vec<u8>,
        request_size: isize,
        _client_addr: String,
    ) -> Result<(), String> {
        let mut stream = conn.try_clone().map_err(|e| e.to_string())?;
        let remaining = (request_size - buf.len() as isize).max(0) as usize;
        let mut data = vec![0u8; remaining];
        if remaining > 0 {
            stream
                .read_exact(&mut data)
                .map_err(|e| format!("read request body failed: {}", e))?;
        }
        Ok(())
    }
    pub fn parse_request_header(&self, data: Vec<u8>) -> Option<RequestHeader> {
        if data.len() < 8 {
            return None;
        }
        let mut r = crate::infra::protocol::kafka::codec::new_reader(data);
        let api_key = r.read_i16().ok()?;
        let api_version = r.read_i16().ok()?;
        let correlation_id = r.read_i32().ok()?;
        Some(RequestHeader {
            api_key,
            api_version,
            correlation_id,
        })
    }
    pub fn check_rate_limit(
        &mut self,
        _conn: TcpStream,
        client_addr: String,
        _correlation_id: i32,
        request_size: isize,
    ) -> bool {
        if let Some(rl) = self.rate_limiter.as_mut() {
            rl.allow_request_with_bytes(client_addr, request_size as i64)
        } else {
            true
        }
    }
    pub fn build_error_response(
        &self,
        _api_key: i16,
        _api_version: i16,
        correlation_id: i32,
    ) -> Vec<u8> {
        let mut out = Vec::with_capacity(6);
        out.extend_from_slice(&correlation_id.to_be_bytes());
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }
    pub fn send_ready_responses(
        &mut self,
        conn: TcpStream,
        ready: Vec<crate::interface::server::PendingRequest>,
        _client: crate::interface::server::ClientConnection,
        _api_key: i16,
        _client_addr: String,
    ) {
        let mut stream = match conn.try_clone() {
            Ok(s) => s,
            Err(_) => return,
        };
        for req in ready {
            let data = req.response_data;
            let len = (data.len() as i32).to_be_bytes();
            if stream.write_all(&len).is_err() || stream.write_all(&data).is_err() {
                break;
            }
            self.conn_mgr.metrics.total_bytes_sent += data.len() as u64;
            self.conn_mgr.metrics.total_requests += 1;
        }
        let _ = stream.flush();
    }
    pub fn handle_connection(&mut self, conn: TcpStream) {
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
                let err = self.build_error_response(0, 0, 0);
                let _ = writer.write_all(&(err.len() as i32).to_be_bytes());
                let _ = writer.write_all(&err);
                break;
            }
            let mut body = vec![0u8; size as usize];
            if reader.read_exact(&mut body).is_err() {
                break;
            }
            let header = self.parse_request_header(body.clone());
            let (api_key, api_version, correlation_id) = header
                .map(|h| (h.api_key, h.api_version, h.correlation_id))
                .unwrap_or((0, 0, 0));
            let allowed = self.check_rate_limit(
                writer
                    .try_clone()
                    .unwrap_or_else(|_| reader.try_clone().unwrap()),
                "unknown".to_string(),
                correlation_id,
                size as isize,
            );
            let response = if !allowed {
                build_throttle_response(correlation_id)
            } else {
                match self.handler.handle_request(body.clone(), None) {
                    Ok(resp) => resp,
                    Err(_) => self.build_error_response(api_key, api_version, correlation_id),
                }
            };
            self.conn_mgr.metrics.total_requests += 1;
            self.conn_mgr.metrics.total_bytes_received += body.len() as u64;
            self.conn_mgr.metrics.total_bytes_sent += response.len() as u64;
            if writer
                .write_all(&(response.len() as i32).to_be_bytes())
                .is_err()
                || writer.write_all(&response).is_err()
            {
                break;
            }
            let _ = writer.flush();
        }
    }
    pub fn cleanup_loop(&mut self) {
        self.conn_mgr.cleanup_idle();
    }
    pub fn stats_loop(&mut self) {
        let _ = self.conn_mgr.get_metrics();
    }
}

pub const initial_recv_buffer_cap: i64 = 65536;

pub const cleanup_loop_interval: i64 = 60000000000;

pub const stats_log_interval: i64 = 300000000000;

#[derive(Clone, Debug)]
pub struct ServerConfig {
    pub host: String,
    pub port: isize,
    pub broker_id: isize,
    pub cluster_id: String,
    pub max_connections: isize,
    pub max_connections_per_ip: isize,
    pub idle_timeout_ms: isize,
    pub request_timeout_ms: isize,
    pub max_request_size: isize,
    pub max_pending_requests: isize,
    pub shutdown_timeout_ms: isize,
    pub max_concurrent_handlers: isize,
    pub handler_acquire_timeout: isize,
    pub use_io_uring: bool,
    pub io_uring_queue_depth: u32,
    pub io_uring_sqpoll: bool,
    pub numa_enabled: bool,
    pub numa_bind_workers: bool,
    pub tcp_nodelay: bool,
    pub tcp_send_buf_size: isize,
    pub tcp_recv_buf_size: isize,
}

pub type AuthConnection = Box<dyn crate::domain::AuthConnection>;

pub trait RequestHandler {
    fn handle_request(
        &mut self,
        data: Vec<u8>,
        conn: Option<Box<dyn crate::domain::AuthConnection>>,
    ) -> Result<Vec<u8>, String>;
}

pub struct NoopHandler {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServerState {
    stopped,
    starting,
    running,
    stopping,
}

pub struct Server {
    pub config: ServerConfig,
    pub state: ServerState,
    pub conn_mgr: Box<crate::interface::server::ConnectionManager>,
    pub handler: Box<dyn RequestHandler>,
    pub shutdown_chan: std::sync::mpsc::Sender<bool>,
    pub state_lock: std::sync::Mutex<()>,
    pub worker_pool: Box<crate::interface::server::WorkerPool>,
    pub running_flag: i64,
    pub rate_limiter: Option<Box<crate::interface::server::RateLimiter>>,
}

pub fn new_server(config: ServerConfig, handler: Box<dyn RequestHandler>) -> Box<Server> {
    let conn_mgr = crate::interface::server::connection::new_connection_manager(config.clone());
    let worker_pool = crate::interface::server::worker_pool::new_worker_pool(
        crate::interface::server::WorkerPoolConfig {
            max_workers: config.max_concurrent_handlers.max(1),
            queue_size: config.max_pending_requests,
            acquire_timeout: config.handler_acquire_timeout,
            metrics_interval: 1000,
            numa_aware: config.numa_enabled,
            numa_bind_workers: config.numa_bind_workers,
        },
    );
    let (tx, _rx) = std::sync::mpsc::channel();
    Box::new(Server {
        config,
        state: ServerState::stopped,
        conn_mgr,
        handler,
        shutdown_chan: tx,
        state_lock: std::sync::Mutex::new(()),
        worker_pool,
        running_flag: 0,
        rate_limiter: None,
    })
}

pub fn set_tcp_nodelay(_sock: isize) {}

pub fn set_tcp_buffers(_sock: isize, _send_buf: isize, _recv_buf: isize) {}

#[derive(Clone, Debug)]
pub struct RequestHeader {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

pub fn build_throttle_response(correlation_id: i32) -> Vec<u8> {
    let mut out = Vec::with_capacity(8);
    out.extend_from_slice(&correlation_id.to_be_bytes());
    out.extend_from_slice(&1000i32.to_be_bytes());
    out
}
