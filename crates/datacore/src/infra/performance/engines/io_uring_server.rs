// io_uring-style server with portable fallback state.

use crate::infra::performance::engines::{
    close_socket, create_listen_socket, new_io_uring, IoUring, IoUringConfig,
};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl IoUringServer {
    pub fn start(&mut self) -> Result<(), String> {
        if self.running {
            return Ok(());
        }
        self.running = true;
        self.prepare_accept();
        Ok(())
    }
    pub fn stop(&mut self) {
        self.running = false;
        if self.listen_fd >= 0 {
            close_socket(self.listen_fd);
            self.listen_fd = -1;
        }
        self.connections.clear();
    }
    pub fn poll(&mut self) -> Result<Vec<IoUringEvent>, String> {
        self.wait()
    }
    pub fn wait(&mut self) -> Result<Vec<IoUringEvent>, String> {
        let results = self
            .ring
            .wait_batch(self.ring.cq_tail.wrapping_sub(self.ring.cq_head) as isize)?;
        let mut events = Vec::new();
        for r in results {
            let (event_type, fd) = decode_user_data(r.user_data);
            match event_type {
                IoUringEventType::accept => events.push(self.handle_accept_completion(r.result)),
                IoUringEventType::recv => events.push(self.handle_recv_completion(fd, r.result)),
                IoUringEventType::send => events.push(self.handle_send_completion(fd, r.result)),
                IoUringEventType::close => events.push(IoUringEvent {
                    event_type: IoUringEventType::close,
                    fd,
                    result: r.result,
                    data: Vec::new(),
                }),
            }
        }
        Ok(events)
    }
    pub fn prepare_recv(&mut self, fd: isize) -> bool {
        let size = self.config.recv_buffer_size.max(1) as usize;
        self.ring.prep_recv(
            fd,
            vec![0u8; size],
            0,
            encode_user_data(IoUringEventType::recv, fd),
        )
    }
    pub fn prepare_send(&mut self, fd: isize, data: Vec<u8>) -> bool {
        self.ring
            .prep_send(fd, data, 0, encode_user_data(IoUringEventType::send, fd))
    }
    pub fn close_connection(&mut self, fd: isize) {
        self.connections.remove(&fd);
        self.stats.active_conns = self.connections.len() as isize;
    }
    pub fn submit(&mut self) -> Result<isize, String> {
        self.ring.submit(0)
    }
    pub fn get_stats(&self) -> IoUringServerStats {
        IoUringServerStats {
            total_accepts: self.stats.total_accepts,
            total_connections: self.stats.total_connections,
            active_conns: self.stats.active_conns,
            total_recv_bytes: self.stats.total_recv_bytes,
            total_send_bytes: self.stats.total_send_bytes,
            total_recv_ops: self.stats.total_recv_ops,
            total_send_ops: self.stats.total_send_ops,
        }
    }
    pub fn is_running(&self) -> bool {
        self.running
    }
    pub fn prepare_accept(&mut self) {
        if self.listen_fd >= 0 {
            self.ring.prep_accept(
                self.listen_fd,
                encode_user_data(IoUringEventType::accept, self.listen_fd),
            );
        }
    }
    pub fn handle_accept_completion(&mut self, result: i32) -> IoUringEvent {
        if result >= 0 {
            let fd = result as isize;
            let now = now_ms();
            self.connections.insert(
                fd,
                Box::new(IoUringConnection {
                    fd,
                    recv_buf: Vec::new(),
                    send_buf: Vec::new(),
                    connected_at: now,
                    last_active_at: now,
                    bytes_received: 0,
                    bytes_sent: 0,
                    recv_pending: false,
                    send_pending: false,
                }),
            );
            self.stats.total_accepts += 1;
            self.stats.total_connections += 1;
            self.stats.active_conns = self.connections.len() as isize;
        }
        IoUringEvent {
            event_type: IoUringEventType::accept,
            fd: result as isize,
            result,
            data: Vec::new(),
        }
    }
    pub fn handle_recv_completion(&mut self, fd: isize, result: i32) -> IoUringEvent {
        let mut data = Vec::new();
        if result > 0 {
            data = vec![0u8; result as usize];
            self.stats.total_recv_bytes += result as u64;
            self.stats.total_recv_ops += 1;
            if let Some(conn) = self.connections.get_mut(&fd) {
                conn.bytes_received += result as u64;
                conn.last_active_at = now_ms();
                conn.recv_pending = false;
            }
        }
        IoUringEvent {
            event_type: IoUringEventType::recv,
            fd,
            result,
            data,
        }
    }
    pub fn handle_send_completion(&mut self, fd: isize, result: i32) -> IoUringEvent {
        if result > 0 {
            self.stats.total_send_bytes += result as u64;
            self.stats.total_send_ops += 1;
            if let Some(conn) = self.connections.get_mut(&fd) {
                conn.bytes_sent += result as u64;
                conn.last_active_at = now_ms();
                conn.send_pending = false;
            }
        }
        IoUringEvent {
            event_type: IoUringEventType::send,
            fd,
            result,
            data: Vec::new(),
        }
    }
}

pub struct IoUringServerConfig {
    pub host: String,
    pub port: isize,
    pub queue_depth: u32,
    pub backlog: isize,
    pub max_connections: isize,
    pub recv_buffer_size: isize,
    pub multi_accept: isize,
    pub use_sqpoll: bool,
}

pub struct IoUringServer {
    pub config: IoUringServerConfig,
    pub ring: IoUring,
    pub listen_fd: isize,
    pub running: bool,
    pub connections: std::collections::HashMap<isize, Box<IoUringConnection>>,
    pub stats: IoUringServerStats,
}

pub struct IoUringConnection {
    pub fd: isize,
    pub recv_buf: Vec<u8>,
    pub send_buf: Vec<u8>,
    pub connected_at: i64,
    pub last_active_at: i64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub recv_pending: bool,
    pub send_pending: bool,
}

#[derive(Clone, Debug, Default)]
pub struct IoUringServerStats {
    pub total_accepts: u64,
    pub total_connections: u64,
    pub active_conns: isize,
    pub total_recv_bytes: u64,
    pub total_send_bytes: u64,
    pub total_recv_ops: u64,
    pub total_send_ops: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoUringEventType {
    accept,
    recv,
    send,
    close,
}

pub struct IoUringEvent {
    pub event_type: IoUringEventType,
    pub fd: isize,
    pub result: i32,
    pub data: Vec<u8>,
}

pub const event_type_shift: i64 = 56;
pub const fd_mask: i64 = 72057594037927935;

pub fn encode_user_data(event_type: IoUringEventType, fd: isize) -> u64 {
    let type_id: u64 = match event_type {
        IoUringEventType::accept => 1,
        IoUringEventType::recv => 2,
        IoUringEventType::send => 3,
        IoUringEventType::close => 4,
    };
    (type_id << event_type_shift) | ((fd as u64) & (fd_mask as u64))
}

pub fn decode_user_data(user_data: u64) -> (IoUringEventType, isize) {
    let type_id = (user_data >> event_type_shift) & 0xff;
    let fd = (user_data & (fd_mask as u64)) as isize;
    let event_type = match type_id {
        1 => IoUringEventType::accept,
        2 => IoUringEventType::recv,
        3 => IoUringEventType::send,
        _ => IoUringEventType::close,
    };
    (event_type, fd)
}

pub fn new_io_uring_server(config: IoUringServerConfig) -> Result<Box<IoUringServer>, String> {
    let listen_fd = create_listen_socket(config.host.clone(), config.port, config.backlog)?;
    let ring = new_io_uring(IoUringConfig {
        queue_depth: config.queue_depth,
        flags: 0,
        sq_thread_cpu: 0,
        sq_thread_idle: 0,
    })?;
    Ok(Box::new(IoUringServer {
        config,
        ring,
        listen_fd,
        running: false,
        connections: std::collections::HashMap::new(),
        stats: IoUringServerStats::default(),
    }))
}

pub struct IoUringServerFallback {
    pub available: bool,
}

pub fn new_io_uring_server_fallback() -> IoUringServerFallback {
    IoUringServerFallback { available: false }
}

pub fn is_io_uring_server_available() -> bool {
    false
}
