// Connection manager and per-connection state.

use crate::domain::{AuthState, Principal};
use std::collections::HashMap;
use std::os::fd::AsRawFd;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl ConnectionManager {
    pub fn accept(&mut self, conn: std::net::TcpStream) -> Result<Box<ClientConnection>, String> {
        let remote = conn
            .peer_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        let ip = extract_ip(remote.clone());
        if self.connections.len() as isize >= self.config.max_connections {
            self.metrics.rejected_connections += 1;
            self.metrics.rejected_max_total += 1;
            return Err("max connections reached".to_string());
        }
        let ip_count = self.ip_counts.get(&ip).copied().unwrap_or(0);
        if self.config.max_connections_per_ip > 0 && ip_count >= self.config.max_connections_per_ip
        {
            self.metrics.rejected_connections += 1;
            self.metrics.rejected_max_per_ip += 1;
            return Err("max connections per IP reached".to_string());
        }
        let fd = conn.as_raw_fd() as isize;
        let now = now_ms();
        let client = ClientConnection {
            fd,
            remote_addr: remote,
            connected_at: now,
            last_active_at: now,
            request_count: 0,
            bytes_received: 0,
            bytes_sent: 0,
            client_id: String::new(),
            api_version: 0,
            client_sw_name: String::new(),
            client_sw_ver: String::new(),
            auth_state: AuthState::initial,
            principal: None,
            sasl_mechanism: None,
        };
        self.connections.insert(fd, Box::new(client.clone()));
        *self.ip_counts.entry(ip).or_insert(0) += 1;
        self.metrics.total_connections += 1;
        self.metrics.active_connections = self.connections.len() as isize;
        Ok(Box::new(client))
    }
    pub fn close(&mut self, fd: isize) {
        self.close_internal(fd);
    }
    pub fn close_internal(&mut self, fd: isize) {
        if let Some(conn) = self.connections.remove(&fd) {
            let ip = extract_ip(conn.remote_addr.clone());
            if let Some(c) = self.ip_counts.get_mut(&ip) {
                *c = (*c - 1).max(0);
                if *c == 0 {
                    self.ip_counts.remove(&ip);
                }
            }
        }
        self.metrics.active_connections = self.connections.len() as isize;
    }
    pub fn cleanup_idle(&mut self) -> isize {
        let now = now_ms();
        let timeout = self.config.idle_timeout_ms as i64;
        let stale: Vec<isize> = self
            .connections
            .iter()
            .filter(|(_, c)| now - c.last_active_at > timeout)
            .map(|(fd, _)| *fd)
            .collect();
        let count = stale.len() as isize;
        for fd in stale {
            self.close_internal(fd);
        }
        count
    }
    pub fn get_connection(&mut self, fd: isize) -> Option<Box<ClientConnection>> {
        self.connections.get(&fd).cloned()
    }
    pub fn update_client_info(
        &mut self,
        fd: isize,
        client_id: String,
        sw_name: String,
        sw_version: String,
    ) {
        if let Some(c) = self.connections.get_mut(&fd) {
            c.client_id = client_id;
            c.client_sw_name = sw_name;
            c.client_sw_ver = sw_version;
        }
    }
    pub fn active_count(&mut self) -> isize {
        self.connections.len() as isize
    }
    pub fn get_metrics(&mut self) -> ConnectionMetrics {
        self.metrics.active_connections = self.connections.len() as isize;
        self.metrics.clone()
    }
    pub fn get_all_connections(&mut self) -> Vec<ClientConnection> {
        let mut list: Vec<ClientConnection> =
            self.connections.values().map(|c| (**c).clone()).collect();
        list.sort_by_key(|c| c.fd);
        list
    }
    pub fn close_all(&mut self) -> isize {
        let fds: Vec<isize> = self.connections.keys().cloned().collect();
        let count = fds.len() as isize;
        for fd in fds {
            self.close_internal(fd);
        }
        count
    }
}

impl ClientConnection {
    pub fn is_authenticated(&self) -> bool {
        self.auth_state == AuthState::authenticated
    }
    pub fn set_authenticated(&mut self, principal: Principal) {
        self.auth_state = AuthState::authenticated;
        self.principal = Some(principal);
    }
    pub fn set_handshake_complete(&mut self, mechanism: String) {
        self.auth_state = AuthState::handshake_complete;
        self.sasl_mechanism = Some(mechanism);
    }
    pub fn reset_auth(&mut self) {
        self.auth_state = AuthState::initial;
        self.principal = None;
        self.sasl_mechanism = None;
    }
    pub fn get_principal(&self) -> Option<Principal> {
        self.principal.clone()
    }
    pub fn requires_auth(&self, auth_required: bool) -> bool {
        auth_required && !self.is_authenticated()
    }
}

#[derive(Clone, Debug)]
pub struct ClientConnection {
    pub fd: isize,
    pub remote_addr: String,
    pub connected_at: i64,
    pub last_active_at: i64,
    pub request_count: u64,
    pub bytes_received: u64,
    pub bytes_sent: u64,
    pub client_id: String,
    pub api_version: i16,
    pub client_sw_name: String,
    pub client_sw_ver: String,
    pub auth_state: AuthState,
    pub principal: Option<Principal>,
    pub sasl_mechanism: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct ConnectionMetrics {
    pub active_connections: isize,
    pub total_connections: u64,
    pub rejected_connections: u64,
    pub rejected_max_total: u64,
    pub rejected_max_per_ip: u64,
    pub total_bytes_received: u64,
    pub total_bytes_sent: u64,
    pub total_requests: u64,
}

pub struct ConnectionManager {
    pub connections: HashMap<isize, Box<ClientConnection>>,
    pub config: crate::interface::server::ServerConfig,
    pub ip_counts: HashMap<String, isize>,
    pub metrics: ConnectionMetrics,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_connection_manager(
    config: crate::interface::server::ServerConfig,
) -> Box<ConnectionManager> {
    Box::new(ConnectionManager {
        connections: HashMap::new(),
        config,
        ip_counts: HashMap::new(),
        metrics: ConnectionMetrics::default(),
        lock: std::sync::RwLock::new(()),
    })
}

pub fn extract_ip(addr: String) -> String {
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some((ip, _)) = rest.split_once(']') {
            return ip.to_string();
        }
    }
    addr.rsplit_once(':')
        .map(|(ip, _)| ip.to_string())
        .unwrap_or(addr)
}
