// Replication TCP connection pool.

use std::collections::HashMap;
use std::net::TcpStream;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl ConnectionPool {
    pub fn acquire(&mut self, addr: String) -> Result<Box<PooledConnection>, String> {
        if self.closed {
            return Err("connection pool is closed".to_string());
        }
        let now = now_ms();
        if let Some(list) = self.connections.get_mut(&addr) {
            if let Some(pos) = list.iter().position(|c| !c.in_use) {
                let mut pc = list.remove(pos);
                pc.in_use = true;
                pc.last_used_at = now;
                return Ok(pc);
            }
        }
        let conn =
            TcpStream::connect(&addr).map_err(|e| format!("connect {} failed: {}", addr, e))?;
        let _ = conn.set_nodelay(true);
        Ok(Box::new(PooledConnection {
            conn,
            addr,
            created_at: now,
            last_used_at: now,
            in_use: true,
        }))
    }

    pub fn remove_connection(&mut self, pc: Box<PooledConnection>) {
        if let Some(list) = self.connections.get_mut(&pc.addr) {
            list.retain(|c| c.created_at != pc.created_at || c.last_used_at != pc.last_used_at);
        }
    }

    pub fn release(&mut self, mut pc: PooledConnection) {
        if self.closed {
            return;
        }
        pc.in_use = false;
        pc.last_used_at = now_ms();
        let list = self.connections.entry(pc.addr.clone()).or_default();
        if list.len() < self.max_per_host.max(1) as usize {
            list.push(Box::new(pc));
        }
    }

    pub fn close_all(&mut self) {
        self.connections.clear();
        self.closed = true;
    }

    pub fn cleanup_idle(&mut self) -> isize {
        let now = now_ms();
        let mut removed = 0isize;
        for list in self.connections.values_mut() {
            let before = list.len();
            list.retain(|c| c.in_use || now - c.last_used_at <= self.max_idle_time_ms);
            removed += (before - list.len()) as isize;
        }
        self.connections.retain(|_, v| !v.is_empty());
        removed
    }

    pub fn pool_size(&mut self) -> isize {
        self.connections.values().map(|v| v.len() as isize).sum()
    }
}

pub struct PooledConnection {
    pub conn: TcpStream,
    pub addr: String,
    pub created_at: i64,
    pub last_used_at: i64,
    pub in_use: bool,
}

pub struct ConnectionPool {
    pub connections: HashMap<String, Vec<Box<PooledConnection>>>,
    pub mtx: std::sync::Mutex<()>,
    pub closed: bool,
    pub max_per_host: isize,
    pub max_idle_time_ms: i64,
}
