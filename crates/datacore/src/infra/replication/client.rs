// Replication TCP client with retries and pooling.

use crate::domain::ReplicationMessage;
use std::net::TcpStream;
use std::time::Duration;

impl Client {
    pub fn send(
        &mut self,
        broker_address: String,
        msg: ReplicationMessage,
    ) -> Result<ReplicationMessage, String> {
        self.send_pooled(broker_address, msg)
    }

    pub fn send_direct(
        &mut self,
        broker_address: String,
        msg: ReplicationMessage,
    ) -> Result<ReplicationMessage, String> {
        let conn = TcpStream::connect(&broker_address)
            .map_err(|e| format!("connect {} failed: {}", broker_address, e))?;
        let timeout = if self.timeout_ms > 0 {
            self.timeout_ms as u64
        } else {
            5000
        };
        let _ = conn.set_read_timeout(Some(Duration::from_millis(timeout)));
        let _ = conn.set_write_timeout(Some(Duration::from_millis(timeout)));
        let write_conn = conn.try_clone().map_err(|e| e.to_string())?;
        self.binary_protocol.write_message(write_conn, msg)?;
        self.binary_protocol.read_message(conn, timeout as i64)
    }

    pub fn send_pooled(
        &mut self,
        broker_address: String,
        msg: ReplicationMessage,
    ) -> Result<ReplicationMessage, String> {
        let pc = self.pool.acquire(broker_address)?;
        let timeout = if self.timeout_ms > 0 {
            self.timeout_ms as u64
        } else {
            5000
        };
        let conn = pc.conn.try_clone().map_err(|e| e.to_string())?;
        let _ = conn.set_read_timeout(Some(Duration::from_millis(timeout)));
        let write_conn = pc.conn.try_clone().map_err(|e| e.to_string())?;
        let result = self
            .binary_protocol
            .write_message(write_conn, msg)
            .and_then(|_| self.binary_protocol.read_message(conn, timeout as i64));
        match result {
            Ok(resp) => {
                self.pool.release(*pc);
                Ok(resp)
            }
            Err(e) => {
                self.pool.remove_connection(pc);
                Err(e)
            }
        }
    }

    pub fn send_async(&mut self, broker_address: String, msg: ReplicationMessage) {
        let _ = self.send(broker_address, msg);
    }

    pub fn send_fire_forget(&mut self, broker_address: String, msg: ReplicationMessage) {
        let _ = self.send_direct(broker_address, msg);
    }

    pub fn send_with_retry(
        &mut self,
        broker_address: String,
        msg: ReplicationMessage,
        max_retries: isize,
    ) -> Result<ReplicationMessage, String> {
        let attempts = max_retries.max(0) + 1;
        let mut last_err = String::new();
        for _ in 0..attempts {
            match self.send(broker_address.clone(), msg.clone()) {
                Ok(resp) => return Ok(resp),
                Err(e) => last_err = e,
            }
        }
        Err(last_err)
    }

    pub fn close(&mut self) {
        self.pool.close_all();
    }
}

pub struct Client {
    pub binary_protocol: crate::infra::replication::BinaryProtocol,
    pub timeout_ms: isize,
    pub logger: Box<crate::infra::observability::Logger>,
    pub pool: Box<crate::infra::replication::ConnectionPool>,
}
