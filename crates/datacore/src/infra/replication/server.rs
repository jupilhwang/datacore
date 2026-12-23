// Replication TCP server.

use std::io::ErrorKind;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

impl Server {
    pub fn start(&mut self) -> Result<(), String> {
        if self.running_flag != 0 {
            return Ok(());
        }
        let _ = self.listener.set_nonblocking(true);
        self.running_flag = 1;
        Ok(())
    }

    pub fn stop(&mut self) -> Result<(), String> {
        self.running_flag = 0;
        Ok(())
    }

    pub fn accept_loop(&mut self) {
        while self.running_flag != 0 {
            match self.listener.accept() {
                Ok((conn, _)) => {
                    let _ = conn.set_nonblocking(false);
                    self.handle_connection(conn);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    }

    pub fn handle_connection(&mut self, conn: TcpStream) {
        let timeout = if self.read_timeout_ms > 0 {
            self.read_timeout_ms
        } else {
            5000
        };
        loop {
            let read_conn = match conn.try_clone() {
                Ok(c) => c,
                Err(_) => return,
            };
            let msg = match self.binary_protocol.read_message(read_conn, timeout) {
                Ok(m) => m,
                Err(_) => return,
            };
            let resp = match (self.handler)(msg) {
                Ok(r) => r,
                Err(_) => return,
            };
            let write_conn = match conn.try_clone() {
                Ok(c) => c,
                Err(_) => return,
            };
            if self
                .binary_protocol
                .write_message(write_conn, resp)
                .is_err()
            {
                return;
            }
        }
    }

    pub fn is_running(&self) -> bool {
        self.running_flag != 0
    }
}

pub struct Server {
    pub port: isize,
    pub listener: TcpListener,
    pub binary_protocol: crate::infra::replication::BinaryProtocol,
    pub handler: MessageHandler,
    pub running_flag: i64,
    pub read_timeout_ms: i64,
    pub mtx: std::sync::Mutex<()>,
    pub logger: Box<crate::infra::observability::Logger>,
}

pub type MessageHandler = Box<
    dyn Fn(crate::domain::ReplicationMessage) -> Result<crate::domain::ReplicationMessage, String>,
>;
