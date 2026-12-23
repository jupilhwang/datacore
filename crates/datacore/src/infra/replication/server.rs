// @generated from src/infra/replication/server.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl Server {
    pub fn start(&mut self) -> Result<(), String> {
        todo!()
    }
    pub fn stop(&mut self) -> Result<(), String> {
        todo!()
    }
    pub fn accept_loop(&mut self) {
        todo!()
    }
    pub fn handle_connection(&mut self, conn: std::net::TcpStream) {
        todo!()
    }
    pub fn is_running(&self) -> bool {
        todo!()
    }
}

pub struct Server {
    pub port: isize,
    pub listener: std::net::TcpListener,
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
