// @generated from src/infra/replication/client.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl Client {
    pub fn send(
        &mut self,
        broker_address: String,
        msg: crate::domain::ReplicationMessage,
    ) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn send_direct(
        &mut self,
        broker_address: String,
        msg: crate::domain::ReplicationMessage,
    ) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn send_pooled(
        &mut self,
        broker_address: String,
        msg: crate::domain::ReplicationMessage,
    ) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn send_async(&mut self, broker_address: String, msg: crate::domain::ReplicationMessage) {
        todo!()
    }
    pub fn send_fire_forget(
        &mut self,
        broker_address: String,
        msg: crate::domain::ReplicationMessage,
    ) {
        todo!()
    }
    pub fn send_with_retry(
        &mut self,
        broker_address: String,
        msg: crate::domain::ReplicationMessage,
        max_retries: isize,
    ) -> Result<crate::domain::ReplicationMessage, String> {
        todo!()
    }
    pub fn close(&mut self) {
        todo!()
    }
}

pub struct Client {
    pub binary_protocol: crate::infra::replication::BinaryProtocol,
    pub timeout_ms: isize,
    pub logger: Box<crate::infra::observability::Logger>,
    pub pool: Box<crate::infra::replication::ConnectionPool>,
}
