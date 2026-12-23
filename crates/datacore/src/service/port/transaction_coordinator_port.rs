// @generated from src/service/port/transaction_coordinator_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait TransactionCoordinatorPort {
    fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<crate::domain::TransactionMetadata, String>
    where
        Self: Sized;
    fn init_producer_id(
        &mut self,
        transactional_id: Option<String>,
        transaction_timeout_ms: i32,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<crate::domain::InitProducerIdResult, String>
    where
        Self: Sized;
    fn add_partitions_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn add_offsets_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        group_id: String,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn write_txn_markers(
        &mut self,
        markers: Vec<crate::domain::WriteTxnMarker>,
    ) -> Vec<crate::domain::WriteTxnMarkerResult>
    where
        Self: Sized;
    fn end_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        result: crate::domain::TransactionResult,
    ) -> Result<(), String>
    where
        Self: Sized;
}
