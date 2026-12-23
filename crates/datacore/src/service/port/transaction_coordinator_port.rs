// DataCore Rust implementation.

pub trait TransactionCoordinatorPort {
    fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<crate::domain::TransactionMetadata, String>;
    fn init_producer_id(
        &mut self,
        transactional_id: Option<String>,
        transaction_timeout_ms: i32,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<crate::domain::InitProducerIdResult, String>;
    fn add_partitions_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<(), String>;
    fn add_offsets_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        group_id: String,
    ) -> Result<(), String>;
    fn write_txn_markers(
        &mut self,
        markers: Vec<crate::domain::WriteTxnMarker>,
    ) -> Vec<crate::domain::WriteTxnMarkerResult>;
    fn end_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        result: crate::domain::TransactionResult,
    ) -> Result<(), String>;
}
