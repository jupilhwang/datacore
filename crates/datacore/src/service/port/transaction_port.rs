// @generated from src/service/port/transaction_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait TransactionStore {
    fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<crate::domain::TransactionMetadata, String>
    where
        Self: Sized;
    fn save_transaction(
        &mut self,
        metadata: crate::domain::TransactionMetadata,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn list_transactions(&mut self) -> Result<Vec<crate::domain::TransactionMetadata>, String>
    where
        Self: Sized;
}
