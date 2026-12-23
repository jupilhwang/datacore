// DataCore Rust implementation.

pub trait TransactionStore {
    fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<crate::domain::TransactionMetadata, String>;
    fn save_transaction(
        &mut self,
        metadata: crate::domain::TransactionMetadata,
    ) -> Result<(), String>;
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String>;
    fn list_transactions(&mut self) -> Result<Vec<crate::domain::TransactionMetadata>, String>;
}
