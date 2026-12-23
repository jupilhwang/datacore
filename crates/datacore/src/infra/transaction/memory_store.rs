// In-memory transaction metadata store.

use crate::domain::TransactionMetadata;
use std::collections::HashMap;

impl MemoryTransactionStore {
    pub fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<TransactionMetadata, String> {
        self.transactions
            .get(&transactional_id)
            .cloned()
            .ok_or_else(|| format!("transaction not found: {}", transactional_id))
    }

    pub fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        self.transactions
            .insert(metadata.transactional_id.clone(), metadata);
        Ok(())
    }

    pub fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        if self.transactions.remove(&transactional_id).is_none() {
            return Err(format!("transaction not found: {}", transactional_id));
        }
        Ok(())
    }

    pub fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        let mut list: Vec<TransactionMetadata> = self.transactions.values().cloned().collect();
        list.sort_by(|a, b| a.transactional_id.cmp(&b.transactional_id));
        Ok(list)
    }
}

pub struct MemoryTransactionStore {
    pub transactions: HashMap<String, TransactionMetadata>,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_memory_transaction_store() -> Box<MemoryTransactionStore> {
    Box::new(MemoryTransactionStore {
        transactions: HashMap::new(),
        lock: std::sync::RwLock::new(()),
    })
}

impl crate::service::port::TransactionStore for MemoryTransactionStore {
    fn get_transaction(&mut self, transactional_id: String) -> Result<TransactionMetadata, String> {
        MemoryTransactionStore::get_transaction(self, transactional_id)
    }
    fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        MemoryTransactionStore::save_transaction(self, metadata)
    }
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        MemoryTransactionStore::delete_transaction(self, transactional_id)
    }
    fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        MemoryTransactionStore::list_transactions(self)
    }
}
