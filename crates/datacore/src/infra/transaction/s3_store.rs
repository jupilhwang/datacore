// Object-store backed transaction metadata store.

use crate::domain::{TopicPartition, TransactionMetadata};
use serde_json::{json, Value};

fn txn_to_json(meta: &TransactionMetadata) -> Value {
    json!({
        "transactional_id": meta.transactional_id,
        "producer_id": meta.producer_id,
        "producer_epoch": meta.producer_epoch,
        "txn_timeout_ms": meta.txn_timeout_ms,
        "state": meta.state.str(),
        "topic_partitions": meta.topic_partitions.iter().map(|p| json!({"topic": p.topic, "partition": p.partition})).collect::<Vec<_>>(),
        "txn_start_timestamp": meta.txn_start_timestamp,
        "txn_last_update_timestamp": meta.txn_last_update_timestamp,
    })
}

fn txn_from_json(v: &Value) -> TransactionMetadata {
    TransactionMetadata {
        transactional_id: v
            .get("transactional_id")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        producer_id: v.get("producer_id").and_then(|x| x.as_i64()).unwrap_or(-1),
        producer_epoch: v
            .get("producer_epoch")
            .and_then(|x| x.as_i64())
            .unwrap_or(-1) as i16,
        txn_timeout_ms: v
            .get("txn_timeout_ms")
            .and_then(|x| x.as_i64())
            .unwrap_or(60000) as i32,
        state: crate::domain::transaction_state_from_string(
            v.get("state")
                .and_then(|x| x.as_str())
                .unwrap_or("Empty")
                .to_string(),
        ),
        topic_partitions: v
            .get("topic_partitions")
            .and_then(|x| x.as_array())
            .map(|a| {
                a.iter()
                    .map(|p| TopicPartition {
                        topic: p
                            .get("topic")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string(),
                        partition: p.get("partition").and_then(|x| x.as_i64()).unwrap_or(0)
                            as isize,
                    })
                    .collect()
            })
            .unwrap_or_default(),
        txn_start_timestamp: v
            .get("txn_start_timestamp")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        txn_last_update_timestamp: v
            .get("txn_last_update_timestamp")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
    }
}

impl S3TransactionStore {
    pub fn build_key(&self, transactional_id: String) -> String {
        if self.config.prefix.is_empty() {
            format!("transactions/{}.json", transactional_id)
        } else {
            format!(
                "{}/transactions/{}.json",
                self.config.prefix.trim_end_matches('/'),
                transactional_id
            )
        }
    }

    pub fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<TransactionMetadata, String> {
        let key = self.build_key(transactional_id);
        let data = self.client.read_object(key)?;
        let v: Value = serde_json::from_slice(&data)
            .map_err(|e| format!("invalid transaction JSON: {}", e))?;
        Ok(txn_from_json(&v))
    }

    pub fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        let key = self.build_key(metadata.transactional_id.clone());
        let data = serde_json::to_vec(&txn_to_json(&metadata)).map_err(|e| e.to_string())?;
        self.client.put_object(key, data)
    }

    pub fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        let key = self.build_key(transactional_id);
        self.client.delete_object(key)
    }

    pub fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        let prefix = if self.config.prefix.is_empty() {
            "transactions/".to_string()
        } else {
            format!("{}/transactions/", self.config.prefix.trim_end_matches('/'))
        };
        let objects = self.client.list_objects(prefix)?;
        let mut list = Vec::new();
        for obj in objects {
            if let Ok(data) = self.client.read_object(obj.key) {
                if let Ok(v) = serde_json::from_slice::<Value>(&data) {
                    list.push(txn_from_json(&v));
                }
            }
        }
        list.sort_by(|a, b| a.transactional_id.cmp(&b.transactional_id));
        Ok(list)
    }
}

pub struct S3TransactionConfig {
    pub prefix: String,
}

pub struct S3TransactionStore {
    pub client: Box<dyn crate::service::port::ObjectStorePort>,
    pub config: S3TransactionConfig,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_s3_transaction_store(
    client: Box<dyn crate::service::port::ObjectStorePort>,
    config: S3TransactionConfig,
) -> Box<S3TransactionStore> {
    Box::new(S3TransactionStore {
        client,
        config,
        lock: std::sync::RwLock::new(()),
    })
}

impl crate::service::port::TransactionStore for S3TransactionStore {
    fn get_transaction(&mut self, transactional_id: String) -> Result<TransactionMetadata, String> {
        S3TransactionStore::get_transaction(self, transactional_id)
    }
    fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        S3TransactionStore::save_transaction(self, metadata)
    }
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        S3TransactionStore::delete_transaction(self, transactional_id)
    }
    fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        S3TransactionStore::list_transactions(self)
    }
}
