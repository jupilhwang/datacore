// JSON-backed PostgreSQL transaction store.

use crate::domain::{TopicPartition, TransactionMetadata, TransactionState};
use serde_json::{json, Value};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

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
    let state = crate::domain::transaction_state_from_string(
        v.get("state")
            .and_then(|x| x.as_str())
            .unwrap_or("Empty")
            .to_string(),
    );
    let topic_partitions = v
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
                    partition: p.get("partition").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
                })
                .collect()
        })
        .unwrap_or_default();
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
        state,
        topic_partitions,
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

impl PostgresTransactionStore {
    pub fn init_schema(&mut self) -> Result<(), String> {
        if !self.pool.is_object() {
            self.pool = json!({});
        }
        if !self
            .pool
            .get("transactions")
            .map(|v| v.is_object())
            .unwrap_or(false)
        {
            self.pool["transactions"] = json!({});
        }
        Ok(())
    }

    pub fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<TransactionMetadata, String> {
        self.pool
            .get("transactions")
            .and_then(|t| t.get(&transactional_id))
            .map(txn_from_json)
            .ok_or_else(|| format!("transaction not found: {}", transactional_id))
    }

    pub fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        if !self.pool.is_object() {
            self.pool = json!({});
        }
        if !self
            .pool
            .get("transactions")
            .map(|v| v.is_object())
            .unwrap_or(false)
        {
            self.pool["transactions"] = json!({});
        }
        let id = metadata.transactional_id.clone();
        self.pool["transactions"][id] = txn_to_json(&metadata);
        Ok(())
    }

    pub fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        if let Some(txns) = self
            .pool
            .get_mut("transactions")
            .and_then(|t| t.as_object_mut())
        {
            if txns.remove(&transactional_id).is_none() {
                return Err(format!("transaction not found: {}", transactional_id));
            }
        }
        Ok(())
    }

    pub fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        let mut list: Vec<TransactionMetadata> = self
            .pool
            .get("transactions")
            .and_then(|t| t.as_object())
            .map(|o| o.values().map(txn_from_json).collect())
            .unwrap_or_default();
        list.sort_by(|a, b| a.transactional_id.cmp(&b.transactional_id));
        Ok(list)
    }
}

pub struct PgTransactionConfig {
    pub table_name: String,
}

pub struct PostgresTransactionStore {
    pub pool: Value,
    pub config: PgTransactionConfig,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_postgres_transaction_store(
    pool: Value,
    config: PgTransactionConfig,
) -> Result<Box<PostgresTransactionStore>, String> {
    if config.table_name.is_empty() {
        return Err("table_name is required".to_string());
    }
    let mut store = PostgresTransactionStore {
        pool,
        config,
        lock: std::sync::Mutex::new(()),
    };
    store.init_schema()?;
    Ok(Box::new(store))
}

pub fn parse_pg_transaction_row(row: Value) -> Result<TransactionMetadata, String> {
    if row.is_array() || row.is_object() {
        let mut meta = txn_from_json(&row);
        if meta.transactional_id.is_empty() {
            meta.transactional_id = get_pg_str(row.clone(), 0, String::new());
        }
        if meta.producer_id < 0 {
            meta.producer_id = get_pg_i64(row.clone(), 1, -1);
        }
        if meta.producer_epoch < 0 {
            meta.producer_epoch = get_pg_int(row.clone(), 2, -1) as i16;
        }
        if meta.txn_start_timestamp == 0 {
            meta.txn_start_timestamp = get_pg_i64(row, 3, now_ms());
        }
        return Ok(meta);
    }
    Err("invalid transaction row".to_string())
}

fn row_value(row: &Value, idx: isize) -> Option<&Value> {
    if let Some(arr) = row.as_array() {
        arr.get(idx.max(0) as usize)
    } else if let Some(obj) = row.as_object() {
        obj.values().nth(idx.max(0) as usize)
    } else {
        None
    }
}

pub fn get_pg_str(row: Value, idx: isize, default_val: String) -> String {
    row_value(&row, idx)
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or(default_val)
}

pub fn get_pg_int(row: Value, idx: isize, default_val: isize) -> isize {
    row_value(&row, idx)
        .and_then(|v| v.as_i64())
        .map(|n| n as isize)
        .unwrap_or(default_val)
}

pub fn get_pg_i64(row: Value, idx: isize, default_val: i64) -> i64 {
    row_value(&row, idx)
        .and_then(|v| v.as_i64())
        .unwrap_or(default_val)
}

impl crate::service::port::TransactionStore for PostgresTransactionStore {
    fn get_transaction(&mut self, transactional_id: String) -> Result<TransactionMetadata, String> {
        PostgresTransactionStore::get_transaction(self, transactional_id)
    }
    fn save_transaction(&mut self, metadata: TransactionMetadata) -> Result<(), String> {
        PostgresTransactionStore::save_transaction(self, metadata)
    }
    fn delete_transaction(&mut self, transactional_id: String) -> Result<(), String> {
        PostgresTransactionStore::delete_transaction(self, transactional_id)
    }
    fn list_transactions(&mut self) -> Result<Vec<TransactionMetadata>, String> {
        PostgresTransactionStore::list_transactions(self)
    }
}

#[allow(dead_code)]
fn _use_state(_: TransactionState) {}
