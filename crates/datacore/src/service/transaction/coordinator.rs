// Transaction coordinator (Kafka transactions, markers, producer epochs).

use crate::domain::{
    InitProducerIdResult, TopicPartition, TransactionMetadata, TransactionResult, TransactionState,
    WriteTxnMarker, WriteTxnMarkerPartitionResult, WriteTxnMarkerResult, WriteTxnMarkerTopic,
    WriteTxnMarkerTopicResult,
};
use std::sync::atomic::{AtomicI64, Ordering};

static NEXT_PRODUCER_ID: AtomicI64 = AtomicI64::new(1000);

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl TransactionCoordinator {
    pub fn get_transaction(
        &mut self,
        transactional_id: String,
    ) -> Result<TransactionMetadata, String> {
        self.store.get_transaction(transactional_id)
    }

    pub fn init_producer_id(
        &mut self,
        transactional_id: Option<String>,
        transaction_timeout_ms: i32,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<InitProducerIdResult, String> {
        self.init_producer_id_unlocked(
            transactional_id,
            transaction_timeout_ms,
            producer_id,
            producer_epoch,
        )
    }

    pub fn init_producer_id_unlocked(
        &mut self,
        transactional_id: Option<String>,
        transaction_timeout_ms: i32,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<InitProducerIdResult, String> {
        let Some(tid) = transactional_id else {
            let pid = if producer_id > 0 {
                producer_id
            } else {
                NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed)
            };
            return Ok(InitProducerIdResult {
                producer_id: pid,
                producer_epoch: 0,
            });
        };
        if tid.is_empty() {
            return Err("transactional id is required".to_string());
        }
        let now = now_ms();
        match self.store.get_transaction(tid.clone()) {
            Ok(mut meta) => {
                if producer_id > 0 && meta.producer_id != producer_id {
                    return Err("producer id mismatch".to_string());
                }
                if producer_epoch >= 0 && meta.producer_epoch != producer_epoch {
                    return Err("invalid producer epoch".to_string());
                }
                if meta.state == TransactionState::prepare_epoch_fence
                    || meta.state == TransactionState::dead
                {
                    meta.state = TransactionState::empty;
                }
                meta.producer_epoch = meta.producer_epoch.wrapping_add(1);
                meta.txn_timeout_ms = transaction_timeout_ms.max(0);
                meta.txn_last_update_timestamp = now;
                let result = InitProducerIdResult {
                    producer_id: meta.producer_id,
                    producer_epoch: meta.producer_epoch,
                };
                self.store.save_transaction(meta)?;
                Ok(result)
            }
            Err(_) => {
                let pid = if producer_id > 0 {
                    producer_id
                } else {
                    NEXT_PRODUCER_ID.fetch_add(1, Ordering::Relaxed)
                };
                let meta = TransactionMetadata {
                    transactional_id: tid,
                    producer_id: pid,
                    producer_epoch: 0,
                    txn_timeout_ms: transaction_timeout_ms.max(0),
                    state: TransactionState::empty,
                    topic_partitions: Vec::new(),
                    txn_start_timestamp: now,
                    txn_last_update_timestamp: now,
                };
                self.store.save_transaction(meta)?;
                Ok(InitProducerIdResult {
                    producer_id: pid,
                    producer_epoch: 0,
                })
            }
        }
    }

    pub fn add_partitions_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        partitions: Vec<TopicPartition>,
    ) -> Result<(), String> {
        let _guard = self.mtx.lock().unwrap();
        let mut meta = self.store.get_transaction(transactional_id)?;
        if meta.producer_id != producer_id {
            return Err("producer id mismatch".to_string());
        }
        if meta.producer_epoch != producer_epoch {
            return Err("invalid producer epoch".to_string());
        }
        if meta.state == TransactionState::dead {
            return Err("transaction is dead".to_string());
        }
        if matches!(
            meta.state,
            TransactionState::empty
                | TransactionState::complete_commit
                | TransactionState::complete_abort
        ) {
            meta.state = TransactionState::ongoing;
            meta.txn_start_timestamp = now_ms();
            meta.topic_partitions.clear();
        }
        if meta.state != TransactionState::ongoing {
            return Err("transaction is not ongoing".to_string());
        }
        for p in partitions {
            if !contains_topic_partition(meta.topic_partitions.clone(), p.clone()) {
                meta.topic_partitions.push(p);
            }
        }
        meta.txn_last_update_timestamp = now_ms();
        self.store.save_transaction(meta)
    }

    pub fn add_offsets_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        _group_id: String,
    ) -> Result<(), String> {
        let _guard = self.mtx.lock().unwrap();
        let mut meta = self.store.get_transaction(transactional_id)?;
        if meta.producer_id != producer_id {
            return Err("producer id mismatch".to_string());
        }
        if meta.producer_epoch != producer_epoch {
            return Err("invalid producer epoch".to_string());
        }
        if meta.state == TransactionState::dead {
            return Err("transaction is dead".to_string());
        }
        if matches!(
            meta.state,
            TransactionState::empty
                | TransactionState::complete_commit
                | TransactionState::complete_abort
        ) {
            meta.state = TransactionState::ongoing;
            meta.txn_start_timestamp = now_ms();
            meta.topic_partitions.clear();
        }
        meta.txn_last_update_timestamp = now_ms();
        self.store.save_transaction(meta)
    }

    pub fn write_txn_markers(&mut self, markers: Vec<WriteTxnMarker>) -> Vec<WriteTxnMarkerResult> {
        self.write_txn_markers_unlocked(markers)
    }

    pub fn write_txn_markers_unlocked(
        &mut self,
        markers: Vec<WriteTxnMarker>,
    ) -> Vec<WriteTxnMarkerResult> {
        markers
            .into_iter()
            .map(|m| self.process_single_marker(m))
            .collect()
    }

    pub fn process_single_marker(&mut self, marker: WriteTxnMarker) -> WriteTxnMarkerResult {
        let error_code = self.validate_marker_producer(marker.clone());
        let topics: Vec<WriteTxnMarkerTopicResult> = marker
            .topics
            .iter()
            .cloned()
            .map(|t| build_marker_topic_result(t, error_code))
            .collect();
        if error_code == 0 {
            if let Ok(mut meta) = self.find_transaction_by_producer_id(marker.producer_id) {
                meta.state = if marker.transaction_result.boolean() {
                    TransactionState::complete_commit
                } else {
                    TransactionState::complete_abort
                };
                meta.topic_partitions.clear();
                meta.txn_last_update_timestamp = now_ms();
                let _ = self.store.save_transaction(meta);
            }
        }
        WriteTxnMarkerResult {
            producer_id: marker.producer_id,
            topics,
        }
    }

    pub fn validate_marker_producer(&mut self, marker: WriteTxnMarker) -> i16 {
        match self.find_transaction_by_producer_id(marker.producer_id) {
            Ok(meta) => {
                if meta.producer_epoch != marker.producer_epoch {
                    error_invalid_producer_epoch as i16
                } else {
                    0
                }
            }
            Err(_) => error_invalid_producer_epoch as i16,
        }
    }

    pub fn find_transaction_by_producer_id(
        &mut self,
        producer_id: i64,
    ) -> Result<TransactionMetadata, String> {
        let list = self.store.list_transactions()?;
        list.into_iter()
            .find(|m| m.producer_id == producer_id)
            .ok_or_else(|| format!("transaction for producer {} not found", producer_id))
    }

    pub fn end_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        result: TransactionResult,
    ) -> Result<(), String> {
        let _guard = self.mtx.lock().unwrap();
        let mut meta = self.store.get_transaction(transactional_id)?;
        if meta.producer_id != producer_id {
            return Err("producer id mismatch".to_string());
        }
        if meta.producer_epoch != producer_epoch {
            return Err("invalid producer epoch".to_string());
        }
        if meta.state == TransactionState::dead {
            return Err("transaction is dead".to_string());
        }
        meta.state = if result.boolean() {
            TransactionState::complete_commit
        } else {
            TransactionState::complete_abort
        };
        meta.topic_partitions.clear();
        meta.txn_last_update_timestamp = now_ms();
        self.store.save_transaction(meta)
    }
}

pub const default_consumer_offsets_partitions: i64 = 50;

pub const error_invalid_producer_epoch: i64 = 1;

pub struct TransactionCoordinator {
    pub store: Box<dyn crate::service::port::TransactionStore>,
    pub mtx: std::sync::Mutex<()>,
}

pub fn new_transaction_coordinator(
    store: Box<dyn crate::service::port::TransactionStore>,
) -> Box<TransactionCoordinator> {
    Box::new(TransactionCoordinator {
        store,
        mtx: std::sync::Mutex::new(()),
    })
}

pub fn hash_group_id(group_id: String) -> isize {
    let mut hash: u32 = 2166136261;
    for b in group_id.as_bytes() {
        hash ^= *b as u32;
        hash = hash.wrapping_mul(16777619);
    }
    (hash as i64 % default_consumer_offsets_partitions) as isize
}

pub fn contains_topic_partition(list: Vec<TopicPartition>, tp: TopicPartition) -> bool {
    list.iter()
        .any(|p| p.topic == tp.topic && p.partition == tp.partition)
}

pub fn build_marker_topic_result(
    topic: WriteTxnMarkerTopic,
    error_code: i16,
) -> WriteTxnMarkerTopicResult {
    WriteTxnMarkerTopicResult {
        name: topic.name,
        partitions: topic
            .partitions
            .into_iter()
            .map(|p| WriteTxnMarkerPartitionResult {
                partition: p,
                error_code,
            })
            .collect(),
    }
}

pub fn build_end_txn_markers(
    meta: TransactionMetadata,
    result: TransactionResult,
) -> Vec<WriteTxnMarker> {
    let mut topics: Vec<WriteTxnMarkerTopic> = Vec::new();
    for tp in &meta.topic_partitions {
        if let Some(t) = topics.iter_mut().find(|t| t.name == tp.topic) {
            if !t.partitions.contains(&tp.partition) {
                t.partitions.push(tp.partition);
            }
        } else {
            topics.push(WriteTxnMarkerTopic {
                name: tp.topic.clone(),
                partitions: vec![tp.partition],
            });
        }
    }
    vec![WriteTxnMarker {
        producer_id: meta.producer_id,
        producer_epoch: meta.producer_epoch,
        transaction_result: result,
        topics,
    }]
}

impl crate::service::port::TransactionCoordinatorPort for TransactionCoordinator {
    fn get_transaction(&mut self, transactional_id: String) -> Result<TransactionMetadata, String> {
        TransactionCoordinator::get_transaction(self, transactional_id)
    }
    fn init_producer_id(
        &mut self,
        transactional_id: Option<String>,
        transaction_timeout_ms: i32,
        producer_id: i64,
        producer_epoch: i16,
    ) -> Result<InitProducerIdResult, String> {
        TransactionCoordinator::init_producer_id(
            self,
            transactional_id,
            transaction_timeout_ms,
            producer_id,
            producer_epoch,
        )
    }
    fn add_partitions_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        partitions: Vec<TopicPartition>,
    ) -> Result<(), String> {
        TransactionCoordinator::add_partitions_to_txn(
            self,
            transactional_id,
            producer_id,
            producer_epoch,
            partitions,
        )
    }
    fn add_offsets_to_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        group_id: String,
    ) -> Result<(), String> {
        TransactionCoordinator::add_offsets_to_txn(
            self,
            transactional_id,
            producer_id,
            producer_epoch,
            group_id,
        )
    }
    fn write_txn_markers(&mut self, markers: Vec<WriteTxnMarker>) -> Vec<WriteTxnMarkerResult> {
        TransactionCoordinator::write_txn_markers(self, markers)
    }
    fn end_txn(
        &mut self,
        transactional_id: String,
        producer_id: i64,
        producer_epoch: i16,
        result: TransactionResult,
    ) -> Result<(), String> {
        TransactionCoordinator::end_txn(self, transactional_id, producer_id, producer_epoch, result)
    }
}
