// Sharded atomic metrics implementation.

impl ShardedCounter {
    pub fn inc(&mut self) {
        self.inc_by(1);
    }
    pub fn inc_by(&mut self, delta: i64) {
        if delta <= 0 {
            return;
        }
        let idx = get_shard_index() as usize % self.shards.len();
        let shard = &mut self.shards[idx];
        let _g = shard.lock.lock().unwrap();
        shard.value += delta;
    }
    pub fn dec(&mut self) {
        self.dec_by(1);
    }
    pub fn dec_by(&mut self, delta: i64) {
        if delta <= 0 {
            return;
        }
        let idx = get_shard_index() as usize % self.shards.len();
        let shard = &mut self.shards[idx];
        let _g = shard.lock.lock().unwrap();
        shard.value -= delta;
    }
    pub fn get(&self) -> i64 {
        let mut total = 0i64;
        for shard in &self.shards {
            let _g = shard.lock.lock().unwrap();
            total += shard.value;
        }
        total
    }
    pub fn set(&mut self, val: i64) {
        let n = self.shards.len() as i64;
        let per = val / n;
        let rem = val % n;
        for (i, shard) in self.shards.iter_mut().enumerate() {
            let _g = shard.lock.lock().unwrap();
            shard.value = per + if (i as i64) < rem { 1 } else { 0 };
        }
    }
    pub fn reset(&mut self) {
        for shard in &mut self.shards {
            let _g = shard.lock.lock().unwrap();
            shard.value = 0;
        }
    }
}

impl ShardedMetrics {
    pub fn record_append(&mut self, record_count: isize, bytes: i64, latency_us: i64) {
        self.append_count.inc();
        self.append_record_count.inc_by(record_count as i64);
        self.append_bytes.inc_by(bytes);
        self.append_latency_us.inc_by(latency_us);
    }
    pub fn record_fetch(&mut self, record_count: isize, bytes: i64, latency_us: i64) {
        self.fetch_count.inc();
        self.fetch_record_count.inc_by(record_count as i64);
        self.fetch_bytes.inc_by(bytes);
        self.fetch_latency_us.inc_by(latency_us);
    }
    pub fn record_topic_create(&mut self) {
        self.topic_create_count.inc();
    }
    pub fn record_topic_delete(&mut self) {
        self.topic_delete_count.inc();
    }
    pub fn record_topic_lookup(&mut self) {
        self.topic_lookup_count.inc();
    }
    pub fn record_offset_commit(&mut self, count: isize) {
        self.offset_commit_count.inc_by(count as i64);
    }
    pub fn record_offset_fetch(&mut self, count: isize) {
        self.offset_fetch_count.inc_by(count as i64);
    }
    pub fn record_group_save(&mut self) {
        self.group_save_count.inc();
    }
    pub fn record_group_load(&mut self) {
        self.group_load_count.inc();
    }
    pub fn record_group_delete(&mut self) {
        self.group_delete_count.inc();
    }
    pub fn record_error(&mut self) {
        self.error_count.inc();
    }
    pub fn record_delete_records(&mut self) {
        self.delete_records_count.inc();
    }
    pub fn get_summary(&self) -> ShardedMetricsSnapshot {
        ShardedMetricsSnapshot {
            topic_create_count: self.topic_create_count.get(),
            topic_delete_count: self.topic_delete_count.get(),
            topic_lookup_count: self.topic_lookup_count.get(),
            append_count: self.append_count.get(),
            append_record_count: self.append_record_count.get(),
            append_bytes: self.append_bytes.get(),
            fetch_count: self.fetch_count.get(),
            fetch_record_count: self.fetch_record_count.get(),
            fetch_bytes: self.fetch_bytes.get(),
            delete_records_count: self.delete_records_count.get(),
            offset_commit_count: self.offset_commit_count.get(),
            offset_fetch_count: self.offset_fetch_count.get(),
            group_save_count: self.group_save_count.get(),
            group_load_count: self.group_load_count.get(),
            group_delete_count: self.group_delete_count.get(),
            error_count: self.error_count.get(),
            append_latency_us: self.append_latency_us.get(),
            fetch_latency_us: self.fetch_latency_us.get(),
        }
    }
    pub fn reset(&mut self) {
        self.topic_create_count.reset();
        self.topic_delete_count.reset();
        self.topic_lookup_count.reset();
        self.append_count.reset();
        self.append_record_count.reset();
        self.append_bytes.reset();
        self.fetch_count.reset();
        self.fetch_record_count.reset();
        self.fetch_bytes.reset();
        self.delete_records_count.reset();
        self.offset_commit_count.reset();
        self.offset_fetch_count.reset();
        self.group_save_count.reset();
        self.group_load_count.reset();
        self.group_delete_count.reset();
        self.error_count.reset();
        self.append_latency_us.reset();
        self.fetch_latency_us.reset();
    }
}

impl ShardedMetricsSnapshot {
    pub fn get_append_latency_avg_ms(&self) -> f64 {
        if self.append_count == 0 {
            return 0.0;
        }
        self.append_latency_us as f64 / self.append_count as f64 / 1000.0
    }
    pub fn get_fetch_latency_avg_ms(&self) -> f64 {
        if self.fetch_count == 0 {
            return 0.0;
        }
        self.fetch_latency_us as f64 / self.fetch_count as f64 / 1000.0
    }
    pub fn to_string(&self) -> String {
        format!(
            "[ShardedMetrics]\n  Topics: create={}, delete={}, lookup={}\n  Records: append={} ({} records, {} bytes, avg_latency={:.2}ms), \n           fetch={} ({} records, {} bytes, avg_latency={:.2}ms)\n  Offsets: commit={}, fetch={}\n  Groups: save={}, load={}, delete={}\n  Errors: {}",
            self.topic_create_count, self.topic_delete_count, self.topic_lookup_count,
            self.append_count, self.append_record_count, self.append_bytes, self.get_append_latency_avg_ms(),
            self.fetch_count, self.fetch_record_count, self.fetch_bytes, self.get_fetch_latency_avg_ms(),
            self.offset_commit_count, self.offset_fetch_count,
            self.group_save_count, self.group_load_count, self.group_delete_count,
            self.error_count
        )
    }
}

pub const shard_count: i64 = 16;

pub struct ShardedCounter {
    pub shards: Vec<Shard>,
}

pub struct Shard {
    pub value: i64,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_sharded_counter() -> ShardedCounter {
    ShardedCounter {
        shards: (0..shard_count as usize)
            .map(|_| Shard {
                value: 0,
                lock: std::sync::Mutex::new(()),
            })
            .collect(),
    }
}

pub fn get_shard_index() -> isize {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    std::thread::current().id().hash(&mut h);
    (h.finish() % (shard_count as u64)) as isize
}

pub struct ShardedMetrics {
    pub topic_create_count: ShardedCounter,
    pub topic_delete_count: ShardedCounter,
    pub topic_lookup_count: ShardedCounter,
    pub append_count: ShardedCounter,
    pub append_record_count: ShardedCounter,
    pub append_bytes: ShardedCounter,
    pub fetch_count: ShardedCounter,
    pub fetch_record_count: ShardedCounter,
    pub fetch_bytes: ShardedCounter,
    pub delete_records_count: ShardedCounter,
    pub offset_commit_count: ShardedCounter,
    pub offset_fetch_count: ShardedCounter,
    pub group_save_count: ShardedCounter,
    pub group_load_count: ShardedCounter,
    pub group_delete_count: ShardedCounter,
    pub error_count: ShardedCounter,
    pub append_latency_us: ShardedCounter,
    pub fetch_latency_us: ShardedCounter,
}

pub fn new_sharded_metrics() -> ShardedMetrics {
    ShardedMetrics {
        topic_create_count: new_sharded_counter(),
        topic_delete_count: new_sharded_counter(),
        topic_lookup_count: new_sharded_counter(),
        append_count: new_sharded_counter(),
        append_record_count: new_sharded_counter(),
        append_bytes: new_sharded_counter(),
        fetch_count: new_sharded_counter(),
        fetch_record_count: new_sharded_counter(),
        fetch_bytes: new_sharded_counter(),
        delete_records_count: new_sharded_counter(),
        offset_commit_count: new_sharded_counter(),
        offset_fetch_count: new_sharded_counter(),
        group_save_count: new_sharded_counter(),
        group_load_count: new_sharded_counter(),
        group_delete_count: new_sharded_counter(),
        error_count: new_sharded_counter(),
        append_latency_us: new_sharded_counter(),
        fetch_latency_us: new_sharded_counter(),
    }
}

pub struct ShardedMetricsSnapshot {
    pub topic_create_count: i64,
    pub topic_delete_count: i64,
    pub topic_lookup_count: i64,
    pub append_count: i64,
    pub append_record_count: i64,
    pub append_bytes: i64,
    pub fetch_count: i64,
    pub fetch_record_count: i64,
    pub fetch_bytes: i64,
    pub delete_records_count: i64,
    pub offset_commit_count: i64,
    pub offset_fetch_count: i64,
    pub group_save_count: i64,
    pub group_load_count: i64,
    pub group_delete_count: i64,
    pub error_count: i64,
    pub append_latency_us: i64,
    pub fetch_latency_us: i64,
}

pub type AtomicCounter = ShardedCounter;
pub type AtomicMetrics = ShardedMetrics;
pub type AtomicMetricsSnapshot = ShardedMetricsSnapshot;

pub fn new_atomic_counter() -> ShardedCounter {
    new_sharded_counter()
}
pub fn new_atomic_metrics() -> ShardedMetrics {
    new_sharded_metrics()
}
