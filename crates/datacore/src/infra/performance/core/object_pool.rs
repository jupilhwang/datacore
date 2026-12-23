// Object pools for records, record batches, and requests.

impl PooledRecord {
    pub fn reset(&mut self) {
        self.key.clear();
        self.value.clear();
        self.headers.clear();
        self.timestamp = 0;
        self.partition = 0;
        self.offset = 0;
        self.in_use = false;
    }
    pub fn set_key(&mut self, k: Vec<u8>) {
        self.key = k;
    }
    pub fn set_value(&mut self, v: Vec<u8>) {
        self.value = v;
    }
    pub fn add_header(&mut self, key: String, value: Vec<u8>) {
        self.headers.push(RecordHeader { key, value });
    }
}

impl PooledRecordBatch {
    pub fn reset(&mut self) {
        self.topic.clear();
        self.partition = 0;
        self.records.clear();
        self.base_offset = 0;
        self.first_ts = 0;
        self.max_ts = 0;
        self.crc = 0;
        self.in_use = false;
    }
    pub fn add_record(&mut self, mut r: Box<PooledRecord>) {
        if self.records.is_empty() {
            self.first_ts = r.timestamp;
        }
        self.max_ts = self.max_ts.max(r.timestamp);
        r.in_use = true;
        self.records.push(r);
    }
    pub fn size(&self) -> isize {
        self.records.len() as isize
    }
    pub fn byte_size(&self) -> isize {
        self.records
            .iter()
            .map(|r| {
                (r.key.len()
                    + r.value.len()
                    + r.headers
                        .iter()
                        .map(|h| h.key.len() + h.value.len())
                        .sum::<usize>()) as isize
            })
            .sum()
    }
}

impl PooledRequest {
    pub fn reset(&mut self) {
        self.api_key = 0;
        self.api_version = 0;
        self.correlation_id = 0;
        self.client_id.clear();
        self.payload.clear();
        self.in_use = false;
    }
}

impl RecordPool {
    pub fn get(&mut self) -> Box<PooledRecord> {
        if let Some(mut r) = self.pool.pop() {
            r.reset();
            r.in_use = true;
            self.stats.hits += 1;
            self.stats.pool_size = self.pool.len() as isize;
            return r;
        }
        self.stats.misses += 1;
        self.stats.allocations += 1;
        Box::new(PooledRecord {
            key: Vec::new(),
            value: Vec::new(),
            headers: Vec::new(),
            timestamp: 0,
            partition: 0,
            offset: 0,
            in_use: true,
        })
    }
    pub fn put(&mut self, mut r: Box<PooledRecord>) {
        r.reset();
        self.stats.returns += 1;
        if self.pool.len() < self.max_size.max(0) as usize {
            self.pool.push(r);
            self.stats.pool_size = self.pool.len() as isize;
        } else {
            self.stats.discards += 1;
        }
    }
    pub fn get_stats(&mut self) -> ObjectPoolStats {
        self.stats.pool_size = self.pool.len() as isize;
        self.stats.clone()
    }
}

impl RecordBatchPool {
    pub fn get(&mut self) -> Box<PooledRecordBatch> {
        if let Some(mut b) = self.pool.pop() {
            b.reset();
            b.in_use = true;
            self.stats.hits += 1;
            self.stats.pool_size = self.pool.len() as isize;
            return b;
        }
        self.stats.misses += 1;
        self.stats.allocations += 1;
        Box::new(PooledRecordBatch {
            topic: String::new(),
            partition: 0,
            records: Vec::new(),
            base_offset: 0,
            first_ts: 0,
            max_ts: 0,
            crc: 0,
            in_use: true,
        })
    }
    pub fn put(&mut self, mut b: Box<PooledRecordBatch>) {
        b.reset();
        self.stats.returns += 1;
        if self.pool.len() < self.max_size.max(0) as usize {
            self.pool.push(b);
            self.stats.pool_size = self.pool.len() as isize;
        } else {
            self.stats.discards += 1;
        }
    }
    pub fn get_stats(&mut self) -> ObjectPoolStats {
        self.stats.pool_size = self.pool.len() as isize;
        self.stats.clone()
    }
}

impl RequestPool {
    pub fn get(&mut self) -> Box<PooledRequest> {
        if let Some(mut r) = self.pool.pop() {
            r.reset();
            r.in_use = true;
            self.stats.hits += 1;
            self.stats.pool_size = self.pool.len() as isize;
            return r;
        }
        self.stats.misses += 1;
        self.stats.allocations += 1;
        Box::new(PooledRequest {
            api_key: 0,
            api_version: 0,
            correlation_id: 0,
            client_id: String::new(),
            payload: Vec::new(),
            in_use: true,
        })
    }
    pub fn put(&mut self, mut r: Box<PooledRequest>) {
        r.reset();
        self.stats.returns += 1;
        if self.pool.len() < self.max_size.max(0) as usize {
            self.pool.push(r);
            self.stats.pool_size = self.pool.len() as isize;
        } else {
            self.stats.discards += 1;
        }
    }
    pub fn get_stats(&mut self) -> ObjectPoolStats {
        self.stats.pool_size = self.pool.len() as isize;
        self.stats.clone()
    }
}

impl ObjectPoolStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            self.hits as f64 / total as f64
        }
    }
    pub fn discard_rate(&self) -> f64 {
        let total = self.returns + self.discards;
        if total == 0 {
            0.0
        } else {
            self.discards as f64 / total as f64
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct PooledRecord {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub headers: Vec<RecordHeader>,
    pub timestamp: i64,
    pub partition: isize,
    pub offset: i64,
    pub in_use: bool,
}

#[derive(Clone, Debug)]
pub struct RecordHeader {
    pub key: String,
    pub value: Vec<u8>,
}

pub struct PooledRecordBatch {
    pub topic: String,
    pub partition: isize,
    pub records: Vec<Box<PooledRecord>>,
    pub base_offset: i64,
    pub first_ts: i64,
    pub max_ts: i64,
    pub crc: u32,
    pub in_use: bool,
}

#[derive(Clone, Debug, Default)]
pub struct PooledRequest {
    pub api_key: i16,
    pub api_version: i16,
    pub correlation_id: i32,
    pub client_id: String,
    pub payload: Vec<u8>,
    pub in_use: bool,
}

pub struct RecordPool {
    pub pool: Vec<Box<PooledRecord>>,
    pub max_size: isize,
    pub stats: ObjectPoolStats,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_record_pool(max_size: isize) -> Box<RecordPool> {
    Box::new(RecordPool {
        pool: Vec::new(),
        max_size,
        stats: ObjectPoolStats::default(),
        lock: std::sync::Mutex::new(()),
    })
}

pub struct RecordBatchPool {
    pub pool: Vec<Box<PooledRecordBatch>>,
    pub max_size: isize,
    pub stats: ObjectPoolStats,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_record_batch_pool(max_size: isize) -> Box<RecordBatchPool> {
    Box::new(RecordBatchPool {
        pool: Vec::new(),
        max_size,
        stats: ObjectPoolStats::default(),
        lock: std::sync::Mutex::new(()),
    })
}

pub struct RequestPool {
    pub pool: Vec<Box<PooledRequest>>,
    pub max_size: isize,
    pub stats: ObjectPoolStats,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_request_pool(max_size: isize) -> Box<RequestPool> {
    Box::new(RequestPool {
        pool: Vec::new(),
        max_size,
        stats: ObjectPoolStats::default(),
        lock: std::sync::Mutex::new(()),
    })
}

#[derive(Clone, Debug, Default)]
pub struct ObjectPoolStats {
    pub hits: u64,
    pub misses: u64,
    pub allocations: u64,
    pub returns: u64,
    pub discards: u64,
    pub pool_size: isize,
}
