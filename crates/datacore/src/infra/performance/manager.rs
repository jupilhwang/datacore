// Performance manager facade over a pluggable engine.

use crate::infra::performance::core::{
    Buffer, PerformanceConfig, PerformanceStats, PoolConfig, PooledRecord, PooledRecordBatch,
    PooledRequest,
};
use crate::infra::performance::engines::GenericPerformanceEngine;

fn pool_config_from(config: &PerformanceConfig) -> PoolConfig {
    PoolConfig {
        max_tiny: config.buffer_pool_max_tiny,
        max_small: config.buffer_pool_max_small,
        max_medium: config.buffer_pool_max_medium,
        max_large: config.buffer_pool_max_large,
        max_huge: config.buffer_pool_max_huge,
        prewarm_tiny: if config.buffer_pool_prewarm { 4 } else { 0 },
        prewarm_small: if config.buffer_pool_prewarm { 2 } else { 0 },
        prewarm_medium: if config.buffer_pool_prewarm { 1 } else { 0 },
        prewarm_large: 0,
    }
}

impl PerformanceManager {
    pub fn get_buffer(&mut self, size: isize) -> Box<Buffer> {
        self.engine.get_buffer(size)
    }
    pub fn put_buffer(&mut self, buf: Box<Buffer>) {
        self.engine.put_buffer(buf);
    }
    pub fn get_record(&mut self) -> Box<PooledRecord> {
        self.engine.get_record()
    }
    pub fn put_record(&mut self, r: Box<PooledRecord>) {
        self.engine.put_record(r);
    }
    pub fn get_batch(&mut self) -> Box<PooledRecordBatch> {
        self.engine.get_batch()
    }
    pub fn put_batch(&mut self, b: Box<PooledRecordBatch>) {
        self.engine.put_batch(b);
    }
    pub fn get_request(&mut self) -> Box<PooledRequest> {
        self.engine.get_request()
    }
    pub fn put_request(&mut self, r: Box<PooledRequest>) {
        self.engine.put_request(r);
    }
    pub fn with_buffer(&mut self, min_size: isize, f: Box<dyn Fn(Buffer)>) {
        let buf = self.engine.get_buffer(min_size);
        f(*buf);
    }
    pub fn compute_partition(&self, key: Vec<u8>, num_partitions: isize) -> isize {
        crate::infra::performance::core::utils::kafka_partition(key, num_partitions)
    }
    pub fn compute_checksum(&self, data: Vec<u8>) -> u32 {
        crate::infra::performance::core::utils::crc32_ieee(data)
    }
    pub fn get_stats(&mut self) -> PerformanceStats {
        self.engine.get_stats()
    }
    pub fn close(&mut self) {
        self.engine.close();
    }
}

pub struct PerformanceManager {
    pub engine: Box<dyn crate::infra::performance::PerformanceEngine>,
    pub enabled: bool,
}

pub fn new_performance_manager(config: PerformanceConfig) -> Box<PerformanceManager> {
    let mut engine = GenericPerformanceEngine {
        buffer_pool: crate::infra::performance::core::new_buffer_pool(pool_config_from(&config)),
        record_pool: crate::infra::performance::core::new_record_pool(config.record_pool_max_size),
        batch_pool: crate::infra::performance::core::new_record_batch_pool(
            config.batch_pool_max_size,
        ),
        request_pool: crate::infra::performance::core::new_request_pool(
            config.request_pool_max_size,
        ),
        config: config.clone(),
        ops_count: 0,
    };
    let _ = engine.init(config.clone());
    Box::new(PerformanceManager {
        engine: Box::new(engine),
        enabled: true,
    })
}

pub struct GlobalPerformanceHolder {
    pub instance: Box<PerformanceManager>,
    pub is_init: bool,
    pub lock: std::sync::Mutex<()>,
}

pub const global_holder: &'static str = "";

pub fn init_global_performance(config: PerformanceConfig) {
    let _ = new_performance_manager(config);
}

pub fn get_global_performance() -> Box<PerformanceManager> {
    new_performance_manager(crate::infra::performance::core::config::default_performance_config())
}

impl crate::infra::performance::PerformanceEngine for GenericPerformanceEngine {
    fn name(&mut self) -> String {
        GenericPerformanceEngine::name(self)
    }
    fn init(&mut self, config: PerformanceConfig) -> Result<(), String> {
        GenericPerformanceEngine::init(self, config)
    }
    fn get_buffer(&mut self, size: isize) -> Box<Buffer> {
        GenericPerformanceEngine::get_buffer(self, size)
    }
    fn put_buffer(&mut self, buf: Box<Buffer>) {
        GenericPerformanceEngine::put_buffer(self, buf)
    }
    fn get_record(&mut self) -> Box<PooledRecord> {
        GenericPerformanceEngine::get_record(self)
    }
    fn put_record(&mut self, r: Box<PooledRecord>) {
        GenericPerformanceEngine::put_record(self, r)
    }
    fn get_batch(&mut self) -> Box<PooledRecordBatch> {
        GenericPerformanceEngine::get_batch(self)
    }
    fn put_batch(&mut self, b: Box<PooledRecordBatch>) {
        GenericPerformanceEngine::put_batch(self, b)
    }
    fn get_request(&mut self) -> Box<PooledRequest> {
        GenericPerformanceEngine::get_request(self)
    }
    fn put_request(&mut self, r: Box<PooledRequest>) {
        GenericPerformanceEngine::put_request(self, r)
    }
    fn read_file_at(&mut self, path: String, offset: i64, size: isize) -> Result<Vec<u8>, String> {
        GenericPerformanceEngine::read_file_at(self, path, offset, size)
    }
    fn write_file_at(&mut self, path: String, offset: i64, data: Vec<u8>) -> Result<(), String> {
        GenericPerformanceEngine::write_file_at(self, path, offset, data)
    }
    fn get_stats(&mut self) -> PerformanceStats {
        GenericPerformanceEngine::get_stats(self)
    }
    fn close(&mut self) {
        GenericPerformanceEngine::close(self)
    }
}
