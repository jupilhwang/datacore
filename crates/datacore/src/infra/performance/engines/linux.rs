// @generated from src/infra/performance/engines/linux.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl LinuxPerformanceEngine {
    pub fn name(&self) -> String {
        todo!()
    }
    pub fn init(
        &mut self,
        config: crate::infra::performance::core::PerformanceConfig,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn get_buffer(&mut self, size: isize) -> Box<crate::infra::performance::core::Buffer> {
        todo!()
    }
    pub fn put_buffer(&mut self, buf: Box<crate::infra::performance::core::Buffer>) {
        todo!()
    }
    pub fn get_record(&mut self) -> Box<crate::infra::performance::core::PooledRecord> {
        todo!()
    }
    pub fn put_record(&mut self, r: Box<crate::infra::performance::core::PooledRecord>) {
        todo!()
    }
    pub fn get_batch(&mut self) -> Box<crate::infra::performance::core::PooledRecordBatch> {
        todo!()
    }
    pub fn put_batch(&mut self, b: Box<crate::infra::performance::core::PooledRecordBatch>) {
        todo!()
    }
    pub fn get_request(&mut self) -> Box<crate::infra::performance::core::PooledRequest> {
        todo!()
    }
    pub fn put_request(&mut self, r: Box<crate::infra::performance::core::PooledRequest>) {
        todo!()
    }
    pub fn read_file_at(
        &mut self,
        path: String,
        offset: i64,
        size: isize,
    ) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn write_file_at(
        &mut self,
        path: String,
        offset: i64,
        data: Vec<u8>,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn get_stats(&mut self) -> crate::infra::performance::core::PerformanceStats {
        todo!()
    }
    pub fn io_uring_read(
        &mut self,
        path: String,
        offset: i64,
        size: isize,
    ) -> Result<Vec<u8>, String> {
        todo!()
    }
    pub fn io_uring_write(
        &mut self,
        path: String,
        offset: i64,
        data: Vec<u8>,
    ) -> Result<(), String> {
        todo!()
    }
    pub fn close(&mut self) {
        todo!()
    }
}

impl FdCache {
    pub fn get_or_open(
        &mut self,
        path: String,
        flags: isize,
        mode: isize,
    ) -> Result<isize, String> {
        todo!()
    }
    pub fn evict_oldest(&mut self) {
        todo!()
    }
    pub fn close_all(&mut self) {
        todo!()
    }
}

pub struct FdCache {
    pub entries: std::collections::HashMap<String, serde_json::Value>,
    pub mu: std::sync::Mutex<()>,
    pub max_size: isize,
}

pub struct LinuxPerformanceEngine {
    pub generic: crate::infra::performance::engines::GenericPerformanceEngine,
    pub io_ring_available: bool,
    pub io_ring: crate::infra::performance::engines::IoUring,
    pub ops_count: i64,
    pub fd_cache: FdCache,
}
