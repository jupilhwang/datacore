// @generated from src/infra/performance/engine.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub type PerformanceConfig = crate::infra::performance::core::PerformanceConfig;

pub type PerformanceStats = crate::infra::performance::core::PerformanceStats;

pub trait PerformanceEngine {
    fn name(&mut self) -> String
    where
        Self: Sized;
    fn init(
        &mut self,
        config: crate::infra::performance::core::PerformanceConfig,
    ) -> Result<(), String>
    where
        Self: Sized;
    fn get_buffer(&mut self, size: isize) -> Box<crate::infra::performance::core::Buffer>
    where
        Self: Sized;
    fn put_buffer(&mut self, buf: Box<crate::infra::performance::core::Buffer>)
    where
        Self: Sized;
    fn get_record(&mut self) -> Box<crate::infra::performance::core::PooledRecord>
    where
        Self: Sized;
    fn put_record(&mut self, r: Box<crate::infra::performance::core::PooledRecord>)
    where
        Self: Sized;
    fn get_batch(&mut self) -> Box<crate::infra::performance::core::PooledRecordBatch>
    where
        Self: Sized;
    fn put_batch(&mut self, b: Box<crate::infra::performance::core::PooledRecordBatch>)
    where
        Self: Sized;
    fn get_request(&mut self) -> Box<crate::infra::performance::core::PooledRequest>
    where
        Self: Sized;
    fn put_request(&mut self, r: Box<crate::infra::performance::core::PooledRequest>)
    where
        Self: Sized;
    fn read_file_at(&mut self, path: String, offset: i64, size: isize) -> Result<Vec<u8>, String>
    where
        Self: Sized;
    fn write_file_at(&mut self, path: String, offset: i64, data: Vec<u8>) -> Result<(), String>
    where
        Self: Sized;
    fn get_stats(&mut self) -> crate::infra::performance::core::PerformanceStats
    where
        Self: Sized;
    fn close(&mut self)
    where
        Self: Sized;
}
