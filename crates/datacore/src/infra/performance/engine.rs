// DataCore Rust implementation.

pub type PerformanceConfig = crate::infra::performance::core::PerformanceConfig;

pub type PerformanceStats = crate::infra::performance::core::PerformanceStats;

pub trait PerformanceEngine {
    fn name(&mut self) -> String;
    fn init(
        &mut self,
        config: crate::infra::performance::core::PerformanceConfig,
    ) -> Result<(), String>;
    fn get_buffer(&mut self, size: isize) -> Box<crate::infra::performance::core::Buffer>;
    fn put_buffer(&mut self, buf: Box<crate::infra::performance::core::Buffer>);
    fn get_record(&mut self) -> Box<crate::infra::performance::core::PooledRecord>;
    fn put_record(&mut self, r: Box<crate::infra::performance::core::PooledRecord>);
    fn get_batch(&mut self) -> Box<crate::infra::performance::core::PooledRecordBatch>;
    fn put_batch(&mut self, b: Box<crate::infra::performance::core::PooledRecordBatch>);
    fn get_request(&mut self) -> Box<crate::infra::performance::core::PooledRequest>;
    fn put_request(&mut self, r: Box<crate::infra::performance::core::PooledRequest>);
    fn read_file_at(&mut self, path: String, offset: i64, size: isize) -> Result<Vec<u8>, String>;
    fn write_file_at(&mut self, path: String, offset: i64, data: Vec<u8>) -> Result<(), String>;
    fn get_stats(&mut self) -> crate::infra::performance::core::PerformanceStats;
    fn close(&mut self);
}
