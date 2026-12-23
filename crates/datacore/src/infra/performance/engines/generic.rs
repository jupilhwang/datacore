// Generic (portable) performance engine backed by buffer/object pools.

use std::io::{Read, Seek, SeekFrom, Write};

impl GenericPerformanceEngine {
    pub fn name(&self) -> String {
        "generic".to_string()
    }
    pub fn init(
        &mut self,
        config: crate::infra::performance::core::PerformanceConfig,
    ) -> Result<(), String> {
        self.config = config;
        if self.config.buffer_pool_prewarm {
            self.buffer_pool.prewarm();
        }
        Ok(())
    }
    pub fn get_buffer(&mut self, size: isize) -> Box<crate::infra::performance::core::Buffer> {
        self.buffer_pool.get(size)
    }
    pub fn put_buffer(&mut self, buf: Box<crate::infra::performance::core::Buffer>) {
        self.buffer_pool.put(buf);
    }
    pub fn get_record(&mut self) -> Box<crate::infra::performance::core::PooledRecord> {
        self.ops_count += 1;
        self.record_pool.get()
    }
    pub fn put_record(&mut self, r: Box<crate::infra::performance::core::PooledRecord>) {
        self.record_pool.put(r);
    }
    pub fn get_batch(&mut self) -> Box<crate::infra::performance::core::PooledRecordBatch> {
        self.ops_count += 1;
        self.batch_pool.get()
    }
    pub fn put_batch(&mut self, b: Box<crate::infra::performance::core::PooledRecordBatch>) {
        self.batch_pool.put(b);
    }
    pub fn get_request(&mut self) -> Box<crate::infra::performance::core::PooledRequest> {
        self.ops_count += 1;
        self.request_pool.get()
    }
    pub fn put_request(&mut self, r: Box<crate::infra::performance::core::PooledRequest>) {
        self.request_pool.put(r);
    }
    pub fn read_file_at(
        &mut self,
        path: String,
        offset: i64,
        size: isize,
    ) -> Result<Vec<u8>, String> {
        let mut file =
            std::fs::File::open(&path).map_err(|e| format!("open {} failed: {}", path, e))?;
        if offset > 0 {
            file.seek(SeekFrom::Start(offset as u64))
                .map_err(|e| e.to_string())?;
        }
        let mut data = Vec::new();
        if size > 0 {
            data.resize(size as usize, 0);
            let mut read = 0usize;
            while read < size as usize {
                match file.read(&mut data[read..]) {
                    Ok(0) => break,
                    Ok(n) => read += n,
                    Err(e) => return Err(e.to_string()),
                }
            }
            data.truncate(read);
        } else {
            file.read_to_end(&mut data).map_err(|e| e.to_string())?;
        }
        self.ops_count += 1;
        Ok(data)
    }
    pub fn write_file_at(
        &mut self,
        path: String,
        offset: i64,
        data: Vec<u8>,
    ) -> Result<(), String> {
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .open(&path)
            .map_err(|e| format!("open {} failed: {}", path, e))?;
        if offset > 0 {
            file.seek(SeekFrom::Start(offset as u64))
                .map_err(|e| e.to_string())?;
        }
        file.write_all(&data).map_err(|e| e.to_string())?;
        file.flush().map_err(|e| e.to_string())?;
        self.ops_count += 1;
        Ok(())
    }
    pub fn get_stats(&mut self) -> crate::infra::performance::core::PerformanceStats {
        let pool_stats = self.buffer_pool.get_stats();
        crate::infra::performance::core::PerformanceStats {
            engine_name: self.name(),
            buffer_hits: pool_stats.total_hits(),
            buffer_misses: pool_stats.total_misses(),
            ops_count: self.ops_count.max(0) as u64,
        }
    }
    pub fn close(&mut self) {
        self.buffer_pool.tiny_pool.clear();
        self.buffer_pool.small_pool.clear();
        self.buffer_pool.medium_pool.clear();
        self.buffer_pool.large_pool.clear();
        self.buffer_pool.huge_pool.clear();
    }
}

pub struct GenericPerformanceEngine {
    pub buffer_pool: Box<crate::infra::performance::core::BufferPool>,
    pub record_pool: Box<crate::infra::performance::core::RecordPool>,
    pub batch_pool: Box<crate::infra::performance::core::RecordBatchPool>,
    pub request_pool: Box<crate::infra::performance::core::RequestPool>,
    pub config: crate::infra::performance::core::PerformanceConfig,
    pub ops_count: i64,
}
