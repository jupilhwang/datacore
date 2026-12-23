// Linux performance engine wrapper (portable fallback behavior).

use std::os::unix::io::AsRawFd;

impl LinuxPerformanceEngine {
    pub fn name(&self) -> String {
        "linux".to_string()
    }
    pub fn init(
        &mut self,
        config: crate::infra::performance::core::PerformanceConfig,
    ) -> Result<(), String> {
        self.generic.init(config)?;
        self.ops_count = 0;
        Ok(())
    }
    pub fn get_buffer(&mut self, size: isize) -> Box<crate::infra::performance::core::Buffer> {
        self.generic.get_buffer(size)
    }
    pub fn put_buffer(&mut self, buf: Box<crate::infra::performance::core::Buffer>) {
        self.generic.put_buffer(buf)
    }
    pub fn get_record(&mut self) -> Box<crate::infra::performance::core::PooledRecord> {
        self.generic.get_record()
    }
    pub fn put_record(&mut self, r: Box<crate::infra::performance::core::PooledRecord>) {
        self.generic.put_record(r)
    }
    pub fn get_batch(&mut self) -> Box<crate::infra::performance::core::PooledRecordBatch> {
        self.generic.get_batch()
    }
    pub fn put_batch(&mut self, b: Box<crate::infra::performance::core::PooledRecordBatch>) {
        self.generic.put_batch(b)
    }
    pub fn get_request(&mut self) -> Box<crate::infra::performance::core::PooledRequest> {
        self.generic.get_request()
    }
    pub fn put_request(&mut self, r: Box<crate::infra::performance::core::PooledRequest>) {
        self.generic.put_request(r)
    }
    pub fn read_file_at(
        &mut self,
        path: String,
        offset: i64,
        size: isize,
    ) -> Result<Vec<u8>, String> {
        self.generic.read_file_at(path, offset, size)
    }
    pub fn write_file_at(
        &mut self,
        path: String,
        offset: i64,
        data: Vec<u8>,
    ) -> Result<(), String> {
        self.generic.write_file_at(path, offset, data)
    }
    pub fn get_stats(&mut self) -> crate::infra::performance::core::PerformanceStats {
        let mut stats = self.generic.get_stats();
        stats.engine_name = self.name();
        stats.ops_count = self.ops_count.max(0) as u64;
        stats
    }
    pub fn io_uring_read(
        &mut self,
        path: String,
        offset: i64,
        size: isize,
    ) -> Result<Vec<u8>, String> {
        self.ops_count += 1;
        self.read_file_at(path, offset, size)
    }
    pub fn io_uring_write(
        &mut self,
        path: String,
        offset: i64,
        data: Vec<u8>,
    ) -> Result<(), String> {
        self.ops_count += 1;
        self.write_file_at(path, offset, data)
    }
    pub fn close(&mut self) {
        self.generic.close();
        self.fd_cache.close_all();
    }
}

impl FdCache {
    pub fn get_or_open(
        &mut self,
        path: String,
        flags: isize,
        mode: isize,
    ) -> Result<isize, String> {
        if let Some(entry) = self.entries.get(&path) {
            if let Some(fd) = entry.get("fd").and_then(|x| x.as_i64()) {
                return Ok(fd as isize);
            }
        }
        if self.entries.len() as isize >= self.max_size.max(1) {
            self.evict_oldest();
        }
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(flags & 1 != 0)
            .create(flags & 2 != 0)
            .open(&path)
            .map_err(|e| format!("open {} failed: {}", path, e))?;
        let fd = file.as_raw_fd() as isize;
        std::mem::forget(file);
        self.entries.insert(
            path,
            serde_json::json!({"fd": fd, "flags": flags, "mode": mode}),
        );
        Ok(fd)
    }
    pub fn evict_oldest(&mut self) {
        if let Some(key) = self.entries.keys().next().cloned() {
            if let Some(entry) = self.entries.remove(&key) {
                if let Some(fd) = entry.get("fd").and_then(|x| x.as_i64()) {
                    if fd >= 0 {
                        unsafe {
                            let _ = std::fs::File::from_raw_fd(fd as i32);
                        }
                    }
                }
            }
        }
    }
    pub fn close_all(&mut self) {
        let keys: Vec<String> = self.entries.keys().cloned().collect();
        for k in keys {
            if let Some(entry) = self.entries.remove(&k) {
                if let Some(fd) = entry.get("fd").and_then(|x| x.as_i64()) {
                    if fd >= 0 {
                        unsafe {
                            let _ = std::fs::File::from_raw_fd(fd as i32);
                        }
                    }
                }
            }
        }
    }
}

use std::os::unix::io::FromRawFd;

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
