// Integration helpers for request/response/connection buffers and record pools.

use crate::infra::performance::core::{Buffer, PooledRecord, PooledRecordBatch};
use crate::infra::performance::PerformanceManager;

static INTEGRATION_METRICS: std::sync::Mutex<IntegrationMetrics> =
    std::sync::Mutex::new(IntegrationMetrics {
        request_buffers_allocated: 0,
        response_buffers_allocated: 0,
        connection_buffers_active: 0,
        storage_records_pooled: 0,
        fetch_zero_copy_count: 0,
    });

fn new_manager() -> Box<PerformanceManager> {
    crate::infra::performance::manager::new_performance_manager(
        crate::infra::performance::core::config::default_performance_config(),
    )
}

impl RequestBuffer {
    pub fn data(&self) -> Vec<u8> {
        self.buffer.bytes()
    }
    pub fn resize(&mut self, new_size: isize) {
        if new_size > self.buffer.cap {
            self.buffer.cap = new_size;
        }
        self.buffer.data.resize(new_size.max(0) as usize, 0);
        self.buffer.len = new_size.max(0);
    }
    pub fn release(&mut self) {
        let cap = self.buffer.cap;
        let old = std::mem::replace(&mut self.buffer, self.manager.get_buffer(cap));
        self.manager.put_buffer(old);
    }
}

impl ResponseBuffer {
    pub fn write(&mut self, data: Vec<u8>) {
        self.buffer.write(data);
        self.offset = self.buffer.len;
    }
    pub fn write_i32_be(&mut self, val: i32) {
        self.buffer.write_i32_be(val);
        self.offset = self.buffer.len;
    }
    pub fn write_i16_be(&mut self, val: i16) {
        self.buffer.write(val.to_be_bytes().to_vec());
        self.offset = self.buffer.len;
    }
    pub fn bytes(&self) -> Vec<u8> {
        self.buffer.bytes()
    }
    pub fn len(&self) -> isize {
        self.buffer.len
    }
    pub fn release(&mut self) {
        let cap = self.buffer.cap;
        let old = std::mem::replace(&mut self.buffer, self.manager.get_buffer(cap));
        self.manager.put_buffer(old);
        self.offset = 0;
    }
}

impl ConnectionBuffers {
    pub fn get_read_slice(&self, size: isize) -> Vec<u8> {
        let n = size.max(0) as usize;
        let mut data = self.read_buffer.bytes();
        data.resize(n, 0);
        data
    }
    pub fn get_write_slice(&self, size: isize) -> Vec<u8> {
        let n = size.max(0) as usize;
        let mut data = self.write_buffer.bytes();
        data.resize(n, 0);
        data
    }
    pub fn release(&mut self) {
        self.read_buffer.reset();
        self.write_buffer.reset();
        if let Ok(mut m) = INTEGRATION_METRICS.lock() {
            m.connection_buffers_active = (m.connection_buffers_active - 1).max(0);
        }
    }
}

impl StorageRecordPool {
    pub fn get_record(&mut self) -> Box<PooledRecord> {
        self.manager.get_record()
    }
    pub fn put_record(&mut self, r: Box<PooledRecord>) {
        self.manager.put_record(r);
    }
    pub fn get_batch(&mut self) -> Box<PooledRecordBatch> {
        self.manager.get_batch()
    }
    pub fn put_batch(&mut self, b: Box<PooledRecordBatch>) {
        self.manager.put_batch(b);
    }
}

impl FetchBuffer {
    pub fn set_zero_copy(&mut self, fd: isize, offset: i64, length: isize) {
        self.zero_copy_fd = fd;
        self.zero_copy_off = offset;
        self.zero_copy_len = length;
        if fd >= 0 && length > 0 {
            if let Ok(mut m) = INTEGRATION_METRICS.lock() {
                m.fetch_zero_copy_count += 1;
            }
        }
    }
    pub fn has_zero_copy(&self) -> bool {
        self.zero_copy_fd >= 0 && self.zero_copy_len > 0
    }
    pub fn release(&mut self) {
        self.zero_copy_fd = -1;
        self.zero_copy_off = 0;
        self.zero_copy_len = 0;
        self.buffer.reset();
    }
}

pub fn get_global_performance() -> Box<PerformanceManager> {
    crate::infra::performance::manager::get_global_performance()
}

pub fn init_global_performance(config: crate::infra::performance::PerformanceConfig) {
    crate::infra::performance::manager::init_global_performance(config);
}

pub struct RequestBuffer {
    pub buffer: Box<Buffer>,
    pub manager: Box<PerformanceManager>,
    pub created_at: i64,
}

pub fn new_request_buffer(size: isize) -> Box<RequestBuffer> {
    let mut manager = new_manager();
    let buffer = manager.get_buffer(size);
    if let Ok(mut m) = INTEGRATION_METRICS.lock() {
        m.request_buffers_allocated += 1;
    }
    Box::new(RequestBuffer {
        buffer,
        manager,
        created_at: 0,
    })
}

pub struct ResponseBuffer {
    pub buffer: Box<Buffer>,
    pub manager: Box<PerformanceManager>,
    pub offset: isize,
}

pub fn new_response_buffer(estimated_size: isize) -> Box<ResponseBuffer> {
    let mut manager = new_manager();
    let buffer = manager.get_buffer(estimated_size);
    if let Ok(mut m) = INTEGRATION_METRICS.lock() {
        m.response_buffers_allocated += 1;
    }
    Box::new(ResponseBuffer {
        buffer,
        manager,
        offset: 0,
    })
}

pub struct ConnectionBuffers {
    pub read_buffer: Box<Buffer>,
    pub write_buffer: Box<Buffer>,
    pub manager: Box<PerformanceManager>,
}

pub fn new_connection_buffers(read_size: isize, write_size: isize) -> Box<ConnectionBuffers> {
    let mut manager = new_manager();
    let read_buffer = manager.get_buffer(read_size);
    let write_buffer = manager.get_buffer(write_size);
    if let Ok(mut m) = INTEGRATION_METRICS.lock() {
        m.connection_buffers_active += 1;
    }
    Box::new(ConnectionBuffers {
        read_buffer,
        write_buffer,
        manager,
    })
}

pub struct StorageRecordPool {
    pub manager: Box<PerformanceManager>,
}

pub fn new_storage_record_pool() -> Box<StorageRecordPool> {
    Box::new(StorageRecordPool {
        manager: new_manager(),
    })
}

pub struct FetchBuffer {
    pub buffer: Box<Buffer>,
    pub manager: Box<PerformanceManager>,
    pub zero_copy_fd: isize,
    pub zero_copy_off: i64,
    pub zero_copy_len: isize,
}

pub fn new_fetch_buffer(size: isize) -> Box<FetchBuffer> {
    let mut manager = new_manager();
    let buffer = manager.get_buffer(size);
    Box::new(FetchBuffer {
        buffer,
        manager,
        zero_copy_fd: -1,
        zero_copy_off: 0,
        zero_copy_len: 0,
    })
}

#[derive(Clone, Debug, Default)]
pub struct IntegrationStats {
    pub request_buffers_allocated: u64,
    pub response_buffers_allocated: u64,
    pub connection_buffers_active: isize,
    pub storage_records_pooled: u64,
    pub fetch_zero_copy_count: u64,
    pub perf_stats: crate::infra::performance::PerformanceStats,
}

#[derive(Clone, Debug, Default)]
pub struct IntegrationMetrics {
    pub request_buffers_allocated: u64,
    pub response_buffers_allocated: u64,
    pub connection_buffers_active: isize,
    pub storage_records_pooled: u64,
    pub fetch_zero_copy_count: u64,
}

pub fn get_metrics() -> Box<IntegrationMetrics> {
    let m = INTEGRATION_METRICS.lock().unwrap();
    Box::new(IntegrationMetrics {
        request_buffers_allocated: m.request_buffers_allocated,
        response_buffers_allocated: m.response_buffers_allocated,
        connection_buffers_active: m.connection_buffers_active,
        storage_records_pooled: m.storage_records_pooled,
        fetch_zero_copy_count: m.fetch_zero_copy_count,
    })
}

pub fn get_integration_stats() -> IntegrationStats {
    let m = INTEGRATION_METRICS.lock().unwrap().clone();
    let mut manager = get_global_performance();
    IntegrationStats {
        request_buffers_allocated: m.request_buffers_allocated,
        response_buffers_allocated: m.response_buffers_allocated,
        connection_buffers_active: m.connection_buffers_active,
        storage_records_pooled: m.storage_records_pooled,
        fetch_zero_copy_count: m.fetch_zero_copy_count,
        perf_stats: manager.get_stats(),
    }
}

pub fn with_request_buffer(size: isize, f: Box<dyn Fn(RequestBuffer)>) {
    let buf = new_request_buffer(size);
    f(*buf);
}

pub fn with_response_buffer(size: isize, f: Box<dyn Fn(ResponseBuffer)>) {
    let buf = new_response_buffer(size);
    f(*buf);
}

pub fn allocate_request_buffer(size: isize) -> Box<RequestBuffer> {
    new_request_buffer(size)
}

pub fn allocate_response_buffer(size: isize) -> Box<ResponseBuffer> {
    new_response_buffer(size)
}
