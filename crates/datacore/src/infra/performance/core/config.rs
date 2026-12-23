// DataCore Rust implementation.

#[derive(Clone, Debug)]
pub struct PerformanceConfig {
    pub buffer_pool_max_tiny: isize,
    pub buffer_pool_max_small: isize,
    pub buffer_pool_max_medium: isize,
    pub buffer_pool_max_large: isize,
    pub buffer_pool_max_huge: isize,
    pub buffer_pool_prewarm: bool,
    pub record_pool_max_size: isize,
    pub batch_pool_max_size: isize,
    pub request_pool_max_size: isize,
    pub enable_buffer_pooling: bool,
    pub enable_object_pooling: bool,
    pub enable_zero_copy: bool,
    pub enable_linux_optimizations: bool,
}

#[derive(Clone, Debug, Default)]
pub struct PerformanceStats {
    pub engine_name: String,
    pub buffer_hits: u64,
    pub buffer_misses: u64,
    pub ops_count: u64,
}

pub fn default_performance_config() -> PerformanceConfig {
    PerformanceConfig {
        buffer_pool_max_tiny: 64,
        buffer_pool_max_small: 32,
        buffer_pool_max_medium: 16,
        buffer_pool_max_large: 8,
        buffer_pool_max_huge: 4,
        buffer_pool_prewarm: false,
        record_pool_max_size: 256,
        batch_pool_max_size: 64,
        request_pool_max_size: 128,
        enable_buffer_pooling: true,
        enable_object_pooling: true,
        enable_zero_copy: false,
        enable_linux_optimizations: false,
    }
}
