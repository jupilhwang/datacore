// @generated from src/infra/performance/core/config.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct PerformanceConfig {
    pub buffer_pool_max_tiny: i32,
    pub buffer_pool_max_small: i32,
    pub buffer_pool_max_medium: i32,
    pub buffer_pool_max_large: i32,
    pub buffer_pool_max_huge: i32,
    pub buffer_pool_prewarm: bool,
    pub record_pool_max_size: i32,
    pub batch_pool_max_size: i32,
    pub request_pool_max_size: i32,
    pub enable_buffer_pooling: bool,
    pub enable_object_pooling: bool,
    pub enable_zero_copy: bool,
    pub enable_linux_optimizations: bool,
}

pub struct PerformanceStats {
    pub engine_name: String,
    pub buffer_hits: u64,
    pub buffer_misses: u64,
    pub ops_count: u64,
}
