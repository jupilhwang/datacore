// @generated from src/infra/performance/engines/numa.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl NumaBufferPool {
    pub fn get_buffer(&mut self) -> Option<NumaMemory> {
        todo!()
    }
    pub fn get_from_node(&mut self, node: isize) -> Option<NumaMemory> {
        todo!()
    }
    pub fn put_buffer(&mut self, mem: NumaMemory) {
        todo!()
    }
    pub fn get_stats(&self) -> NumaPoolStats {
        todo!()
    }
    pub fn close(&mut self) {
        todo!()
    }
}

impl NumaArray {
    pub fn close(&self) {
        todo!()
    }
    pub fn get_ptr(&self) -> serde_json::Value {
        todo!()
    }
    pub fn get_node(&self) -> isize {
        todo!()
    }
}

pub struct NumaTopology {
    pub available: bool,
    pub node_count: isize,
    pub cpu_count: isize,
    pub nodes: Vec<serde_json::Value>,
    pub local_node: isize,
}

pub struct NumaCapabilities {
    pub has_numa: bool,
    pub has_node_binding: bool,
    pub has_cpu_binding: bool,
    pub has_interleave: bool,
    pub has_local_alloc: bool,
    pub platform_name: String,
}

pub fn get_numa_capabilities() -> NumaCapabilities {
    todo!()
}

pub fn get_numa_topology() -> NumaTopology {
    todo!()
}

pub fn get_current_node() -> isize {
    todo!()
}

pub fn get_total_memory() -> i64 {
    todo!()
}

pub fn get_free_memory() -> i64 {
    todo!()
}

pub struct NumaMemory {
    pub ptr: serde_json::Value,
    pub size: usize,
    pub node: isize,
    pub policy: NumaPolicy,
    pub is_numa: bool,
}

pub enum NumaPolicy {
    default_policy,
    local,
    preferred,
    bind,
    interleaved,
}

pub fn numa_alloc(size: usize, node: isize) -> NumaMemory {
    todo!()
}

pub fn numa_alloc_local(size: usize) -> NumaMemory {
    todo!()
}

pub fn numa_alloc_interleaved(size: usize) -> NumaMemory {
    todo!()
}

pub fn numa_alloc_fallback(size: usize) -> NumaMemory {
    todo!()
}

pub fn numa_free(mem: NumaMemory) {
    todo!()
}

pub struct NumaBufferPool {
    pub node_pools: Vec<NodePool>,
    pub topology: NumaTopology,
    pub stats: NumaPoolStats,
}

pub struct NodePool {
    pub node: isize,
    pub buffers: Vec<NumaMemory>,
    pub available: Vec<isize>,
    pub buf_size: usize,
}

pub struct NumaPoolStats {
    pub allocations_total: u64,
    pub allocations_local: u64,
    pub allocations_remote: u64,
    pub bytes_allocated: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
}

pub struct NumaBufferConfig {
    pub buffer_size: usize,
    pub buffers_per_node: isize,
    pub prefer_local: bool,
}

pub fn new_numa_buffer_pool(config: NumaBufferConfig) -> NumaBufferPool {
    todo!()
}

pub fn bind_to_node(node: isize) -> bool {
    todo!()
}

pub fn set_preferred_node(node: isize) {
    todo!()
}

pub fn set_local_alloc() {
    todo!()
}

pub struct NumaArray {
    pub memory: NumaMemory,
    pub len: isize,
    pub cap: isize,
}

pub fn new_numa_array(cap: isize, elem_size: isize) -> NumaArray {
    todo!()
}

pub fn new_numa_array_on_node(cap: isize, elem_size: isize, node: isize) -> NumaArray {
    todo!()
}
