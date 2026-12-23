// NUMA abstraction with portable single-node fallback.

impl NumaBufferPool {
    pub fn get_buffer(&mut self) -> Option<NumaMemory> {
        let node = if self.topology.local_node >= 0 {
            self.topology.local_node
        } else {
            0
        };
        self.get_from_node(node)
    }
    pub fn get_from_node(&mut self, node: isize) -> Option<NumaMemory> {
        for np in self.node_pools.iter_mut() {
            if np.node == node {
                if let Some(mem) = np.buffers.pop() {
                    self.stats.cache_hits += 1;
                    return Some(mem);
                }
                self.stats.cache_misses += 1;
                let mem = numa_alloc(np.buf_size, node);
                self.stats.allocations_total += 1;
                self.stats.allocations_local += 1;
                self.stats.bytes_allocated += np.buf_size as u64;
                return Some(mem);
            }
        }
        None
    }
    pub fn put_buffer(&mut self, mem: NumaMemory) {
        for np in self.node_pools.iter_mut() {
            if np.node == mem.node {
                if (np.buffers.len() as isize) < np.available.len() as isize {
                    np.buffers.push(mem);
                }
                return;
            }
        }
    }
    pub fn get_stats(&self) -> NumaPoolStats {
        NumaPoolStats {
            allocations_total: self.stats.allocations_total,
            allocations_local: self.stats.allocations_local,
            allocations_remote: self.stats.allocations_remote,
            bytes_allocated: self.stats.bytes_allocated,
            cache_hits: self.stats.cache_hits,
            cache_misses: self.stats.cache_misses,
        }
    }
    pub fn close(&mut self) {
        for np in self.node_pools.iter_mut() {
            for mem in np.buffers.drain(..) {
                numa_free(mem);
            }
        }
    }
}

impl NumaArray {
    pub fn close(&self) {
        let _ = &self.memory;
    }
    pub fn get_ptr(&self) -> serde_json::Value {
        self.memory.ptr.clone()
    }
    pub fn get_node(&self) -> isize {
        self.memory.node
    }
}

#[derive(Clone, Debug)]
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
    NumaCapabilities {
        has_numa: false,
        has_node_binding: false,
        has_cpu_binding: false,
        has_interleave: false,
        has_local_alloc: true,
        platform_name: std::env::consts::OS.to_string(),
    }
}

pub fn get_numa_topology() -> NumaTopology {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get() as isize)
        .unwrap_or(1);
    NumaTopology {
        available: false,
        node_count: 1,
        cpu_count: cpus,
        nodes: vec![serde_json::json!({"node": 0, "cpus": cpus})],
        local_node: 0,
    }
}

pub fn get_current_node() -> isize {
    0
}

pub fn get_total_memory() -> i64 {
    0
}

pub fn get_free_memory() -> i64 {
    0
}

#[derive(Clone, Debug)]
pub struct NumaMemory {
    pub ptr: serde_json::Value,
    pub size: usize,
    pub node: isize,
    pub policy: NumaPolicy,
    pub is_numa: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumaPolicy {
    default_policy,
    local,
    preferred,
    bind,
    interleaved,
}

pub fn numa_alloc(size: usize, node: isize) -> NumaMemory {
    NumaMemory {
        ptr: serde_json::json!({"size": size, "node": node}),
        size,
        node,
        policy: NumaPolicy::default_policy,
        is_numa: false,
    }
}

pub fn numa_alloc_local(size: usize) -> NumaMemory {
    let mut mem = numa_alloc(size, get_current_node());
    mem.policy = NumaPolicy::local;
    mem
}

pub fn numa_alloc_interleaved(size: usize) -> NumaMemory {
    let mut mem = numa_alloc(size, 0);
    mem.policy = NumaPolicy::interleaved;
    mem
}

pub fn numa_alloc_fallback(size: usize) -> NumaMemory {
    numa_alloc(size, 0)
}

pub fn numa_free(_mem: NumaMemory) {}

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

#[derive(Clone, Debug, Default)]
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
    let topology = get_numa_topology();
    let mut node_pools = Vec::new();
    for node in 0..topology.node_count.max(1) {
        node_pools.push(NodePool {
            node,
            buffers: Vec::new(),
            available: vec![0; config.buffers_per_node.max(0) as usize],
            buf_size: config.buffer_size,
        });
    }
    NumaBufferPool {
        node_pools,
        topology,
        stats: NumaPoolStats::default(),
    }
}

pub fn bind_to_node(_node: isize) -> bool {
    false
}

pub fn set_preferred_node(_node: isize) {}

pub fn set_local_alloc() {}

pub struct NumaArray {
    pub memory: NumaMemory,
    pub len: isize,
    pub cap: isize,
}

pub fn new_numa_array(cap: isize, elem_size: isize) -> NumaArray {
    new_numa_array_on_node(cap, elem_size, get_current_node())
}

pub fn new_numa_array_on_node(cap: isize, elem_size: isize, node: isize) -> NumaArray {
    let size = (cap.max(0) * elem_size.max(0)) as usize;
    NumaArray {
        memory: numa_alloc(size, node),
        len: 0,
        cap,
    }
}
