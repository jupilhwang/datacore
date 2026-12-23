// Bounded worker pool with NUMA awareness metadata.

impl WorkerPool {
    pub fn acquire(&mut self) -> bool {
        self.try_acquire()
    }
    pub fn try_acquire(&mut self) -> bool {
        if !self.running {
            return false;
        }
        if self.metrics.active_workers >= self.config.max_workers {
            self.metrics.total_rejected += 1;
            return false;
        }
        self.metrics.active_workers += 1;
        if self.metrics.active_workers > self.metrics.peak_workers {
            self.metrics.peak_workers = self.metrics.active_workers;
        }
        self.metrics.total_acquired += 1;
        self.bind_worker_to_numa();
        true
    }
    pub fn release(&mut self) {
        self.metrics.active_workers = (self.metrics.active_workers - 1).max(0);
        self.metrics.total_released += 1;
    }
    pub fn update_metrics_on_acquire(&mut self) {
        self.metrics.total_acquired += 1;
    }
    pub fn get_metrics(&mut self) -> WorkerPoolMetrics {
        self.metrics.clone()
    }
    pub fn active_count(&mut self) -> isize {
        self.metrics.active_workers
    }
    pub fn available_slots(&mut self) -> isize {
        (self.config.max_workers - self.metrics.active_workers).max(0)
    }
    pub fn shutdown(&mut self) {
        self.running = false;
    }
    pub fn is_running(&self) -> bool {
        self.running
    }
    pub fn bind_worker_to_numa(&mut self) {
        if !self.config.numa_aware || !self.config.numa_bind_workers {
            return;
        }
        let node = if self.numa_node_count > 0 {
            (self.next_numa_node % self.numa_node_count as i64) as isize
        } else {
            0
        };
        self.next_numa_node = self.next_numa_node.wrapping_add(1);
        if bind_thread_to_numa_node(node) {
            self.metrics.numa_bindings += 1;
        } else {
            self.metrics.numa_binding_fails += 1;
        }
    }
}

impl WorkerGuard {
    pub fn release(&mut self) {
        if !self.released {
            self.pool.release();
            self.released = true;
        }
    }
}

#[derive(Clone, Debug)]
pub struct WorkerPoolConfig {
    pub max_workers: isize,
    pub queue_size: isize,
    pub acquire_timeout: isize,
    pub metrics_interval: isize,
    pub numa_aware: bool,
    pub numa_bind_workers: bool,
}

#[derive(Clone, Debug, Default)]
pub struct WorkerPoolMetrics {
    pub active_workers: isize,
    pub peak_workers: isize,
    pub queued_connections: isize,
    pub total_acquired: u64,
    pub total_released: u64,
    pub total_timeouts: u64,
    pub total_rejected: u64,
    pub numa_bindings: i64,
    pub numa_binding_fails: i64,
}

pub struct WorkerPool {
    pub config: WorkerPoolConfig,
    pub semaphore: std::sync::mpsc::Sender<bool>,
    pub metrics: WorkerPoolMetrics,
    pub metrics_lock: std::sync::Mutex<()>,
    pub running: bool,
    pub numa_node_count: isize,
    pub next_numa_node: i64,
}

pub fn new_worker_pool(config: WorkerPoolConfig) -> Box<WorkerPool> {
    let (tx, _rx) = std::sync::mpsc::channel();
    Box::new(WorkerPool {
        config,
        semaphore: tx,
        metrics: WorkerPoolMetrics::default(),
        metrics_lock: std::sync::Mutex::new(()),
        running: true,
        numa_node_count: get_numa_node_count(),
        next_numa_node: 0,
    })
}

pub struct WorkerGuard {
    pub pool: Box<WorkerPool>,
    pub released: bool,
}

pub fn new_worker_guard(pool: WorkerPool) -> WorkerGuard {
    WorkerGuard {
        pool: Box::new(pool),
        released: false,
    }
}

pub fn get_numa_node_count() -> isize {
    1
}

pub fn bind_thread_to_numa_node(_node: isize) -> bool {
    true
}
