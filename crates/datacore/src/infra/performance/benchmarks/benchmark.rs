// Microbenchmark suite for pools and performance manager.

use crate::infra::performance::core::default_performance_config;

fn run_times<F: FnMut()>(warmup: isize, iterations: isize, mut f: F) -> Vec<i64> {
    for _ in 0..warmup.max(0) {
        f();
    }
    let mut times = Vec::with_capacity(iterations.max(1) as usize);
    for _ in 0..iterations.max(1) {
        let start = std::time::Instant::now();
        f();
        times.push(start.elapsed().as_nanos() as i64);
    }
    times
}

impl BenchmarkSuite {
    fn record(&mut self, name: &str, times: Vec<i64>) -> BenchmarkResult {
        let result = self.calculate_result(name.to_string(), times);
        self.results.push(result.clone());
        result
    }

    pub fn benchmark_buffer_pool_allocation(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let b = manager.get_buffer(512);
                manager.put_buffer(b);
            })
        };
        self.record("buffer_pool_allocation", times)
    }
    pub fn benchmark_buffer_pool_vs_heap(&mut self) -> Vec<BenchmarkResult> {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let pooled_times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let b = manager.get_buffer(512);
                manager.put_buffer(b);
            })
        };
        let pooled = self.record("buffer_pool", pooled_times);
        let heap_times = run_times(w, i, || {
            let v = vec![0u8; 512];
            std::hint::black_box(v);
        });
        let heap = self.record("heap_allocation", heap_times);
        vec![pooled, heap]
    }
    pub fn benchmark_buffer_pool_hit_rate(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let b = manager.get_buffer(512);
                manager.put_buffer(b);
            })
        };
        self.record("buffer_pool_hit_rate", times)
    }
    pub fn benchmark_record_pool(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let r = manager.get_record();
                manager.put_record(r);
            })
        };
        self.record("record_pool", times)
    }
    pub fn benchmark_batch_pool(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let b = manager.get_batch();
                manager.put_batch(b);
            })
        };
        self.record("batch_pool", times)
    }
    pub fn benchmark_request_pool(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let r = manager.get_request();
                manager.put_request(r);
            })
        };
        self.record("request_pool", times)
    }
    pub fn benchmark_request_response_cycle(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let mut req = manager.get_request();
                req.api_key = 3;
                req.payload = vec![1, 2, 3];
                let resp = manager.get_buffer(256);
                manager.put_buffer(resp);
                manager.put_request(req);
            })
        };
        self.record("request_response_cycle", times)
    }
    pub fn benchmark_connection_lifecycle(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let buf = manager.get_buffer(1024);
                manager.put_buffer(buf);
            })
        };
        self.record("connection_lifecycle", times)
    }
    pub fn benchmark_storage_operations(&mut self) -> BenchmarkResult {
        let (w, i) = (
            self.config.warmup_iterations,
            self.config.benchmark_iterations,
        );
        let times = {
            let manager = &mut self.manager;
            run_times(w, i, || {
                let r = manager.get_record();
                manager.put_record(r);
                let b = manager.get_batch();
                manager.put_batch(b);
            })
        };
        self.record("storage_operations", times)
    }
    pub fn calculate_result(&self, name: String, times: Vec<i64>) -> BenchmarkResult {
        let iterations = times.len() as isize;
        let total: i64 = times.iter().sum();
        let min = times.iter().copied().min().unwrap_or(0);
        let max = times.iter().copied().max().unwrap_or(0);
        let avg = if iterations > 0 {
            total / iterations as i64
        } else {
            0
        };
        let ops_per_second = if total > 0 {
            iterations as f64 / (total as f64 / 1_000_000_000.0)
        } else {
            0.0
        };
        BenchmarkResult {
            name,
            iterations,
            total_time_ns: total,
            avg_time_ns: avg,
            min_time_ns: min,
            max_time_ns: max,
            ops_per_second,
            memory_saved: 0,
        }
    }
    pub fn run_all(&mut self) -> Vec<BenchmarkResult> {
        let _ = self.benchmark_buffer_pool_allocation();
        let _ = self.benchmark_buffer_pool_vs_heap();
        let _ = self.benchmark_buffer_pool_hit_rate();
        let _ = self.benchmark_record_pool();
        let _ = self.benchmark_batch_pool();
        let _ = self.benchmark_request_pool();
        let _ = self.benchmark_request_response_cycle();
        let _ = self.benchmark_connection_lifecycle();
        let _ = self.benchmark_storage_operations();
        self.results.clone()
    }
    pub fn print_results(&mut self) {
        for r in &self.results {
            println!(
                "{}: iterations={} avg={}ns min={}ns max={}ns ops/s={:.1}",
                r.name, r.iterations, r.avg_time_ns, r.min_time_ns, r.max_time_ns, r.ops_per_second
            );
        }
    }
}

#[derive(Clone, Debug)]
pub struct BenchmarkConfig {
    pub warmup_iterations: isize,
    pub benchmark_iterations: isize,
    pub buffer_sizes: Vec<isize>,
    pub concurrent_workers: isize,
}

#[derive(Clone, Debug)]
pub struct BenchmarkResult {
    pub name: String,
    pub iterations: isize,
    pub total_time_ns: i64,
    pub avg_time_ns: i64,
    pub min_time_ns: i64,
    pub max_time_ns: i64,
    pub ops_per_second: f64,
    pub memory_saved: i64,
}

pub struct BenchmarkSuite {
    pub config: BenchmarkConfig,
    pub results: Vec<BenchmarkResult>,
    pub manager: Box<crate::infra::performance::PerformanceManager>,
}

pub fn new_benchmark_suite(config: BenchmarkConfig) -> Box<BenchmarkSuite> {
    Box::new(BenchmarkSuite {
        config,
        results: Vec::new(),
        manager: crate::infra::performance::manager::new_performance_manager(
            default_performance_config(),
        ),
    })
}

pub fn run_quick_benchmark() {
    let mut suite = new_benchmark_suite(BenchmarkConfig {
        warmup_iterations: 1,
        benchmark_iterations: 5,
        buffer_sizes: vec![256, 1024],
        concurrent_workers: 1,
    });
    suite.run_all();
}
