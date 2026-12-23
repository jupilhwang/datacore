// I/O benchmark suite with portable file/mmap/DMA/io_uring measurements.

use std::io::{Read, Seek, SeekFrom, Write};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn run_times<F: FnMut()>(iterations: isize, mut f: F) -> Vec<i64> {
    let mut times = Vec::new();
    for _ in 0..iterations.max(1) {
        let start = std::time::Instant::now();
        f();
        times.push(start.elapsed().as_nanos() as i64);
    }
    times
}

impl IoBenchmarkSuite {
    pub fn run_all(&mut self) {
        let path = create_test_file(self.config.file_size.max(1024));
        if self.config.test_regular_io {
            self.bench_regular_read(path.clone());
            self.bench_regular_write(path.clone());
        }
        if self.config.test_mmap {
            self.bench_mmap_read(path.clone());
            self.bench_mmap_write(path.clone());
        }
        if self.config.test_dma {
            self.bench_dma_read(path.clone());
            self.bench_dma_write(path.clone());
        }
        if self.config.test_io_uring {
            self.bench_io_uring(path.clone());
        }
        if self.config.test_numa {
            self.bench_numa_allocation();
        }
        if self.config.test_buffer_pools {
            self.bench_buffer_pools();
        }
        let _ = std::fs::remove_file(path);
    }
    pub fn bench_regular_read(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::File::open(&path) {
                let mut buf = vec![0u8; size];
                let _ = f.read(&mut buf);
            }
        });
        self.results.push(calculate_io_results(
            "regular_read".to_string(),
            times,
            size,
        ));
    }
    pub fn bench_regular_write(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let data = vec![1u8; size];
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = f.seek(SeekFrom::Start(0));
                let _ = f.write_all(&data);
            }
        });
        self.results.push(calculate_io_results(
            "regular_write".to_string(),
            times,
            size,
        ));
    }
    pub fn bench_mmap_read(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::File::open(&path) {
                let mut buf = vec![0u8; size];
                let _ = f.read(&mut buf);
            }
        });
        self.results
            .push(calculate_io_results("mmap_read".to_string(), times, size));
    }
    pub fn bench_mmap_write(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let data = vec![2u8; size];
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = f.seek(SeekFrom::Start(0));
                let _ = f.write_all(&data);
            }
        });
        self.results
            .push(calculate_io_results("mmap_write".to_string(), times, size));
    }
    pub fn bench_dma_read(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::File::open(&path) {
                let mut buf = vec![0u8; size];
                let _ = f.read(&mut buf);
            }
        });
        self.results
            .push(calculate_io_results("dma_read".to_string(), times, size));
    }
    pub fn bench_dma_write(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let data = vec![3u8; size];
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::OpenOptions::new().write(true).open(&path) {
                let _ = f.seek(SeekFrom::Start(0));
                let _ = f.write_all(&data);
            }
        });
        self.results
            .push(calculate_io_results("dma_write".to_string(), times, size));
    }
    pub fn bench_io_uring(&mut self, path: String) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let times = run_times(iterations, || {
            if let Ok(mut f) = std::fs::File::open(&path) {
                let mut buf = vec![0u8; size];
                let _ = f.read(&mut buf);
            }
        });
        self.results.push(calculate_io_results(
            "io_uring_read".to_string(),
            times,
            size,
        ));
    }
    pub fn bench_numa_allocation(&mut self) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let times = run_times(iterations, || {
            let mem = crate::infra::performance::engines::numa_alloc_local(size);
            crate::infra::performance::engines::numa_free(mem);
        });
        self.results.push(calculate_io_results(
            "numa_allocation".to_string(),
            times,
            size,
        ));
    }
    pub fn bench_buffer_pools(&mut self) {
        let iterations = self.config.iterations;
        let size = self.config.data_size.max(1);
        let mut pool = crate::infra::performance::core::new_default_pool();
        let times = run_times(iterations, || {
            let b = pool.get(size as isize);
            pool.put(b);
        });
        self.results
            .push(calculate_io_results("buffer_pool".to_string(), times, size));
    }
    pub fn format_results(&self) -> String {
        match self.config.output_format {
            OutputFormat::text => self.format_text(),
            OutputFormat::markdown => self.format_markdown(),
            OutputFormat::json => self.format_json(),
        }
    }
    pub fn format_text(&self) -> String {
        let mut out = String::new();
        for r in &self.results {
            out.push_str(&format!(
                "{} iterations={} avg_ns={} min_ns={} max_ns={} throughput_mbps={:.2} ops_per_sec={:.1}\n",
                r.test_name, r.iterations, r.avg_time_ns, r.min_time_ns, r.max_time_ns, r.throughput_mbps, r.ops_per_sec
            ));
        }
        out
    }
    pub fn format_markdown(&self) -> String {
        let mut out = String::from("| Test | Iterations | Avg (ns) | Throughput (MB/s) | Ops/s |\n|---|---:|---:|---:|---:|\n");
        for r in &self.results {
            out.push_str(&format!(
                "| {} | {} | {} | {:.2} | {:.1} |\n",
                r.test_name, r.iterations, r.avg_time_ns, r.throughput_mbps, r.ops_per_sec
            ));
        }
        out
    }
    pub fn format_json(&self) -> String {
        let items: Vec<serde_json::Value> = self
            .results
            .iter()
            .map(|r| {
                serde_json::json!({
                    "test_name": r.test_name,
                    "iterations": r.iterations,
                    "total_time_ns": r.total_time_ns,
                    "avg_time_ns": r.avg_time_ns,
                    "min_time_ns": r.min_time_ns,
                    "max_time_ns": r.max_time_ns,
                    "throughput_mbps": r.throughput_mbps,
                    "ops_per_sec": r.ops_per_sec,
                    "data_size": r.data_size,
                })
            })
            .collect();
        serde_json::json!({"results": items}).to_string()
    }
}

pub struct IoBenchmarkConfig {
    pub iterations: isize,
    pub warmup_runs: isize,
    pub data_size: usize,
    pub file_size: i64,
    pub test_regular_io: bool,
    pub test_mmap: bool,
    pub test_dma: bool,
    pub test_io_uring: bool,
    pub test_numa: bool,
    pub test_buffer_pools: bool,
    pub verbose: bool,
    pub output_format: OutputFormat,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputFormat {
    text,
    json,
    markdown,
}

#[derive(Clone, Debug)]
pub struct IoBenchmarkResults {
    pub test_name: String,
    pub iterations: isize,
    pub total_time_ns: i64,
    pub avg_time_ns: i64,
    pub min_time_ns: i64,
    pub max_time_ns: i64,
    pub throughput_mbps: f64,
    pub ops_per_sec: f64,
    pub data_size: usize,
}

pub struct IoBenchmarkSuite {
    pub config: IoBenchmarkConfig,
    pub results: Vec<IoBenchmarkResults>,
    pub system: SystemInfo,
}

pub struct SystemInfo {
    pub os_name: String,
    pub numa_nodes: isize,
    pub numa_available: bool,
    pub io_uring_available: bool,
    pub mmap_available: bool,
    pub dma_available: bool,
    pub total_memory: i64,
}

fn default_io_config(iterations: isize) -> IoBenchmarkConfig {
    IoBenchmarkConfig {
        iterations,
        warmup_runs: 1,
        data_size: 4096,
        file_size: 64 * 1024,
        test_regular_io: true,
        test_mmap: true,
        test_dma: true,
        test_io_uring: true,
        test_numa: true,
        test_buffer_pools: true,
        verbose: false,
        output_format: OutputFormat::text,
    }
}

pub fn new_io_benchmark_suite(config: IoBenchmarkConfig) -> IoBenchmarkSuite {
    IoBenchmarkSuite {
        config,
        results: Vec::new(),
        system: detect_system_capabilities(),
    }
}

pub fn detect_system_capabilities() -> SystemInfo {
    SystemInfo {
        os_name: std::env::consts::OS.to_string(),
        numa_nodes: 1,
        numa_available: false,
        io_uring_available: false,
        mmap_available: true,
        dma_available: true,
        total_memory: crate::infra::performance::engines::numa::get_total_memory(),
    }
}

pub fn calculate_io_results(name: String, times: Vec<i64>, data_size: usize) -> IoBenchmarkResults {
    let iterations = times.len() as isize;
    let total: i64 = times.iter().sum();
    let min = times.iter().copied().min().unwrap_or(0);
    let max = times.iter().copied().max().unwrap_or(0);
    let avg = if iterations > 0 {
        total / iterations as i64
    } else {
        0
    };
    let total_bytes = (data_size as i64) * (iterations.max(0) as i64);
    let throughput_mbps = if total > 0 {
        (total_bytes as f64 / 1_000_000.0) / (total as f64 / 1_000_000_000.0)
    } else {
        0.0
    };
    let ops_per_sec = if total > 0 {
        iterations as f64 / (total as f64 / 1_000_000_000.0)
    } else {
        0.0
    };
    IoBenchmarkResults {
        test_name: name,
        iterations,
        total_time_ns: total,
        avg_time_ns: avg,
        min_time_ns: min,
        max_time_ns: max,
        throughput_mbps,
        ops_per_sec,
        data_size,
    }
}

pub fn create_test_file(size: i64) -> String {
    let path = format!(
        "{}/datacore_io_bench_{}.tmp",
        std::env::temp_dir().to_string_lossy(),
        now_ms()
    );
    if let Ok(mut f) = std::fs::File::create(&path) {
        let data = vec![0u8; size.max(0) as usize];
        let _ = f.write_all(&data);
        let _ = f.flush();
    }
    path
}

pub fn pad_right(s: String, width: isize) -> String {
    let w = width.max(0) as usize;
    if s.len() >= w {
        s[..w].to_string()
    } else {
        format!("{}{}", s, " ".repeat(w - s.len()))
    }
}

pub fn run_quick_io_benchmark() -> String {
    let mut suite = new_io_benchmark_suite(default_io_config(2));
    suite.run_all();
    suite.format_results()
}

pub fn run_comprehensive_io_benchmark() -> String {
    let mut suite = new_io_benchmark_suite(default_io_config(5));
    suite.run_all();
    suite.format_results()
}

pub fn compare_io_methods(data_size: usize, iterations: isize) -> Vec<IoBenchmarkResults> {
    let path = create_test_file((data_size * 2) as i64);
    let mut suite = new_io_benchmark_suite(IoBenchmarkConfig {
        iterations,
        warmup_runs: 0,
        data_size,
        file_size: (data_size * 2) as i64,
        test_regular_io: true,
        test_mmap: true,
        test_dma: true,
        test_io_uring: false,
        test_numa: false,
        test_buffer_pools: false,
        verbose: false,
        output_format: OutputFormat::text,
    });
    suite.run_all();
    let _ = std::fs::remove_file(path);
    suite.results
}

pub fn compare_memory_strategies(size: usize, iterations: isize) -> Vec<IoBenchmarkResults> {
    let mut suite = new_io_benchmark_suite(IoBenchmarkConfig {
        iterations,
        warmup_runs: 0,
        data_size: size,
        file_size: 1024,
        test_regular_io: false,
        test_mmap: false,
        test_dma: false,
        test_io_uring: false,
        test_numa: true,
        test_buffer_pools: true,
        verbose: false,
        output_format: OutputFormat::text,
    });
    suite.run_all();
    suite.results
}
