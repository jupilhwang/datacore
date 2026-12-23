// Compression metrics (lightweight local metric updates).

use crate::infra::observability::metrics::{Metric, MetricType};
use std::sync::Mutex;

fn metric(name: &str, help: &str, metric_type: MetricType) -> Box<Metric> {
    Box::new(Metric {
        name: name.to_string(),
        help: help.to_string(),
        metric_type,
        labels: std::collections::HashMap::new(),
        value: 0.0,
        count: 0,
        sum: 0.0,
        buckets: Vec::new(),
        mu: Mutex::new(()),
    })
}

impl CompressionMetrics {
    pub fn record_compress(
        &mut self,
        original_size: i64,
        compressed_size: i64,
        duration: i64,
        success: bool,
    ) {
        self.compress_total.value += 1.0;
        self.bytes_compressed.value += original_size as f64;
        if !success {
            self.compress_errors.value += 1.0;
            return;
        }
        let seconds = duration as f64 / 1000.0;
        self.compress_duration.count += 1;
        self.compress_duration.sum += seconds;
        if compressed_size > 0 {
            let ratio = original_size as f64 / compressed_size as f64;
            self.compression_ratio.count += 1;
            self.compression_ratio.sum += ratio;
        }
    }
    pub fn record_decompress(
        &mut self,
        compressed_size: i64,
        _decompressed_size: i64,
        duration: i64,
        success: bool,
    ) {
        self.decompress_total.value += 1.0;
        self.bytes_decompressed.value += compressed_size as f64;
        if !success {
            self.decompress_errors.value += 1.0;
            return;
        }
        let seconds = duration as f64 / 1000.0;
        self.decompress_duration.count += 1;
        self.decompress_duration.sum += seconds;
    }
    pub fn start_compress_timer(&mut self, size: i64) -> CompressionTimer {
        CompressionTimer {
            start_time: now_millis(),
            metrics: Box::new(new_compression_metrics()),
            typ: "compress".to_string(),
            size,
        }
    }
    pub fn start_decompress_timer(&mut self, size: i64) -> CompressionTimer {
        CompressionTimer {
            start_time: now_millis(),
            metrics: Box::new(new_compression_metrics()),
            typ: "decompress".to_string(),
            size,
        }
    }
}

impl CompressionTimer {
    pub fn stop(&mut self, result_size: i64, success: bool) {
        let duration = now_millis() - self.start_time;
        if self.typ == "compress" {
            self.metrics
                .record_compress(self.size, result_size, duration, success);
        } else {
            self.metrics
                .record_decompress(self.size, result_size, duration, success);
        }
    }
}

pub struct CompressionMetrics {
    pub compress_total: Box<crate::infra::observability::Metric>,
    pub decompress_total: Box<crate::infra::observability::Metric>,
    pub compress_errors: Box<crate::infra::observability::Metric>,
    pub decompress_errors: Box<crate::infra::observability::Metric>,
    pub compress_duration: Box<crate::infra::observability::Metric>,
    pub decompress_duration: Box<crate::infra::observability::Metric>,
    pub compression_ratio: Box<crate::infra::observability::Metric>,
    pub bytes_compressed: Box<crate::infra::observability::Metric>,
    pub bytes_decompressed: Box<crate::infra::observability::Metric>,
}

pub fn new_compression_metrics() -> CompressionMetrics {
    CompressionMetrics {
        compress_total: metric(
            "datacore_compression_compress_total",
            "Total compression operations",
            MetricType::counter,
        ),
        decompress_total: metric(
            "datacore_compression_decompress_total",
            "Total decompression operations",
            MetricType::counter,
        ),
        compress_errors: metric(
            "datacore_compression_compress_errors_total",
            "Total compression errors",
            MetricType::counter,
        ),
        decompress_errors: metric(
            "datacore_compression_decompress_errors_total",
            "Total decompression errors",
            MetricType::counter,
        ),
        compress_duration: metric(
            "datacore_compression_compress_duration_seconds",
            "Compression duration in seconds",
            MetricType::histogram,
        ),
        decompress_duration: metric(
            "datacore_compression_decompress_duration_seconds",
            "Decompression duration in seconds",
            MetricType::histogram,
        ),
        compression_ratio: metric(
            "datacore_compression_ratio",
            "Compression ratio (original/compressed)",
            MetricType::histogram,
        ),
        bytes_compressed: metric(
            "datacore_compression_bytes_compressed_total",
            "Total bytes compressed",
            MetricType::counter,
        ),
        bytes_decompressed: metric(
            "datacore_compression_bytes_decompressed_total",
            "Total bytes decompressed",
            MetricType::counter,
        ),
    }
}

pub struct CompressionTimer {
    pub start_time: i64,
    pub metrics: Box<CompressionMetrics>,
    pub typ: String,
    pub size: i64,
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
