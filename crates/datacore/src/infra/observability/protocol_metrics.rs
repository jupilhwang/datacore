// Kafka protocol metrics collector.

impl ProtocolMetrics {
    pub fn record_request(
        &mut self,
        api_name: String,
        latency_ms: i64,
        success: bool,
        bytes_received: isize,
        bytes_sent: isize,
    ) {
        let _g = self.lock.lock().unwrap();
        *self.api_requests_total.entry(api_name.clone()).or_insert(0) += 1;
        if !success {
            *self
                .api_requests_failed
                .entry(api_name.clone())
                .or_insert(0) += 1;
            self.errors_total += 1;
        }
        *self.api_latency_sum.entry(api_name.clone()).or_insert(0) += latency_ms;
        *self.api_latency_count.entry(api_name).or_insert(0) += 1;
        self.bytes_received_total += bytes_received as i64;
        self.bytes_sent_total += bytes_sent as i64;
    }
    pub fn reset(&mut self) {
        let _g = self.lock.lock().unwrap();
        self.api_requests_total.clear();
        self.api_requests_failed.clear();
        self.api_latency_sum.clear();
        self.api_latency_count.clear();
        self.errors_total = 0;
        self.bytes_received_total = 0;
        self.bytes_sent_total = 0;
    }
    pub fn get_summary(&mut self) -> String {
        let _g = self.lock.lock().unwrap();
        let mut result = String::from("[Protocol Metrics]\n");
        result.push_str(&format!("  Total Errors: {}\n", self.errors_total));
        result.push_str(&format!(
            "  Bytes: received={}, sent={}\n",
            self.bytes_received_total, self.bytes_sent_total
        ));
        result.push_str("  API Calls:\n");
        let mut names: Vec<&String> = self.api_requests_total.keys().collect();
        names.sort();
        for api_name in names {
            let count = self.api_requests_total[api_name];
            let failed = self.api_requests_failed.get(api_name).copied().unwrap_or(0);
            let success_rate = if count > 0 {
                ((count - failed) as f64 / count as f64) * 100.0
            } else {
                0.0
            };
            let latency_count = self.api_latency_count.get(api_name).copied().unwrap_or(0);
            let avg_latency = if latency_count > 0 {
                self.api_latency_sum.get(api_name).copied().unwrap_or(0) as f64
                    / latency_count as f64
            } else {
                0.0
            };
            result.push_str(&format!(
                "    {}: {} requests, {} failed ({:.1}% success), avg_latency={:.2}ms\n",
                api_name, count, failed, success_rate, avg_latency
            ));
        }
        result
    }
}

pub struct ProtocolMetrics {
    pub api_requests_total: std::collections::HashMap<String, i64>,
    pub api_requests_failed: std::collections::HashMap<String, i64>,
    pub api_latency_sum: std::collections::HashMap<String, i64>,
    pub api_latency_count: std::collections::HashMap<String, i64>,
    pub errors_total: i64,
    pub bytes_received_total: i64,
    pub bytes_sent_total: i64,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_protocol_metrics() -> Box<ProtocolMetrics> {
    Box::new(ProtocolMetrics {
        api_requests_total: std::collections::HashMap::new(),
        api_requests_failed: std::collections::HashMap::new(),
        api_latency_sum: std::collections::HashMap::new(),
        api_latency_count: std::collections::HashMap::new(),
        errors_total: 0,
        bytes_received_total: 0,
        bytes_sent_total: 0,
        lock: std::sync::Mutex::new(()),
    })
}

impl crate::service::port::ProtocolMetricsPort for ProtocolMetrics {
    fn record_request(
        &mut self,
        api_name: String,
        latency_ms: i64,
        success: bool,
        bytes_received: isize,
        bytes_sent: isize,
    ) {
        ProtocolMetrics::record_request(
            self,
            api_name,
            latency_ms,
            success,
            bytes_received,
            bytes_sent,
        );
    }
    fn get_summary(&mut self) -> String {
        ProtocolMetrics::get_summary(self)
    }
    fn reset(&mut self) {
        ProtocolMetrics::reset(self)
    }
}
