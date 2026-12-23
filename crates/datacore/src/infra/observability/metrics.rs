// Metrics registry and metric implementations (Prometheus-compatible).

impl MetricsRegistry {
    pub fn register(&mut self, name: String, help: String, metric_type: MetricType) -> Box<Metric> {
        let metric = Box::new(Metric {
            name: name.clone(),
            help,
            metric_type: metric_type.clone(),
            labels: std::collections::HashMap::new(),
            value: 0.0,
            count: 0,
            sum: 0.0,
            buckets: if matches!(metric_type, MetricType::histogram) {
                default_buckets()
            } else {
                Vec::new()
            },
            mu: std::sync::Mutex::new(()),
        });
        self.metrics.insert(name, Box::new(clone_metric(&metric)));
        metric
    }
    pub fn get(&mut self, name: String) -> Option<Box<Metric>> {
        self.metrics.get(&name).map(|m| Box::new(clone_metric(m)))
    }
    pub fn export_prometheus(&self) -> String {
        let mut names: Vec<&String> = self.metrics.keys().collect();
        names.sort();
        let mut sb = String::new();
        for name in names {
            let metric = &self.metrics[name];
            let snap = metric.snapshot();
            sb.push_str(&format!("# HELP {} {}\n", name, metric.help));
            let type_str = match metric.metric_type {
                MetricType::counter => "counter",
                MetricType::gauge => "gauge",
                MetricType::histogram => "histogram",
            };
            sb.push_str(&format!("# TYPE {} {}\n", name, type_str));
            match metric.metric_type {
                MetricType::counter | MetricType::gauge => {
                    sb.push_str(&format!("{} {}\n", name, fmt_float(snap.value)));
                }
                MetricType::histogram => {
                    for b in &snap.buckets {
                        sb.push_str(&format!(
                            "{}_bucket{{le=\"{}\"}} {}\n",
                            name,
                            fmt_float(b.upper_bound),
                            b.count
                        ));
                    }
                    sb.push_str(&format!("{}_bucket{{le=\"+Inf\"}} {}\n", name, snap.count));
                    sb.push_str(&format!("{}_sum {}\n", name, fmt_float(snap.sum)));
                    sb.push_str(&format!("{}_count {}\n", name, snap.count));
                }
            }
            sb.push('\n');
        }
        sb
    }
}

impl Metric {
    pub fn inc(&mut self) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::counter | MetricType::gauge) {
            self.value += 1.0;
        }
    }
    pub fn inc_by(&mut self, v: f64) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::counter | MetricType::gauge) {
            self.value += v;
        }
    }
    pub fn dec(&mut self) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::gauge) {
            self.value -= 1.0;
        }
    }
    pub fn dec_by(&mut self, v: f64) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::gauge) {
            self.value -= v;
        }
    }
    pub fn set(&mut self, v: f64) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::gauge) {
            self.value = v;
        }
    }
    pub fn get_value(&mut self) -> f64 {
        let _g = self.mu.lock().unwrap();
        self.value
    }
    pub fn snapshot(&self) -> MetricSnapshot {
        let _g = self.mu.lock().unwrap();
        MetricSnapshot {
            value: self.value,
            count: self.count,
            sum: self.sum,
            buckets: self
                .buckets
                .iter()
                .map(|b| Bucket {
                    upper_bound: b.upper_bound,
                    count: b.count,
                })
                .collect(),
        }
    }
    pub fn observe(&mut self, v: f64) {
        let _g = self.mu.lock().unwrap();
        if matches!(self.metric_type, MetricType::histogram) {
            self.sum += v;
            self.count += 1;
            for b in &mut self.buckets {
                if v <= b.upper_bound {
                    b.count += 1;
                }
            }
        }
    }
    pub fn start_timer(&self) -> Timer {
        Timer {
            start_time: now_millis(),
            metric: Box::new(clone_metric(self)),
        }
    }
}

impl Timer {
    pub fn observe_duration(&mut self) {
        let elapsed = now_millis() - self.start_time;
        self.metric.observe(elapsed as f64 / 1000.0);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetricType {
    counter,
    gauge,
    histogram,
}

pub struct Metric {
    pub name: String,
    pub help: String,
    pub metric_type: MetricType,
    pub labels: std::collections::HashMap<String, String>,
    pub value: f64,
    pub count: u64,
    pub sum: f64,
    pub buckets: Vec<Bucket>,
    pub mu: std::sync::Mutex<()>,
}

#[derive(Clone)]
pub struct Bucket {
    pub upper_bound: f64,
    pub count: u64,
}

pub struct MetricsRegistry {
    pub metrics: std::collections::HashMap<String, Box<Metric>>,
    pub lock: std::sync::RwLock<()>,
}

pub fn new_registry() -> Box<MetricsRegistry> {
    Box::new(MetricsRegistry {
        metrics: std::collections::HashMap::new(),
        lock: std::sync::RwLock::new(()),
    })
}

pub struct RegistryHolder {
    pub registry: Box<MetricsRegistry>,
    pub lock: std::sync::Mutex<()>,
}

pub const g_registry_const_holder: &'static str = "";

pub fn get_registry_holder() -> Box<RegistryHolder> {
    Box::new(RegistryHolder {
        registry: new_registry(),
        lock: std::sync::Mutex::new(()),
    })
}

pub fn get_registry() -> Box<MetricsRegistry> {
    new_registry()
}

pub struct MetricSnapshot {
    pub value: f64,
    pub count: u64,
    pub sum: f64,
    pub buckets: Vec<Bucket>,
}

pub struct Timer {
    pub start_time: i64,
    pub metric: Box<Metric>,
}

fn default_buckets() -> Vec<Bucket> {
    [
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ]
    .iter()
    .map(|&b| Bucket {
        upper_bound: b,
        count: 0,
    })
    .collect()
}

fn clone_metric(m: &Metric) -> Metric {
    Metric {
        name: m.name.clone(),
        help: m.help.clone(),
        metric_type: m.metric_type,
        labels: m.labels.clone(),
        value: m.value,
        count: m.count,
        sum: m.sum,
        buckets: m.buckets.clone(),
        mu: std::sync::Mutex::new(()),
    }
}

fn fmt_float(v: f64) -> String {
    if v.fract() == 0.0 {
        format!("{}", v as i64)
    } else {
        format!("{}", v)
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
