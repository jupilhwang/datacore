// Telemetry provider wiring metrics, tracing, and OTLP export.

impl TelemetryProvider {
    pub fn init(&mut self) {
        if !self.config.enabled {
            return;
        }
        self.init_tracer();
        self.init_otlp_exporter();
    }
    pub fn shutdown(&mut self) {
        self.metrics_export_running = false;
        self.otlp_exporter.stop();
    }
    pub fn start_metrics_export(&mut self) {
        if !self.config.metrics_enabled || self.config.metrics_exporter != "otlp" {
            return;
        }
        self.metrics_export_running = true;
    }
    pub fn metrics_export_loop(&mut self) {
        if self.metrics_export_running {
            self.otlp_exporter.export_metrics_snapshot();
        }
    }
    pub fn init_tracer(&mut self) {
        let sampler: Box<dyn crate::infra::observability::tracing::Sampler> =
            if self.config.traces_enabled {
                Box::new(crate::infra::observability::tracing::new_ratio_sampler(
                    self.config.sample_rate,
                ))
            } else {
                Box::new(crate::infra::observability::tracing::AlwaysOffSampler {})
            };
        self.tracer = crate::infra::observability::tracing::new_tracer(
            crate::infra::observability::tracing::TracerConfig {
                service_name: self.config.service_name.clone(),
                service_version: self.config.service_version.clone(),
                environment: self.config.environment.clone(),
                sampler,
            },
        );
    }
    pub fn init_otlp_exporter(&mut self) {
        let endpoint = if !self.config.otlp_http_endpoint.is_empty() {
            self.config.otlp_http_endpoint.clone()
        } else {
            self.config.otlp_endpoint.replace(":4317", ":4318")
        };
        if endpoint.is_empty() {
            return;
        }
        let cfg = crate::infra::observability::otlp_exporter::OTLPConfig {
            endpoint,
            service_name: self.config.service_name.clone(),
            service_version: self.config.service_version.clone(),
            instance_id: self.config.instance_id.clone(),
            environment: self.config.environment.clone(),
            ..Default::default()
        };
        self.otlp_exporter =
            crate::infra::observability::otlp_exporter::new_otlp_exporter(cfg.clone());
        self.otlp_exporter.start();
        crate::infra::observability::otlp_exporter::init_otlp_exporter(cfg);
    }
}

pub struct TelemetryConfig {
    pub enabled: bool,
    pub service_name: String,
    pub otlp_endpoint: String,
    pub otlp_http_endpoint: String,
    pub metrics_enabled: bool,
    pub metrics_exporter: String,
    pub metrics_interval_s: isize,
    pub metrics_export_timeout_ms: isize,
    pub traces_enabled: bool,
    pub sample_rate: f64,
    pub service_version: String,
    pub instance_id: String,
    pub environment: String,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            service_name: "datacore".to_string(),
            otlp_endpoint: "http://localhost:4317".to_string(),
            otlp_http_endpoint: String::new(),
            metrics_enabled: true,
            metrics_exporter: "prometheus".to_string(),
            metrics_interval_s: 10,
            metrics_export_timeout_ms: 30000,
            traces_enabled: false,
            sample_rate: 1.0,
            service_version: "0.44.4".to_string(),
            instance_id: String::new(),
            environment: "development".to_string(),
        }
    }
}

pub struct TelemetryProvider {
    pub config: TelemetryConfig,
    pub metrics: Box<crate::infra::observability::DataCoreMetrics>,
    pub tracer: Box<crate::infra::observability::Tracer>,
    pub otlp_exporter: Box<crate::infra::observability::OTLPExporter>,
    pub metrics_server: Box<crate::infra::observability::MetricsServer>,
    pub metrics_export_running: bool,
}

pub fn new_telemetry_provider(cfg: TelemetryConfig) -> Box<TelemetryProvider> {
    Box::new(TelemetryProvider {
        config: cfg,
        metrics: new_datacore_metrics_ref(),
        tracer: crate::infra::observability::tracing::new_default_tracer(),
        otlp_exporter: crate::infra::observability::otlp_exporter::new_otlp_exporter(
            crate::infra::observability::otlp_exporter::OTLPConfig::default(),
        ),
        metrics_server: Box::new(
            crate::infra::observability::http_exporter::new_metrics_server(
                "0.0.0.0".to_string(),
                9093,
            ),
        ),
        metrics_export_running: false,
    })
}

pub fn new_telemetry_provider_default() -> Box<TelemetryProvider> {
    new_telemetry_provider(TelemetryConfig::default())
}

pub fn new_datacore_metrics_ref() -> Box<crate::infra::observability::DataCoreMetrics> {
    Box::new(crate::infra::observability::metrics_helpers::new_datacore_metrics())
}
