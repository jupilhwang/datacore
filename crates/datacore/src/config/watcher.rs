// Configuration file watcher and reload handling.

impl ConfigWatcher {
    pub fn on_reload(&mut self, callback: ConfigCallback) {
        self.callbacks.push(callback);
    }
    pub fn get_config(&mut self) -> crate::config::Config {
        self.current_config.clone()
    }
    pub fn start(&mut self) {
        self.running = true;
        self.reload_config();
    }
    pub fn stop(&mut self) {
        self.running = false;
    }
    pub fn is_running(&mut self) -> bool {
        self.running
    }
    pub fn watch_loop(&mut self) {
        if !self.running {
            return;
        }
        let modified = std::fs::metadata(&self.file_path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        if modified > self.last_modified {
            self.last_modified = modified;
            self.reload_config();
        }
    }
    pub fn reload_config(&mut self) {
        if let Ok(cfg) = crate::config::config::load_config(self.file_path.clone()) {
            self.current_config = cfg;
            for cb in &self.callbacks {
                cb(self.current_config.clone());
            }
        }
    }
}

pub const config_debounce_interval: i64 = 100000000;

pub type ConfigCallback = Box<dyn Fn(crate::config::Config)>;

pub struct ConfigWatcher {
    pub file_path: String,
    pub check_interval: i64,
    pub last_modified: i64,
    pub running: bool,
    pub callbacks: Vec<ConfigCallback>,
    pub lock: std::sync::Mutex<()>,
    pub current_config: crate::config::Config,
}

pub struct WatcherConfig {
    pub file_path: String,
    pub check_interval: i64,
}

pub fn new_config_watcher(watcher_config: WatcherConfig) -> Result<Box<ConfigWatcher>, String> {
    let cfg = crate::config::config::load_config(watcher_config.file_path.clone())?;
    let last_modified = std::fs::metadata(&watcher_config.file_path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    Ok(Box::new(ConfigWatcher {
        file_path: watcher_config.file_path,
        check_interval: watcher_config.check_interval,
        last_modified,
        running: false,
        callbacks: Vec::new(),
        lock: std::sync::Mutex::new(()),
        current_config: cfg,
    }))
}

pub struct ConfigChanges {
    pub has_reloadable: bool,
    pub has_non_reloadable: bool,
    pub reloadable_items: Vec<String>,
    pub non_reloadable_items: Vec<String>,
}

pub fn detect_config_changes(
    old_config: crate::config::Config,
    new_config: crate::config::Config,
) -> ConfigChanges {
    let mut reloadable_items = Vec::new();
    let mut non_reloadable_items = Vec::new();
    if old_config.broker.port != new_config.broker.port {
        non_reloadable_items.push("broker.port".to_string());
    }
    if old_config.broker.host != new_config.broker.host {
        non_reloadable_items.push("broker.host".to_string());
    }
    if old_config.storage.engine != new_config.storage.engine {
        non_reloadable_items.push("storage.engine".to_string());
    }
    if old_config.observability.logging.level != new_config.observability.logging.level {
        reloadable_items.push("observability.logging.level".to_string());
    }
    if old_config.observability.metrics.enabled != new_config.observability.metrics.enabled {
        reloadable_items.push("observability.metrics.enabled".to_string());
    }
    if old_config.broker.rate_limit.enabled != new_config.broker.rate_limit.enabled {
        reloadable_items.push("broker.rate_limit.enabled".to_string());
    }
    ConfigChanges {
        has_reloadable: !reloadable_items.is_empty(),
        has_non_reloadable: !non_reloadable_items.is_empty(),
        reloadable_items,
        non_reloadable_items,
    }
}

pub trait ReloadableConfig {
    fn on_config_reload(&mut self, new_config: crate::config::Config);
}

pub fn get_reloadable_settings() -> Vec<String> {
    vec![
        "observability.logging.level".to_string(),
        "observability.logging.format".to_string(),
        "observability.metrics.enabled".to_string(),
        "broker.rate_limit.enabled".to_string(),
        "broker.rate_limit.max_requests_per_sec".to_string(),
    ]
}

pub fn get_non_reloadable_settings() -> Vec<String> {
    vec![
        "broker.host".to_string(),
        "broker.port".to_string(),
        "broker.broker_id".to_string(),
        "broker.cluster_id".to_string(),
        "storage.engine".to_string(),
    ]
}
