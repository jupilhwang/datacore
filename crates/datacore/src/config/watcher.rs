// @generated from src/config/watcher.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl ConfigWatcher {
    pub fn on_reload(&mut self, callback: ConfigCallback) {
        todo!()
    }
    pub fn get_config(&mut self) -> crate::config::Config {
        todo!()
    }
    pub fn start(&mut self) {
        todo!()
    }
    pub fn stop(&mut self) {
        todo!()
    }
    pub fn is_running(&mut self) -> bool {
        todo!()
    }
    pub fn watch_loop(&mut self) {
        todo!()
    }
    pub fn reload_config(&mut self) {
        todo!()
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
    todo!()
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
    todo!()
}

pub trait ReloadableConfig {
    fn on_config_reload(&mut self, new_config: crate::config::Config)
    where
        Self: Sized;
}

pub fn get_reloadable_settings() -> Vec<String> {
    todo!()
}

pub fn get_non_reloadable_settings() -> Vec<String> {
    todo!()
}
