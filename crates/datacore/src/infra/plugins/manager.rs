// Dynamic library loader and plugin registry using a stable C ABI.

use datacore_plugin_api::{
    PluginApi, PluginApiEntry, PLUGIN_ABI_VERSION, PLUGIN_ENTRY_SYMBOL, PLUGIN_KIND_AUTH,
    PLUGIN_KIND_COMPRESSION, PLUGIN_KIND_STORAGE,
};
use libloading::Library;
use serde_json::Value;
use std::collections::HashMap;
use std::ffi::{c_void, CStr, CString};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
pub struct PluginMetadata {
    pub name: String,
    pub version: String,
    pub kind: String,
    pub path: PathBuf,
}

pub struct LoadedPlugin {
    pub path: PathBuf,
    pub name: String,
    pub version: String,
    pub kind: String,
    library: Library,
    api: *const PluginApi,
}

unsafe impl Send for LoadedPlugin {}
unsafe impl Sync for LoadedPlugin {}

fn c_string(ptr: *const std::ffi::c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned()
}

impl LoadedPlugin {
    pub fn load(path: &Path) -> Result<Arc<Self>, String> {
        let library = unsafe { Library::new(path) }
            .map_err(|e| format!("failed to load plugin {}: {}", path.display(), e))?;
        let api = unsafe {
            let entry: libloading::Symbol<PluginApiEntry> = library
                .get(PLUGIN_ENTRY_SYMBOL)
                .map_err(|e| format!("plugin {} missing entry symbol: {}", path.display(), e))?;
            entry()
        };
        if api.is_null() {
            return Err(format!("plugin {} returned null api", path.display()));
        }
        let api_ref = unsafe { &*api };
        if api_ref.abi_version != PLUGIN_ABI_VERSION {
            return Err(format!(
                "plugin {} ABI mismatch: expected {}, got {}",
                path.display(),
                PLUGIN_ABI_VERSION,
                api_ref.abi_version
            ));
        }
        let name = c_string(api_ref.name);
        let version = c_string(api_ref.version);
        let kind = c_string(api_ref.kind);
        Ok(Arc::new(Self {
            path: path.to_path_buf(),
            name,
            version,
            kind,
            library,
            api,
        }))
    }

    pub fn metadata(&self) -> PluginMetadata {
        PluginMetadata {
            name: self.name.clone(),
            version: self.version.clone(),
            kind: self.kind.clone(),
            path: self.path.clone(),
        }
    }

    fn api(&self) -> &PluginApi {
        unsafe { &*self.api }
    }

    pub fn create_instance(self: &Arc<Self>, config_json: &str) -> Result<PluginInstance, String> {
        let config =
            CString::new(config_json).map_err(|_| "plugin config contains NUL byte".to_string())?;
        let mut err_buf = vec![0u8; 1024];
        let handle = unsafe {
            (self.api().create)(
                config.as_ptr(),
                err_buf.as_mut_ptr() as *mut std::ffi::c_char,
                err_buf.len(),
            )
        };
        if handle.is_null() {
            let err = unsafe { CStr::from_ptr(err_buf.as_ptr() as *const std::ffi::c_char) }
                .to_string_lossy()
                .into_owned();
            if err.is_empty() {
                return Err(format!("plugin {} failed to create instance", self.name));
            }
            return Err(err);
        }
        Ok(PluginInstance {
            plugin: Arc::clone(self),
            handle,
        })
    }
}

pub struct PluginInstance {
    plugin: Arc<LoadedPlugin>,
    handle: *mut c_void,
}

unsafe impl Send for PluginInstance {}

impl Drop for PluginInstance {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            unsafe {
                (self.plugin.api().destroy)(self.handle);
            }
        }
    }
}

impl PluginInstance {
    pub fn plugin(&self) -> &LoadedPlugin {
        &self.plugin
    }

    pub fn call(&self, op: &str, args: &Value) -> Result<Value, String> {
        let op_c = CString::new(op).map_err(|_| "plugin operation contains NUL".to_string())?;
        let args_c =
            CString::new(args.to_string()).map_err(|_| "plugin args contain NUL".to_string())?;
        let mut out_len = 0usize;
        let ptr = unsafe {
            (self.plugin.api().call)(
                self.handle,
                op_c.as_ptr(),
                args_c.as_ptr(),
                &mut out_len as *mut usize,
            )
        };
        if ptr.is_null() {
            return Err(format!(
                "plugin {} returned null response for {}",
                self.plugin.name, op
            ));
        }
        let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, out_len) }.to_vec();
        unsafe {
            (self.plugin.api().free_buffer)(ptr, out_len);
        }
        let text =
            String::from_utf8(bytes).map_err(|e| format!("invalid UTF-8 from plugin: {}", e))?;
        serde_json::from_str(&text).map_err(|e| format!("invalid JSON from plugin: {}", e))
    }

    pub fn call_ok(&self, op: &str, args: Value) -> Result<Value, String> {
        let response = self.call(op, &args)?;
        let ok = response
            .get("ok")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if ok {
            Ok(response.get("result").cloned().unwrap_or(Value::Null))
        } else {
            Err(response
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("plugin operation failed")
                .to_string())
        }
    }
}

pub struct PluginManager {
    plugin_dir: PathBuf,
    loaded: Mutex<HashMap<PathBuf, Arc<LoadedPlugin>>>,
}

impl PluginManager {
    pub fn new(plugin_dir: impl Into<PathBuf>) -> Self {
        Self {
            plugin_dir: plugin_dir.into(),
            loaded: Mutex::new(HashMap::new()),
        }
    }

    pub fn from_env() -> Self {
        let dir = std::env::var("DATACORE_PLUGIN_DIR")
            .ok()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "./plugins".to_string());
        Self::new(dir)
    }

    pub fn plugin_dir(&self) -> &Path {
        &self.plugin_dir
    }

    fn cache_get(&self, path: &Path) -> Option<Arc<LoadedPlugin>> {
        self.loaded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(path)
            .cloned()
    }

    fn cache_insert(&self, path: PathBuf, plugin: Arc<LoadedPlugin>) -> Arc<LoadedPlugin> {
        self.loaded
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path, plugin.clone());
        plugin
    }

    pub fn load_path(&self, path: &Path) -> Result<Arc<LoadedPlugin>, String> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| format!("plugin not found {}: {}", path.display(), e))?;
        if let Some(existing) = self.cache_get(&canonical) {
            return Ok(existing);
        }
        let plugin = LoadedPlugin::load(&canonical)?;
        Ok(self.cache_insert(canonical, plugin))
    }

    fn candidate_paths(&self, spec: &str) -> Vec<PathBuf> {
        let prefix = std::env::consts::DLL_PREFIX;
        let suffix = std::env::consts::DLL_SUFFIX;
        let mut names = vec![
            format!("{}{}{}", prefix, spec, suffix),
            format!("{}{}{}", prefix, spec.replace('-', "_"), suffix),
            spec.to_string(),
        ];
        if spec.starts_with(prefix) && spec.ends_with(suffix) {
            names.push(spec.to_string());
        }
        names.into_iter().map(|n| self.plugin_dir.join(n)).collect()
    }

    pub fn resolve(&self, spec: &str) -> Result<Arc<LoadedPlugin>, String> {
        let direct = Path::new(spec);
        if spec.contains('/') || spec.contains('\\') || direct.is_file() {
            return self.load_path(direct);
        }
        let mut attempted = Vec::new();
        for candidate in self.candidate_paths(spec) {
            if candidate.is_file() {
                return self.load_path(&candidate);
            }
            attempted.push(candidate.display().to_string());
        }
        Err(format!(
            "plugin '{}' not found; tried: {}",
            spec,
            attempted.join(", ")
        ))
    }

    pub fn discover(&self) -> Vec<PluginMetadata> {
        let mut out = Vec::new();
        let Ok(entries) = std::fs::read_dir(&self.plugin_dir) else {
            return out;
        };
        let mut paths: Vec<PathBuf> = entries
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                matches!(
                    p.extension().and_then(|s| s.to_str()),
                    Some("so") | Some("dylib") | Some("dll")
                )
            })
            .collect();
        paths.sort();
        for path in paths {
            if let Ok(plugin) = self.load_path(&path) {
                out.push(plugin.metadata());
            }
        }
        out
    }

    fn create_instance_of_kind(
        &self,
        spec: &str,
        expected_kind: &str,
        config_json: &str,
    ) -> Result<PluginInstance, String> {
        let plugin = self.resolve(spec)?;
        if plugin.kind != expected_kind {
            return Err(format!(
                "plugin '{}' has kind '{}', expected '{}'",
                plugin.name, plugin.kind, expected_kind
            ));
        }
        plugin.create_instance(config_json)
    }

    pub fn create_storage(
        &self,
        spec: &str,
        config_json: &str,
    ) -> Result<Box<dyn crate::service::port::StoragePort>, String> {
        let instance = self.create_instance_of_kind(spec, PLUGIN_KIND_STORAGE, config_json)?;
        Ok(Box::new(
            crate::infra::plugins::storage_adapter::PluginStorageAdapter::new(instance),
        ))
    }

    pub fn create_compression(
        &self,
        spec: &str,
        config_json: &str,
    ) -> Result<Box<dyn crate::service::port::CompressionPort>, String> {
        let instance = self.create_instance_of_kind(spec, PLUGIN_KIND_COMPRESSION, config_json)?;
        Ok(Box::new(
            crate::infra::plugins::compression_adapter::PluginCompressionAdapter::new(instance),
        ))
    }

    pub fn create_user_store(
        &self,
        spec: &str,
        config_json: &str,
    ) -> Result<Box<dyn crate::service::port::UserStore>, String> {
        let instance = self.create_instance_of_kind(spec, PLUGIN_KIND_AUTH, config_json)?;
        Ok(Box::new(
            crate::infra::plugins::user_store_adapter::PluginUserStore::new(instance),
        ))
    }
}
