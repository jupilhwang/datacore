// Stable C ABI shared by the DataCore plugin loader and external dynamic plugins.

use std::ffi::{c_char, c_void};

pub const PLUGIN_ABI_VERSION: u32 = 1;
pub const PLUGIN_ENTRY_SYMBOL: &[u8] = b"datacore_plugin_api\0";
pub const PLUGIN_KIND_STORAGE: &str = "storage";
pub const PLUGIN_KIND_COMPRESSION: &str = "compression";
pub const PLUGIN_KIND_AUTH: &str = "auth";

/// vtable returned by a plugin's `datacore_plugin_api` entry point.
///
/// `call` receives a JSON object in `args_json` and must return a malloc-like C string
/// owned by the plugin in the form `{"ok": true, "result": ...}` or
/// `{"ok": false, "error": "..."}`. `out_len` receives the byte length excluding NUL.
#[repr(C)]
pub struct PluginApi {
    pub abi_version: u32,
    pub name: *const c_char,
    pub version: *const c_char,
    pub kind: *const c_char,
    pub create: unsafe extern "C" fn(
        config_json: *const c_char,
        err_buf: *mut c_char,
        err_buf_len: usize,
    ) -> *mut c_void,
    pub destroy: unsafe extern "C" fn(handle: *mut c_void),
    pub call: unsafe extern "C" fn(
        handle: *mut c_void,
        op: *const c_char,
        args_json: *const c_char,
        out_len: *mut usize,
    ) -> *mut c_char,
    pub free_buffer: unsafe extern "C" fn(ptr: *mut c_char, len: usize),
}

pub type PluginApiEntry = unsafe extern "C" fn() -> *const PluginApi;

/// Copies an error message into a fixed-size C buffer, always NUL-terminating when possible.
///
/// # Safety
/// `buf` must be valid for writes of `buf_len` bytes when `buf_len > 0`.
pub unsafe fn write_error_buffer(buf: *mut c_char, buf_len: usize, message: &str) {
    if buf.is_null() || buf_len == 0 {
        return;
    }
    let bytes = message.as_bytes();
    let copy_len = bytes.len().min(buf_len - 1);
    std::ptr::copy_nonoverlapping(bytes.as_ptr() as *const c_char, buf, copy_len);
    *buf.add(copy_len) = 0;
}
