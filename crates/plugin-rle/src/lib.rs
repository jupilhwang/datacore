// Dynamic compression plugin implementing a simple RLE codec (DataCore C ABI).

use datacore_plugin_api::{write_error_buffer, PluginApi, PLUGIN_ABI_VERSION};
use serde_json::{json, Value};
use std::ffi::{c_char, c_void, CStr, CString};

const RUN_ESCAPE: u8 = 0x00;
const LITERAL_ESCAPE: u8 = 0x00;
const RUN_MARKER: u8 = 0x01;
const MIN_RUN: usize = 4;

fn compress_bytes(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < data.len() {
        let b = data[i];
        let mut run = 1usize;
        while i + run < data.len() && data[i + run] == b && run < 65535 {
            run += 1;
        }
        if run >= MIN_RUN {
            out.push(RUN_ESCAPE);
            out.push(RUN_MARKER);
            out.push(b);
            out.push((run & 0xff) as u8);
            out.push(((run >> 8) & 0xff) as u8);
            i += run;
        } else {
            if b == 0 {
                out.push(0);
                out.push(LITERAL_ESCAPE);
            } else {
                out.push(b);
            }
            i += 1;
        }
    }
    out
}

fn decompress_bytes(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < data.len() {
        let b = data[i];
        if b != 0 {
            out.push(b);
            i += 1;
            continue;
        }
        if i + 1 >= data.len() {
            return Err("truncated RLE escape".to_string());
        }
        let kind = data[i + 1];
        match kind {
            LITERAL_ESCAPE => {
                out.push(0);
                i += 2;
            }
            RUN_MARKER => {
                if i + 4 >= data.len() {
                    return Err("truncated RLE run".to_string());
                }
                let byte = data[i + 2];
                let len = u16::from_le_bytes([data[i + 3], data[i + 4]]) as usize;
                if len == 0 {
                    return Err("invalid RLE run length 0".to_string());
                }
                out.extend(std::iter::repeat_n(byte, len));
                i += 5;
            }
            other => return Err(format!("unknown RLE marker: {}", other)),
        }
    }
    Ok(out)
}

fn data_from_args(args: &Value) -> Result<Vec<u8>, String> {
    let value = args.get("data").ok_or_else(|| "missing data".to_string())?;
    serde_json::from_value::<Vec<u8>>(value.clone())
        .map_err(|e| format!("invalid data byte array: {}", e))
}

struct RlePlugin;

impl RlePlugin {
    fn handle(&self, op: &str, args: &Value) -> Result<Value, String> {
        match op {
            "compress" => {
                let data = data_from_args(args)?;
                Ok(json!({"data": compress_bytes(&data)}))
            }
            "decompress" => {
                let data = data_from_args(args)?;
                Ok(json!({"data": decompress_bytes(&data)?}))
            }
            other => Err(format!("unsupported plugin operation: {}", other)),
        }
    }
}

fn cstr_to_string(ptr: *const c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned()
}

fn cstring_response(v: Value, out_len: *mut usize) -> *mut c_char {
    let text = v.to_string();
    if !out_len.is_null() {
        unsafe {
            *out_len = text.len();
        }
    }
    match CString::new(text) {
        Ok(c) => c.into_raw(),
        Err(_) => CString::new("{\"ok\":false,\"error\":\"response contains NUL\"}")
            .unwrap()
            .into_raw(),
    }
}

unsafe extern "C" fn plugin_create(
    _config_json: *const c_char,
    _err_buf: *mut c_char,
    _err_buf_len: usize,
) -> *mut c_void {
    Box::into_raw(Box::new(RlePlugin)) as *mut c_void
}

unsafe extern "C" fn plugin_destroy(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut RlePlugin));
    }
}

unsafe extern "C" fn plugin_call(
    handle: *mut c_void,
    op: *const c_char,
    args_json: *const c_char,
    out_len: *mut usize,
) -> *mut c_char {
    if handle.is_null() {
        return cstring_response(
            json!({"ok": false, "error": "plugin handle is null"}),
            out_len,
        );
    }
    let plugin = &*(handle as *const RlePlugin);
    let op = cstr_to_string(op);
    let args_text = cstr_to_string(args_json);
    let args: Value = if args_text.is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&args_text) {
            Ok(v) => v,
            Err(e) => {
                return cstring_response(
                    json!({"ok": false, "error": format!("invalid args JSON: {}", e)}),
                    out_len,
                )
            }
        }
    };
    match plugin.handle(&op, &args) {
        Ok(result) => cstring_response(json!({"ok": true, "result": result}), out_len),
        Err(e) => cstring_response(json!({"ok": false, "error": e}), out_len),
    }
}

unsafe extern "C" fn plugin_free_buffer(ptr: *mut c_char, _len: usize) {
    if !ptr.is_null() {
        drop(CString::from_raw(ptr));
    }
}

struct ApiWrapper(PluginApi);
unsafe impl Sync for ApiWrapper {}

static API: ApiWrapper = ApiWrapper(PluginApi {
    abi_version: PLUGIN_ABI_VERSION,
    name: c"rle".as_ptr(),
    version: c"0.1.0".as_ptr(),
    kind: c"compression".as_ptr(),
    create: plugin_create,
    destroy: plugin_destroy,
    call: plugin_call,
    free_buffer: plugin_free_buffer,
});

#[no_mangle]
pub extern "C" fn datacore_plugin_api() -> *const PluginApi {
    &API.0
}

#[allow(dead_code)]
unsafe fn _use_error_buffer(buf: *mut c_char, len: usize) {
    write_error_buffer(buf, len, "error");
}
