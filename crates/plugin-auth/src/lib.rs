// Dynamic auth/user-store plugin with JSON state and SHA-256 password hashes.

use datacore_plugin_api::{write_error_buffer, PluginApi, PLUGIN_ABI_VERSION};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::sync::Mutex;

#[derive(Clone)]
struct UserRecord {
    username: String,
    password_hash: String,
    mechanism: String,
    created_at: i64,
    updated_at: i64,
}

#[derive(Clone)]
struct ScramRecord {
    username: String,
    salt: Vec<u8>,
    iterations: i64,
    stored_key: Vec<u8>,
    server_key: Vec<u8>,
}

#[derive(Default)]
struct AuthState {
    users: HashMap<String, UserRecord>,
    scram: HashMap<String, ScramRecord>,
}

struct AuthPlugin {
    state: Mutex<AuthState>,
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{:02x}", b)).collect()
}

fn hash_password(password: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let salt = hex(&Sha256::digest(nanos.to_be_bytes())[..8]);
    let mut h = Sha256::new();
    h.update(salt.as_bytes());
    h.update(b":");
    h.update(password.as_bytes());
    format!("{}:{}", salt, hex(&h.finalize()))
}

fn verify_password(password: &str, stored: &str) -> bool {
    if let Some((salt, expected)) = stored.split_once(':') {
        let mut h = Sha256::new();
        h.update(salt.as_bytes());
        h.update(b":");
        h.update(password.as_bytes());
        hex(&h.finalize()) == expected
    } else {
        false
    }
}

fn user_json(u: &UserRecord) -> Value {
    json!({
        "username": u.username,
        "password_hash": u.password_hash,
        "mechanism": u.mechanism,
        "created_at": u.created_at,
        "updated_at": u.updated_at,
    })
}

fn scram_json(s: &ScramRecord) -> Value {
    json!({
        "username": s.username,
        "salt": s.salt,
        "iterations": s.iterations,
        "stored_key": s.stored_key,
        "server_key": s.server_key,
    })
}

impl AuthPlugin {
    fn handle(&self, op: &str, args: &Value) -> Result<Value, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match op {
            "get_user" => {
                let username = args.get("username").and_then(|v| v.as_str()).unwrap_or("");
                state
                    .users
                    .get(username)
                    .map(user_json)
                    .ok_or_else(|| format!("user not found: {}", username))
            }
            "create_user" => {
                let username = args
                    .get("username")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let password = args
                    .get("password")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mechanism = args
                    .get("mechanism")
                    .and_then(|v| v.as_str())
                    .unwrap_or("PLAIN")
                    .to_string();
                if username.is_empty() {
                    return Err("username is required".to_string());
                }
                if state.users.contains_key(&username) {
                    return Err(format!("user already exists: {}", username));
                }
                let now = now_secs();
                let rec = UserRecord {
                    username: username.clone(),
                    password_hash: hash_password(&password),
                    mechanism,
                    created_at: now,
                    updated_at: now,
                };
                let out = user_json(&rec);
                state.users.insert(username, rec);
                Ok(out)
            }
            "update_password" => {
                let username = args
                    .get("username")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let new_password = args
                    .get("new_password")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let rec = state
                    .users
                    .get_mut(&username)
                    .ok_or_else(|| format!("user not found: {}", username))?;
                rec.password_hash = hash_password(&new_password);
                rec.updated_at = now_secs();
                Ok(Value::Null)
            }
            "delete_user" => {
                let username = args
                    .get("username")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if state.users.remove(&username).is_none() {
                    return Err(format!("user not found: {}", username));
                }
                state.scram.remove(&username);
                Ok(Value::Null)
            }
            "list_users" => {
                let mut users: Vec<&UserRecord> = state.users.values().collect();
                users.sort_by(|a, b| a.username.cmp(&b.username));
                Ok(Value::Array(users.into_iter().map(user_json).collect()))
            }
            "validate_password" => {
                let username = args.get("username").and_then(|v| v.as_str()).unwrap_or("");
                let password = args.get("password").and_then(|v| v.as_str()).unwrap_or("");
                let valid = state
                    .users
                    .get(username)
                    .map(|u| verify_password(password, &u.password_hash))
                    .unwrap_or(false);
                Ok(json!(valid))
            }
            "get_scram_credentials" => {
                let username = args.get("username").and_then(|v| v.as_str()).unwrap_or("");
                state
                    .scram
                    .get(username)
                    .map(scram_json)
                    .ok_or_else(|| format!("scram credentials not found: {}", username))
            }
            "store_scram_credentials" => {
                let username = args
                    .get("creds")
                    .and_then(|c| c.get("username"))
                    .and_then(|v| v.as_str())
                    .or_else(|| args.get("username").and_then(|v| v.as_str()))
                    .unwrap_or("")
                    .to_string();
                if username.is_empty() {
                    return Err("username is required".to_string());
                }
                let creds = args
                    .get("creds")
                    .ok_or_else(|| "missing creds".to_string())?;
                let salt: Vec<u8> =
                    serde_json::from_value(creds.get("salt").cloned().unwrap_or(json!([])))
                        .map_err(|e| format!("invalid salt: {}", e))?;
                let stored_key: Vec<u8> =
                    serde_json::from_value(creds.get("stored_key").cloned().unwrap_or(json!([])))
                        .map_err(|e| format!("invalid stored_key: {}", e))?;
                let server_key: Vec<u8> =
                    serde_json::from_value(creds.get("server_key").cloned().unwrap_or(json!([])))
                        .map_err(|e| format!("invalid server_key: {}", e))?;
                let iterations = creds
                    .get("iterations")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(4096);
                state.scram.insert(
                    username.clone(),
                    ScramRecord {
                        username,
                        salt,
                        iterations,
                        stored_key,
                        server_key,
                    },
                );
                Ok(Value::Null)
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
    Box::into_raw(Box::new(AuthPlugin {
        state: Mutex::new(AuthState::default()),
    })) as *mut c_void
}

unsafe extern "C" fn plugin_destroy(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut AuthPlugin));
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
    let plugin = &*(handle as *const AuthPlugin);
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
    name: c"auth".as_ptr(),
    version: c"0.1.0".as_ptr(),
    kind: c"auth".as_ptr(),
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
