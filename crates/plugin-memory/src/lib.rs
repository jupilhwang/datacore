// Reference dynamic memory storage plugin implementing the DataCore C ABI.

use datacore_plugin_api::{write_error_buffer, PluginApi, PLUGIN_ABI_VERSION};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::ffi::{c_char, c_void, CStr, CString};
use std::sync::Mutex;

#[derive(Clone, Default)]
struct Partition {
    records: Vec<Value>,
    next_offset: i64,
}

#[derive(Clone)]
struct Topic {
    name: String,
    topic_id: Vec<u8>,
    partitions: Vec<Partition>,
    properties: HashMap<String, String>,
}

#[derive(Default)]
struct State {
    topics: HashMap<String, Topic>,
    offsets: HashMap<(String, String, i64), i64>,
}

struct MemoryPlugin {
    state: Mutex<State>,
}

fn topic_id_for(name: &str, counter: usize) -> Vec<u8> {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in name.bytes() {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&hash.to_be_bytes());
    out.extend_from_slice(
        &(hash ^ (counter as u64).wrapping_mul(0x9e3779b97f4a7c15)).to_be_bytes(),
    );
    out
}

fn topic_json(t: &Topic) -> Value {
    json!({
        "name": t.name,
        "topic_id": t.topic_id,
        "partition_count": t.partitions.len(),
        "config": t.properties,
        "is_internal": t.name.starts_with("__"),
    })
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl MemoryPlugin {
    fn handle(&self, op: &str, args: &Value) -> Result<Value, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        match op {
            "create_topic" => {
                let name = args
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if name.is_empty() {
                    return Err("topic name must not be empty".to_string());
                }
                if state.topics.contains_key(&name) {
                    return Err("topic already exists".to_string());
                }
                let partition_count = args
                    .get("partitions")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(1)
                    .max(1) as usize;
                let mut properties = HashMap::new();
                if let Some(cfg) = args.get("config").and_then(|v| v.as_object()) {
                    for (k, v) in cfg {
                        properties.insert(k.clone(), v.to_string().trim_matches('"').to_string());
                    }
                }
                let id = topic_id_for(&name, state.topics.len() + 1);
                let topic = Topic {
                    name: name.clone(),
                    topic_id: id,
                    partitions: (0..partition_count).map(|_| Partition::default()).collect(),
                    properties,
                };
                let out = topic_json(&topic);
                state.topics.insert(name, topic);
                Ok(out)
            }
            "delete_topic" => {
                let name = args.get("name").and_then(|v| v.as_str()).unwrap_or("");
                state
                    .topics
                    .remove(name)
                    .ok_or_else(|| "unknown topic".to_string())?;
                Ok(Value::Null)
            }
            "list_topics" => {
                let mut topics: Vec<&Topic> = state.topics.values().collect();
                topics.sort_by(|a, b| a.name.cmp(&b.name));
                Ok(Value::Array(topics.into_iter().map(topic_json).collect()))
            }
            "get_topic" => {
                let name = args.get("name").and_then(|v| v.as_str()).unwrap_or("");
                state
                    .topics
                    .get(name)
                    .map(topic_json)
                    .ok_or_else(|| "topic not found".to_string())
            }
            "get_topic_by_id" => {
                let id = args
                    .get("topic_id")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                let id_bytes: Vec<u8> = id
                    .iter()
                    .filter_map(|v| v.as_u64().map(|n| n as u8))
                    .collect();
                state
                    .topics
                    .values()
                    .find(|t| t.topic_id == id_bytes)
                    .map(topic_json)
                    .ok_or_else(|| "topic not found".to_string())
            }
            "add_partitions" => {
                let name = args
                    .get("name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let new_count = args
                    .get("new_count")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(0)
                    .max(0) as usize;
                let topic = state
                    .topics
                    .get_mut(&name)
                    .ok_or_else(|| "unknown topic".to_string())?;
                if new_count <= topic.partitions.len() {
                    return Err("new partition count must be greater".to_string());
                }
                while topic.partitions.len() < new_count {
                    topic.partitions.push(Partition::default());
                }
                Ok(topic_json(topic))
            }
            "append" => {
                let name = args
                    .get("topic")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let partition =
                    args.get("partition").and_then(|v| v.as_i64()).unwrap_or(-1) as isize;
                if partition < 0 {
                    return Err("invalid partition".to_string());
                }
                let records = args
                    .get("records")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                let topic = state
                    .topics
                    .get_mut(&name)
                    .ok_or_else(|| "unknown topic".to_string())?;
                let part = topic
                    .partitions
                    .get_mut(partition as usize)
                    .ok_or_else(|| "unknown partition".to_string())?;
                let base_offset = part.next_offset;
                let count = records.len();
                for mut rec in records {
                    let offset = part.next_offset;
                    if let Some(obj) = rec.as_object_mut() {
                        obj.insert("offset".to_string(), json!(offset));
                    }
                    part.records.push(rec);
                    part.next_offset += 1;
                }
                Ok(json!({
                    "base_offset": base_offset,
                    "log_append_time": now_ms(),
                    "log_start_offset": 0,
                    "record_count": count,
                }))
            }
            "fetch" => {
                let name = args.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                let partition = args.get("partition").and_then(|v| v.as_i64()).unwrap_or(0);
                let offset = args.get("offset").and_then(|v| v.as_i64()).unwrap_or(0);
                let max_bytes = args
                    .get("max_bytes")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(i64::MAX);
                let topic = state
                    .topics
                    .get(name)
                    .ok_or_else(|| "unknown topic".to_string())?;
                let part = topic
                    .partitions
                    .get(partition.max(0) as usize)
                    .ok_or_else(|| "unknown partition".to_string())?;
                let mut out = Vec::new();
                let mut bytes = 0i64;
                let mut first_offset = offset;
                for rec in &part.records {
                    let rec_offset = rec.get("offset").and_then(|v| v.as_i64()).unwrap_or(0);
                    if rec_offset < offset {
                        continue;
                    }
                    let size = rec.to_string().len() as i64;
                    if !out.is_empty() && bytes + size > max_bytes {
                        break;
                    }
                    if out.is_empty() {
                        first_offset = rec_offset;
                    }
                    bytes += size;
                    out.push(rec.clone());
                }
                Ok(json!({
                    "records": out,
                    "first_offset": first_offset,
                    "high_watermark": part.next_offset,
                    "last_stable_offset": part.next_offset,
                    "log_start_offset": 0,
                }))
            }
            "delete_records" => Ok(Value::Null),
            "get_partition_info" => {
                let name = args.get("topic").and_then(|v| v.as_str()).unwrap_or("");
                let partition = args.get("partition").and_then(|v| v.as_i64()).unwrap_or(0);
                let topic = state
                    .topics
                    .get(name)
                    .ok_or_else(|| "unknown topic".to_string())?;
                let part = topic
                    .partitions
                    .get(partition.max(0) as usize)
                    .ok_or_else(|| "unknown partition".to_string())?;
                Ok(json!({
                    "topic": name,
                    "partition": partition,
                    "earliest_offset": 0,
                    "latest_offset": part.next_offset,
                    "high_watermark": part.next_offset,
                }))
            }
            "commit_offsets" => {
                let group_id = args
                    .get("group_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                if let Some(offsets) = args.get("offsets").and_then(|v| v.as_array()) {
                    for o in offsets {
                        let topic = o
                            .get("topic")
                            .and_then(|v| v.as_str())
                            .unwrap_or("")
                            .to_string();
                        let partition = o.get("partition").and_then(|v| v.as_i64()).unwrap_or(0);
                        let offset = o.get("offset").and_then(|v| v.as_i64()).unwrap_or(-1);
                        state
                            .offsets
                            .insert((group_id.clone(), topic, partition), offset);
                    }
                }
                Ok(Value::Null)
            }
            "fetch_offsets" => {
                let group_id = args
                    .get("group_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let partitions = args
                    .get("partitions")
                    .and_then(|v| v.as_array())
                    .cloned()
                    .unwrap_or_default();
                let mut out = Vec::new();
                for p in partitions {
                    let topic = p
                        .get("topic")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string();
                    let partition = p.get("partition").and_then(|v| v.as_i64()).unwrap_or(0);
                    let offset = state
                        .offsets
                        .get(&(group_id.clone(), topic.clone(), partition))
                        .copied()
                        .unwrap_or(-1);
                    out.push(json!({
                        "topic": topic,
                        "partition": partition,
                        "offset": offset,
                        "metadata": "",
                        "error_code": 0,
                    }));
                }
                Ok(Value::Array(out))
            }
            "health_check" => Ok(json!("healthy")),
            "get_storage_capability" => Ok(json!({
                "name": "plugin-memory",
                "supports_multi_broker": false,
                "supports_transactions": true,
                "supports_compaction": true,
                "is_persistent": false,
                "is_distributed": false,
            })),
            "save_group"
            | "delete_group"
            | "save_share_partition_state"
            | "delete_share_partition_state" => Ok(Value::Null),
            "list_groups" | "load_all_share_partition_states" => Ok(json!([])),
            "load_group" | "load_share_partition_state" => Ok(Value::Null),
            "list_group_offsets" => {
                let group_id = args
                    .get("group_id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mut out = Vec::new();
                for ((g, t, p), offset) in &state.offsets {
                    if g == &group_id {
                        out.push(json!({"topic": t, "partition": p, "offset": offset}));
                    }
                }
                Ok(Value::Array(out))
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
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> *mut c_void {
    let plugin = MemoryPlugin {
        state: Mutex::new(State::default()),
    };
    let _ = (err_buf, err_buf_len);
    Box::into_raw(Box::new(plugin)) as *mut c_void
}

unsafe extern "C" fn plugin_destroy(handle: *mut c_void) {
    if !handle.is_null() {
        drop(Box::from_raw(handle as *mut MemoryPlugin));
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
    let plugin = &*(handle as *const MemoryPlugin);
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
    name: c"memory".as_ptr(),
    version: c"0.1.0".as_ptr(),
    kind: c"storage".as_ptr(),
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
