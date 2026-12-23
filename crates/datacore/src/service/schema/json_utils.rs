// JSON parsing utilities for schema operations.

use serde_json::Value;

pub fn extract_json_string(json_str: String, key: String) -> Option<String> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    v.get(&key)?.as_str().map(str::to_string)
}

pub fn extract_json_int(json_str: String, key: String) -> Option<isize> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    v.get(&key)?.as_i64().map(|n| n as isize)
}

pub fn extract_json_float(json_str: String, key: String) -> Option<f64> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    let n = v.get(&key)?;
    n.as_f64().or_else(|| n.as_i64().map(|x| x as f64))
}

pub fn parse_json_string_array(json_str: String, key: String) -> Option<Vec<String>> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    let arr = v.get(&key)?.as_array()?;
    Some(
        arr.iter()
            .filter_map(|x| x.as_str().map(str::to_string))
            .collect(),
    )
}

pub fn is_valid_json(s: String) -> bool {
    serde_json::from_str::<Value>(&s).is_ok()
}
