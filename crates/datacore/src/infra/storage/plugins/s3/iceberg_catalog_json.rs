// JSON helper functions for Iceberg metadata.

use serde_json::Value;

pub fn normalize_metadata_json_keys(json_str: String) -> String {
    match serde_json::from_str::<Value>(&json_str) {
        Ok(v) => v.to_string(),
        Err(_) => json_str,
    }
}

pub fn json_find_value_start(json_str: String, key: String) -> isize {
    let pattern = format!("\"{}\"", key);
    if let Some(pos) = json_str.find(&pattern) {
        if let Some(colon) = json_str[pos + pattern.len()..].find(':') {
            let mut idx = pos + pattern.len() + colon + 1;
            let bytes = json_str.as_bytes();
            while idx < bytes.len() && (bytes[idx] as char).is_whitespace() {
                idx += 1;
            }
            return idx as isize;
        }
    }
    -1
}

pub fn json_extract_string(json_str: String, key: String) -> Option<String> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    v.get(&key)?.as_str().map(str::to_string)
}

pub fn json_extract_object(json_str: String, key: String) -> Option<String> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    let obj = v.get(&key)?.as_object()?;
    Some(Value::Object(obj.clone()).to_string())
}

pub fn json_extract_array(json_str: String, key: String) -> Option<String> {
    let v: Value = serde_json::from_str(&json_str).ok()?;
    let arr = v.get(&key)?.as_array()?;
    Some(Value::Array(arr.clone()).to_string())
}

pub fn json_find_matching_brace(s: String, open: u8, close: u8) -> Option<String> {
    let bytes = s.as_bytes();
    let start = bytes.iter().position(|b| *b == open)?;
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    for (i, b) in bytes.iter().enumerate().skip(start) {
        if in_string {
            if escaped {
                escaped = false;
            } else if *b == b'\\' {
                escaped = true;
            } else if *b == b'"' {
                in_string = false;
            }
            continue;
        }
        if *b == b'"' {
            in_string = true;
        } else if *b == open {
            depth += 1;
        } else if *b == close {
            depth -= 1;
            if depth == 0 {
                return Some(s[start..=i].to_string());
            }
        }
    }
    None
}

pub fn json_split_array_items(arr_str: String) -> Vec<String> {
    let trimmed = arr_str.trim();
    let inner = trimmed
        .strip_prefix('[')
        .unwrap_or(trimmed)
        .strip_suffix(']')
        .unwrap_or(trimmed);
    let mut items = Vec::new();
    let mut depth = 0i32;
    let mut in_string = false;
    let mut escaped = false;
    let mut current = String::new();
    for c in inner.chars() {
        if in_string {
            current.push(c);
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            continue;
        }
        match c {
            '"' => {
                in_string = true;
                current.push(c);
            }
            '{' | '[' => {
                depth += 1;
                current.push(c);
            }
            '}' | ']' => {
                depth -= 1;
                current.push(c);
            }
            ',' if depth == 0 => {
                let item = current.trim().to_string();
                if !item.is_empty() {
                    items.push(item);
                }
                current.clear();
            }
            _ => current.push(c),
        }
    }
    let item = current.trim().to_string();
    if !item.is_empty() {
        items.push(item);
    }
    items
}
