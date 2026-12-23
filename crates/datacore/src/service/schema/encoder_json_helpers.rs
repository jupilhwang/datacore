// JSON value extraction helpers for schema encoders.

pub fn parse_json_int(s: String) -> Option<isize> {
    serde_json::from_str::<serde_json::Value>(&s)
        .ok()?
        .as_i64()
        .map(|v| v as isize)
}

pub fn parse_json_string_value(s: String) -> Option<String> {
    let v = serde_json::from_str::<serde_json::Value>(&s).ok()?;
    v.as_str().map(str::to_string)
}

pub fn parse_json_array(s: String) -> Option<Vec<String>> {
    let v = serde_json::from_str::<serde_json::Value>(&s).ok()?;
    Some(
        v.as_array()?
            .iter()
            .map(|x| match x {
                serde_json::Value::String(st) => st.clone(),
                other => other.to_string(),
            })
            .collect(),
    )
}

pub fn parse_json_map(s: String) -> Option<std::collections::HashMap<String, String>> {
    let v = serde_json::from_str::<serde_json::Value>(&s).ok()?;
    let obj = v.as_object()?;
    Some(
        obj.iter()
            .map(|(k, val)| {
                (
                    k.clone(),
                    match val {
                        serde_json::Value::String(st) => st.clone(),
                        other => other.to_string(),
                    },
                )
            })
            .collect(),
    )
}
