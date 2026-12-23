// LogField constructors.

#[derive(Clone, Debug)]
pub struct LogField {
    pub key: String,
    pub value: String,
}

pub fn field_string(key: String, value: String) -> LogField {
    LogField { key, value }
}

pub fn field_int(key: String, value: i64) -> LogField {
    LogField {
        key,
        value: value.to_string(),
    }
}

pub fn field_bool(key: String, value: bool) -> LogField {
    LogField {
        key,
        value: if value { "true" } else { "false" }.to_string(),
    }
}

pub fn field_err_str(err_msg: String) -> LogField {
    LogField {
        key: "error".to_string(),
        value: err_msg,
    }
}

pub fn field_float(key: String, value: f64) -> LogField {
    LogField {
        key,
        value: format!("{:.6}", value),
    }
}

pub fn field_bytes(key: String, size: i64) -> LogField {
    LogField {
        key: format!("{}_bytes", key),
        value: size.to_string(),
    }
}

pub fn field_duration(key: String, d: i64) -> LogField {
    let ms = d as f64 / 1_000_000.0;
    LogField {
        key: format!("{}_ms", key),
        value: format!("{:.3}", ms),
    }
}
