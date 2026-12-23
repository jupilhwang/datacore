// @generated from src/service/port/log_field.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct LogField {
    pub key: String,
    pub value: String,
}

pub fn field_string(key: String, value: String) -> LogField {
    todo!()
}

pub fn field_int(key: String, value: i64) -> LogField {
    todo!()
}

pub fn field_bool(key: String, value: bool) -> LogField {
    todo!()
}

pub fn field_err_str(err_msg: String) -> LogField {
    todo!()
}

pub fn field_float(key: String, value: f64) -> LogField {
    todo!()
}

pub fn field_bytes(key: String, size: i64) -> LogField {
    todo!()
}

pub fn field_duration(key: String, d: i64) -> LogField {
    todo!()
}
