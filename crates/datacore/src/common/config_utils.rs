// Common configuration map parsing helpers.

pub fn parse_config_i64(
    configs: std::collections::HashMap<String, String>,
    key: String,
    default_val: i64,
) -> i64 {
    configs
        .get(&key)
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(default_val)
}

pub fn parse_config_int(
    configs: std::collections::HashMap<String, String>,
    key: String,
    default_val: isize,
) -> isize {
    configs
        .get(&key)
        .and_then(|v| v.parse::<isize>().ok())
        .unwrap_or(default_val)
}
