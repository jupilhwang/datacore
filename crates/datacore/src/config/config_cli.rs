// CLI argument parsing and environment key mapping.

pub fn parse_cli_args(args: Vec<String>) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(rest) = a.strip_prefix("--") {
            if let Some((k, v)) = rest.split_once('=') {
                map.insert(k.to_string(), v.to_string());
            } else if i + 1 < args.len() && !args[i + 1].starts_with("--") {
                map.insert(rest.to_string(), args[i + 1].clone());
                i += 1;
            } else {
                map.insert(rest.to_string(), "true".to_string());
            }
        }
        i += 1;
    }
    map
}

pub fn toml_key_to_env_key_upper(toml_key: String) -> String {
    toml_key.replace('.', "_").replace('-', "_").to_uppercase()
}

pub fn toml_key_to_env_key_lower(toml_key: String) -> String {
    toml_key.replace('.', "_").replace('-', "_").to_lowercase()
}

pub struct EnvMapping {
    pub section: String,
    pub keys: Vec<String>,
}

pub fn print_env_mapping() {
    let sections = ["broker", "rest", "grpc", "storage", "observability"];
    for section in sections {
        let keys = vec![toml_key_to_env_key_upper(section.to_string())];
        let m = EnvMapping {
            section: section.to_string(),
            keys,
        };
        println!("{}: {:?}", m.section, m.keys);
    }
}
