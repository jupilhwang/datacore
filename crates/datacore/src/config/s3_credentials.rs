// S3 credential resolution helpers.

pub fn resolve_s3_credentials(
    _s3: crate::config::S3StorageConfig,
    _cli_args: std::collections::HashMap<String, String>,
    _doc: serde_json::Value,
) {
    // Credentials are resolved at adapter construction time from environment/file.
}

pub fn load_s3_credentials_from_file() -> (String, String) {
    let access = std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_default();
    let secret = std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_default();
    if !access.is_empty() && !secret.is_empty() {
        return (access, secret);
    }
    if let Ok(home) = std::env::var("HOME") {
        let path = format!("{}/.aws/credentials", home);
        if let Ok(content) = std::fs::read_to_string(path) {
            let mut a = String::new();
            let mut s = String::new();
            for line in content.lines() {
                let line = line.trim();
                if let Some((k, v)) = line.split_once('=') {
                    match k.trim() {
                        "aws_access_key_id" => a = v.trim().to_string(),
                        "aws_secret_access_key" => s = v.trim().to_string(),
                        _ => {}
                    }
                }
            }
            return (a, s);
        }
    }
    (access, secret)
}
