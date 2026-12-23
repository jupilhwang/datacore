// S3 endpoint validation (SSRF protections).

pub fn validate_s3_endpoint(endpoint: String) -> Result<(), String> {
    if endpoint.is_empty() {
        return Ok(());
    }
    let lower = endpoint.to_lowercase();
    if !lower.starts_with("http://") && !lower.starts_with("https://") {
        return Err("S3 endpoint must use http:// or https://".to_string());
    }
    let host = extract_host(endpoint);
    if host.is_empty() {
        return Err("S3 endpoint host is empty".to_string());
    }
    reject_forbidden_host(host.clone())?;
    if let Ok(octets) = parse_ipv4_octets(host.clone()) {
        reject_private_ip(octets, host)?;
    }
    Ok(())
}

pub fn extract_host(url: String) -> String {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(&url);
    let authority = rest.split('/').next().unwrap_or("");
    if authority.starts_with('[') {
        if let Some(end) = authority.find(']') {
            return authority[1..end].to_string();
        }
    }
    authority.split(':').next().unwrap_or("").to_string()
}

pub fn reject_forbidden_host(host: String) -> Result<(), String> {
    let h = host.to_lowercase();
    let forbidden = [
        "localhost",
        "127.0.0.1",
        "0.0.0.0",
        "::1",
        "169.254.169.254",
        "metadata.google.internal",
    ];
    if forbidden.contains(&h.as_str()) || h.ends_with(".localhost") {
        return Err(format!("forbidden S3 endpoint host: {}", host));
    }
    Ok(())
}

pub fn parse_ipv4_octets(host: String) -> Result<Vec<isize>, String> {
    let parts: Vec<&str> = host.split('.').collect();
    if parts.len() != 4 {
        return Err("not an IPv4 address".to_string());
    }
    let mut out = Vec::with_capacity(4);
    for p in parts {
        let n: isize = p.parse().map_err(|_| "invalid IPv4 octet".to_string())?;
        if !(0..=255).contains(&n) {
            return Err("invalid IPv4 octet".to_string());
        }
        out.push(n);
    }
    Ok(out)
}

pub fn normalize_ipv6(host: String) -> String {
    let h = host.to_lowercase();
    if !h.contains("::") {
        return h;
    }
    let (left, right) = h.split_once("::").unwrap_or((&h, ""));
    let lgroups: Vec<String> = if left.is_empty() {
        Vec::new()
    } else {
        left.split(':').map(str::to_string).collect()
    };
    let rgroups: Vec<String> = if right.is_empty() {
        Vec::new()
    } else {
        right.split(':').map(str::to_string).collect()
    };
    let missing = 8usize.saturating_sub(lgroups.len() + rgroups.len());
    let mut groups = lgroups;
    groups.extend(vec!["0".to_string(); missing]);
    groups.extend(rgroups);
    groups.join(":")
}

pub fn expand_ipv6_groups(hex_part: String, target: isize) -> Vec<String> {
    let mut groups: Vec<String> = hex_part.split(':').map(str::to_string).collect();
    while groups.len() < target as usize {
        groups.insert(0, "0".to_string());
    }
    groups
}

pub fn collapse_ipv6_groups(groups: Vec<String>, suffix: String) -> String {
    let mut parts = groups;
    if !suffix.is_empty() {
        parts.push(suffix);
    }
    parts.join(":")
}

pub fn reject_private_ip(octets: Vec<isize>, host: String) -> Result<(), String> {
    if octets.len() != 4 {
        return Ok(());
    }
    let (a, b) = (octets[0], octets[1]);
    let private = a == 10
        || (a == 172 && (16..=31).contains(&b))
        || (a == 192 && b == 168)
        || a == 127
        || a == 0;
    if private {
        return Err(format!("private S3 endpoint IP is forbidden: {}", host));
    }
    Ok(())
}
