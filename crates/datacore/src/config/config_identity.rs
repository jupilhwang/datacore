// Deterministic broker identity helpers.

use std::process::Command;

pub fn generate_deterministic_broker_id() -> isize {
    let mac = get_mac_address();
    let ip = get_primary_ip();
    let seed = format!("{}:{}", mac, ip);
    string_to_broker_id(seed)
}

pub fn get_mac_address() -> String {
    let mac = read_mac_from_sysfs();
    if !mac.is_empty() {
        return mac;
    }
    read_mac_from_ifconfig()
}

pub fn get_primary_ip() -> String {
    let ip = read_ip_from_proc();
    if !ip.is_empty() {
        return ip;
    }
    read_ip_from_ipconfig()
}

pub fn read_mac_from_sysfs() -> String {
    let path = "/sys/class/net/eth0/address";
    std::fs::read_to_string(path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

pub fn is_virtual_interface(name: String) -> bool {
    matches!(name.as_str(), "lo" | "docker0" | "veth0" | "br0" | "virbr0")
        || name.starts_with("veth")
        || name.starts_with("docker")
        || name.starts_with("br-")
}

pub fn read_mac_from_ifconfig() -> String {
    let output = Command::new("sh")
        .arg("-c")
        .arg("ifconfig 2>/dev/null | grep ether | head -1")
        .output()
        .ok();
    if let Some(out) = output {
        let s = String::from_utf8_lossy(&out.stdout);
        let parts: Vec<&str> = s.trim().split_whitespace().collect();
        for (i, p) in parts.iter().enumerate() {
            if *p == "ether" && i + 1 < parts.len() {
                return parts[i + 1].to_string();
            }
        }
    }
    String::new()
}

pub fn read_ip_from_proc() -> String {
    let content = std::fs::read_to_string("/proc/net/fib_trie").unwrap_or_default();
    parse_local_ip_from_fib_trie(content)
}

pub fn parse_local_ip_from_fib_trie(content: String) -> String {
    let mut prev_ip = String::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("|-- ") || trimmed.starts_with("+-- ") {
            let candidate = trimmed[4..].split_whitespace().next().unwrap_or("");
            if !candidate.contains('/') {
                prev_ip = candidate.to_string();
            }
        } else if trimmed == "/32 host LOCAL" && !prev_ip.is_empty() && !prev_ip.starts_with("127.")
        {
            return prev_ip;
        }
    }
    String::new()
}

pub fn read_ip_from_ipconfig() -> String {
    let output = Command::new("ipconfig")
        .args(["getifaddr", "en0"])
        .output()
        .ok();
    if let Some(out) = output {
        let ip = String::from_utf8_lossy(&out.stdout).trim().to_string();
        if !ip.is_empty() && ip != "127.0.0.1" {
            return ip;
        }
    }
    String::new()
}

pub fn string_to_broker_id(s: String) -> isize {
    let mut hash: u64 = 5381;
    for b in s.bytes() {
        hash = hash.wrapping_mul(33).wrapping_add(b as u64);
    }
    ((hash % 65534) + 1) as isize
}
