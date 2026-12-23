// Broker health CLI commands and probes.

use crate::infra::protocol::kafka::codec::new_writer;
use crate::interface::cli::cmd::{check_pid_running, read_pid};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

pub struct HealthOptions {
    pub bootstrap_server: String,
    pub rest_endpoint: String,
    pub pid_path: String,
    pub timeout_sec: isize,
}

pub fn parse_health_options(args: Vec<String>) -> HealthOptions {
    let mut opts = HealthOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        rest_endpoint: "http://127.0.0.1:8080".to_string(),
        pid_path: "./datacore.pid".to_string(),
        timeout_sec: 5,
    };
    let mut i = 0isize;
    while (i as usize) < args.len() {
        let a = args[i as usize].clone();
        let (flag, inline) = match a.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (a.clone(), None),
        };
        let mut value = || -> String {
            if let Some(v) = &inline {
                v.clone()
            } else {
                i += 1;
                arg_or_default(&args, i)
            }
        };
        match flag.as_str() {
            "--bootstrap-server" | "-b" => opts.bootstrap_server = value(),
            "--rest-endpoint" | "--endpoint" => opts.rest_endpoint = value(),
            "--pid-path" | "--pid" => opts.pid_path = value(),
            "--timeout" | "--timeout-sec" => {
                if let Ok(n) = value().parse() {
                    opts.timeout_sec = n;
                }
            }
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_health(opts: HealthOptions) -> Result<(), String> {
    let kafka_ok = check_kafka_connectivity(opts.bootstrap_server.clone(), opts.timeout_sec);
    let rest_ok = check_rest_api(
        format!("{}/health", opts.rest_endpoint.trim_end_matches('/')),
        opts.timeout_sec,
    );
    let process_ok = check_process(opts.pid_path.clone());
    print_health_item("kafka".to_string(), opts.bootstrap_server.clone(), kafka_ok);
    print_health_item("rest".to_string(), opts.rest_endpoint.clone(), rest_ok);
    print_health_item("process".to_string(), opts.pid_path.clone(), process_ok);
    if kafka_ok && rest_ok {
        Ok(())
    } else {
        Err("health check failed".to_string())
    }
}

pub fn run_readiness(opts: HealthOptions) -> Result<(), String> {
    let ok = check_rest_api(
        format!("{}/ready", opts.rest_endpoint.trim_end_matches('/')),
        opts.timeout_sec,
    );
    print_health_item("readiness".to_string(), opts.rest_endpoint.clone(), ok);
    if ok {
        Ok(())
    } else {
        Err("service is not ready".to_string())
    }
}

pub fn run_liveness(opts: HealthOptions) -> Result<(), String> {
    let ok = check_rest_api(
        format!("{}/live", opts.rest_endpoint.trim_end_matches('/')),
        opts.timeout_sec,
    ) || check_process(opts.pid_path.clone());
    print_health_item("liveness".to_string(), opts.rest_endpoint.clone(), ok);
    if ok {
        Ok(())
    } else {
        Err("service is not alive".to_string())
    }
}

pub fn print_health_help() {
    println!("Usage: datacore health [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --rest-endpoint <url>");
    println!("  --pid-path <path>");
    println!("  --timeout <seconds>");
}

fn resolve_addr(addr: &str) -> String {
    if addr.contains(':') {
        addr.to_string()
    } else {
        format!("{}:9092", addr)
    }
}

pub fn check_kafka_connectivity(addr: String, timeout_sec: isize) -> bool {
    use std::net::ToSocketAddrs;
    let target = resolve_addr(&addr);
    let Ok(mut addrs) = target.to_socket_addrs() else {
        return false;
    };
    let Some(sock) = addrs.next() else {
        return false;
    };
    let dur = std::time::Duration::from_secs(timeout_sec.max(1) as u64);
    std::net::TcpStream::connect_timeout(&sock, dur).is_ok()
}

fn parse_http_endpoint(endpoint: &str) -> Option<(String, String)> {
    let rest = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .unwrap_or(endpoint);
    let (hostport, path) = match rest.split_once('/') {
        Some((h, p)) => (h, format!("/{}", p)),
        None => (rest, "/".to_string()),
    };
    let hostport = if hostport.contains(':') {
        hostport.to_string()
    } else {
        format!("{}:80", hostport)
    };
    Some((hostport, path))
}

pub fn check_rest_api(endpoint: String, timeout_sec: isize) -> bool {
    use std::io::{Read, Write};
    let Some((hostport, path)) = parse_http_endpoint(&endpoint) else {
        return false;
    };
    let dur = std::time::Duration::from_secs(timeout_sec.max(1) as u64);
    let Ok(mut stream) = std::net::TcpStream::connect(&hostport) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(dur));
    let _ = stream.set_write_timeout(Some(dur));
    let req = format!(
        "GET {} HTTP/1.0\r\nHost: {}\r\nConnection: close\r\n\r\n",
        path, hostport
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 512];
    let Ok(n) = stream.read(&mut buf) else {
        return false;
    };
    let head = String::from_utf8_lossy(&buf[..n]);
    head.starts_with("HTTP/") && (head.contains(" 200 ") || head.contains(" 200\r"))
}

pub fn check_process(pid_path: String) -> bool {
    match read_pid(pid_path) {
        Ok(pid) => check_pid_running(pid),
        Err(_) => false,
    }
}

pub fn print_health_item(name: String, target: String, ok: bool) {
    println!("[{}] {} ({})", if ok { "OK" } else { "FAIL" }, name, target);
}

pub fn build_api_versions_request() -> Vec<u8> {
    let w = new_writer();
    w.bytes()
}
