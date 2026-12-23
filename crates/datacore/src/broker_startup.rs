// Broker CLI start/stop/status commands.

use crate::interface::cli::{App, CliOptions};

pub fn run_broker(app: Box<App>, args: Vec<String>) -> Result<(), String> {
    let sub = args.first().map(String::as_str).unwrap_or("status");
    let opts = crate::interface::cli::cmd::parse_options(args.iter().skip(1).cloned().collect());
    match sub {
        "start" => start_broker(app, opts, args),
        "stop" => stop_broker(opts),
        "status" => show_status(opts),
        other => Err(format!("unknown broker subcommand: {}", other)),
    }
}

pub fn start_broker(_app: Box<App>, opts: CliOptions, _args: Vec<String>) -> Result<(), String> {
    let conf = if !opts.config_path.is_empty() && std::path::Path::new(&opts.config_path).exists() {
        crate::config::load_config(opts.config_path.clone())?
    } else {
        crate::config::load_default_config_with_overrides(std::collections::HashMap::new())?
    };
    let logger = crate::broker_startup_helpers::init_broker_logging(conf.clone());
    let storage_result = crate::startup::init_storage(conf.clone(), *logger)?;
    let handler = crate::broker_startup_helpers::init_protocol_services(
        conf.clone(),
        storage_result.storage,
        *crate::infra::observability::new_default_logger(),
    );
    let mut server = crate::broker_startup_helpers::create_tcp_server(
        conf,
        handler,
        *crate::infra::observability::new_default_logger(),
    );
    server.start()
}

pub fn stop_broker(opts: CliOptions) -> Result<(), String> {
    let path = if opts.pid_path.is_empty() {
        "./datacore.pid".to_string()
    } else {
        opts.pid_path
    };
    let pid = crate::interface::cli::cmd::read_pid(path.clone())?;
    if !crate::interface::cli::cmd::check_pid_running(pid) {
        crate::interface::cli::cmd::remove_pid(path);
        return Err(format!("broker process {} is not running", pid));
    }
    let status = std::process::Command::new("kill")
        .arg(pid.to_string())
        .status()
        .map_err(|e| format!("failed to stop broker: {}", e))?;
    if !status.success() {
        return Err(format!("failed to stop broker process {}", pid));
    }
    crate::interface::cli::cmd::remove_pid(path);
    Ok(())
}

pub struct BrokerStats {
    pub topics: isize,
    pub partitions: isize,
    pub connections: isize,
    pub error_msg: String,
}

pub fn get_metric_value(body: String, name: String) -> isize {
    for line in body.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        let metric = parts.next().unwrap_or("");
        if metric == name {
            if let Some(v) = parts.next() {
                if let Ok(n) = v.parse::<f64>() {
                    return n as isize;
                }
            }
        }
    }
    0
}

pub fn get_broker_stats(metrics_host: String, metrics_port: isize) -> BrokerStats {
    use std::io::{Read, Write};
    let addr = format!("{}:{}", metrics_host, metrics_port);
    let mut stats = BrokerStats {
        topics: 0,
        partitions: 0,
        connections: 0,
        error_msg: String::new(),
    };
    let Ok(mut stream) = std::net::TcpStream::connect(&addr) else {
        stats.error_msg = format!("failed to connect to {}", addr);
        return stats;
    };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(2)));
    let req = format!(
        "GET /metrics HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        metrics_host
    );
    if stream.write_all(req.as_bytes()).is_err() {
        stats.error_msg = "failed to send metrics request".to_string();
        return stats;
    }
    let mut body = String::new();
    if stream.read_to_string(&mut body).is_err() {
        stats.error_msg = "failed to read metrics response".to_string();
        return stats;
    }
    let body = body
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or(body);
    stats.topics = get_metric_value(body.clone(), "datacore_topics_total".to_string());
    stats.partitions = get_metric_value(body.clone(), "datacore_partitions_total".to_string());
    stats.connections = get_metric_value(body, "datacore_connections_active".to_string());
    stats
}

pub fn show_status(opts: CliOptions) -> Result<(), String> {
    let path = if opts.pid_path.is_empty() {
        "./datacore.pid".to_string()
    } else {
        opts.pid_path
    };
    match crate::interface::cli::cmd::read_pid(path) {
        Ok(pid) => {
            let running = crate::interface::cli::cmd::check_pid_running(pid);
            println!("broker pid={} running={}", pid, running);
            Ok(())
        }
        Err(_) => {
            println!("broker is not running");
            Ok(())
        }
    }
}
