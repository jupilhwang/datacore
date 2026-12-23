// Kafka cluster CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{
    build_metadata_request, connect_broker, read_kafka_response, send_kafka_request,
};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

pub struct ClusterOptions {
    pub bootstrap_server: String,
    pub config_path: String,
}

pub fn parse_cluster_options(args: Vec<String>) -> ClusterOptions {
    let mut opts = ClusterOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        config_path: "config.toml".to_string(),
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
            "--config" | "-c" => opts.config_path = value(),
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_cluster_describe(opts: ClusterOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        3,
        2,
        build_metadata_request(Vec::new()),
    )?;
    let resp = read_kafka_response(conn)?;
    let info = parse_cluster_metadata_response(resp);
    println!("Cluster ID: {}", info.cluster_id);
    println!("Controller ID: {}", info.controller_id);
    println!("Brokers: {}", info.brokers.len());
    Ok(())
}

pub fn run_cluster_brokers(opts: ClusterOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        3,
        2,
        build_metadata_request(Vec::new()),
    )?;
    let resp = read_kafka_response(conn)?;
    for b in parse_cluster_metadata_response(resp).brokers {
        println!("{}\t{}:{}\t{}", b.broker_id, b.host, b.port, b.rack);
    }
    Ok(())
}

pub fn run_cluster_config(opts: ClusterOptions) -> Result<(), String> {
    if std::path::Path::new(&opts.config_path).exists() {
        let conf = crate::config::load_config(opts.config_path.clone())?;
        println!("broker_id = {}", conf.broker.broker_id);
        println!("cluster_id = {}", conf.broker.cluster_id);
        println!("listen = {}:{}", conf.broker.host, conf.broker.port);
        println!("storage_engine = {}", conf.storage.engine);
    } else {
        println!("config file not found: {}", opts.config_path);
    }
    Ok(())
}

pub fn print_cluster_help() {
    println!("Usage: datacore cluster <describe|brokers|config> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --config <path>");
}

pub struct ClusterInfo {
    pub cluster_id: String,
    pub controller_id: isize,
    pub brokers: Vec<BrokerSummary>,
}

pub struct BrokerSummary {
    pub broker_id: isize,
    pub host: String,
    pub port: isize,
    pub rack: String,
}

pub fn parse_cluster_metadata_response(response: Vec<u8>) -> ClusterInfo {
    let mut r = new_reader(response);
    let mut info = ClusterInfo {
        cluster_id: String::new(),
        controller_id: -1,
        brokers: Vec::new(),
    };
    if r.read_i32().is_err() {
        return info;
    }
    let broker_count = r.read_array_len().unwrap_or(0);
    for _ in 0..broker_count {
        let broker_id = r.read_i32().unwrap_or(0) as isize;
        let host = r.read_string().unwrap_or_default();
        let port = r.read_i32().unwrap_or(0) as isize;
        let rack = r.read_nullable_string().unwrap_or_default();
        info.brokers.push(BrokerSummary {
            broker_id,
            host,
            port,
            rack,
        });
    }
    info.cluster_id = r.read_nullable_string().unwrap_or_default();
    info.controller_id = r.read_i32().unwrap_or(-1) as isize;
    info
}

pub fn build_describe_cluster_configs_request() -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_i8(4); // BROKER
    w.write_string(String::new());
    w.write_i32(-1); // null config names
    w.bytes()
}

pub struct ClusterMetricsInfo {
    pub topics: isize,
    pub partitions: isize,
    pub connections: isize,
    pub err: String,
}

pub fn get_cluster_metrics(metrics_host: String, metrics_port: isize) -> ClusterMetricsInfo {
    use std::io::{Read, Write};
    let mut info = ClusterMetricsInfo {
        topics: 0,
        partitions: 0,
        connections: 0,
        err: String::new(),
    };
    let addr = format!("{}:{}", metrics_host, metrics_port);
    let Ok(mut stream) = std::net::TcpStream::connect(&addr) else {
        info.err = format!("failed to connect to {}", addr);
        return info;
    };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_secs(2)));
    let req = format!(
        "GET /metrics HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        metrics_host
    );
    if stream.write_all(req.as_bytes()).is_err() {
        info.err = "failed to send request".to_string();
        return info;
    }
    let mut body = String::new();
    if stream.read_to_string(&mut body).is_err() {
        info.err = "failed to read response".to_string();
        return info;
    }
    let body = body
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or(body);
    info.topics = get_metric_value_cli(body.clone(), "datacore_topics_total".to_string());
    info.partitions = get_metric_value_cli(body.clone(), "datacore_partitions_total".to_string());
    info.connections = get_metric_value_cli(body, "datacore_connections_active".to_string());
    info
}

pub fn get_metric_value_cli(body: String, name: String) -> isize {
    for line in body.lines() {
        let line = line.trim();
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        if parts.next() == Some(name.as_str()) {
            if let Some(v) = parts.next() {
                if let Ok(n) = v.parse::<f64>() {
                    return n as isize;
                }
            }
        }
    }
    0
}
