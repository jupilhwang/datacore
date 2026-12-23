// CLI application metadata, option parsing, PID helpers, and output helpers.

use std::io::{BufRead, Write};

impl App {
    pub fn print_help(&self) {
        println!("{} {}", self.name, self.version);
        println!("{}", self.description);
        println!("Usage: {} <command> [options]", self.name);
        println!("Commands:");
        println!("  broker start|stop|status");
        println!("  topic create|list|describe|delete|alter");
        println!("  produce <topic> <value>");
        println!("  consume <topic>");
        println!("  group list|describe|delete|reset-offset");
        println!("  share-group list|describe|delete");
        println!("  acl create|list|delete");
        println!("  cluster describe|brokers|config");
        println!("  offset get|set");
        println!("  health [--readiness|--liveness]");
        println!("  version");
    }
    pub fn print_broker_help(&self) {
        println!("Usage: {} broker start [options]", self.name);
        println!("Options:");
        println!("  --config <path>   Configuration file path");
        println!("  --pid-path <path> PID file path");
        println!("  --verbose         Verbose logging");
        println!("  --debug           Debug logging");
        println!("  --daemon          Run in background");
        println!("  --force           Force operation");
    }
    pub fn print_version(&self) {
        println!("{} {}", self.name, self.version);
    }
}

pub struct App {
    pub name: String,
    pub version: String,
    pub description: String,
}

pub fn new_app() -> Box<App> {
    Box::new(App {
        name: "datacore".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        description: "DataCore - high performance Kafka-compatible broker".to_string(),
    })
}

pub struct CliOptions {
    pub config_path: String,
    pub pid_path: String,
    pub verbose: bool,
    pub debug: bool,
    pub daemon: bool,
    pub force: bool,
}

fn flag_value(args: &[String], names: &[&str]) -> Option<String> {
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        for n in names {
            if a == n {
                return args.get(i + 1).cloned();
            }
            if let Some(v) = a.strip_prefix(&format!("{}=", n)) {
                return Some(v.to_string());
            }
        }
        i += 1;
    }
    None
}

pub fn get_config_path(args: Vec<String>) -> String {
    flag_value(&args, &["--config", "-c"]).unwrap_or_else(|| "config.toml".to_string())
}

pub fn parse_options(args: Vec<String>) -> CliOptions {
    let config_path = get_config_path(args.clone());
    let pid_path = flag_value(&args, &["--pid", "--pid-path", "--pid-file"])
        .unwrap_or_else(|| "./datacore.pid".to_string());
    let has = |names: &[&str]| {
        args.iter().any(|a| {
            names
                .iter()
                .any(|n| a == n || a.starts_with(&format!("{}=", n)))
        })
    };
    CliOptions {
        config_path,
        pid_path,
        verbose: has(&["--verbose", "-v"]),
        debug: has(&["--debug"]),
        daemon: has(&["--daemon", "-d"]),
        force: has(&["--force", "-f"]),
    }
}

pub fn write_pid(path: String) -> Result<(), String> {
    std::fs::write(&path, std::process::id().to_string())
        .map_err(|e| format!("failed to write pid file {}: {}", path, e))
}

pub fn read_pid(path: String) -> Result<isize, String> {
    let data = std::fs::read_to_string(&path)
        .map_err(|e| format!("failed to read pid file {}: {}", path, e))?;
    data.trim()
        .parse::<isize>()
        .map_err(|_| format!("invalid pid in {}", path))
}

pub fn remove_pid(path: String) {
    let _ = std::fs::remove_file(path);
}

pub fn check_pid_running(pid: isize) -> bool {
    if pid <= 0 {
        return false;
    }
    std::process::Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

pub fn print_banner(app: Box<App>) {
    println!("{} {}", app.name, app.version);
    println!("{}", app.description);
}

pub fn print_startup_info(host: String, port: isize, broker_id: isize, cluster_id: String) {
    println!(
        "Starting DataCore broker_id={} cluster_id={} on {}:{}",
        broker_id, cluster_id, host, port
    );
}

pub fn print_shutdown() {
    println!("Shutting down DataCore broker...");
}

pub fn print_shutdown_complete() {
    println!("DataCore broker stopped");
}

pub struct BrokerStatus {
    pub running: bool,
    pub pid: isize,
    pub uptime: i64,
    pub host: String,
    pub port: isize,
    pub broker_id: isize,
    pub cluster_id: String,
    pub topics: isize,
    pub partitions: isize,
    pub connections: isize,
}

pub fn print_status(status: BrokerStatus) {
    println!(
        "Status: {}",
        if status.running { "running" } else { "stopped" }
    );
    println!("PID: {}", status.pid);
    println!("Uptime: {}", format_duration(status.uptime));
    println!("Address: {}:{}", status.host, status.port);
    println!("Broker ID: {}", status.broker_id);
    println!("Cluster ID: {}", status.cluster_id);
    println!(
        "Topics: {}, Partitions: {}, Connections: {}",
        status.topics, status.partitions, status.connections
    );
}

pub fn format_duration(d: i64) -> String {
    let d = d.max(0);
    let days = d / 86400;
    let hours = (d % 86400) / 3600;
    let mins = (d % 3600) / 60;
    let secs = d % 60;
    if days > 0 {
        format!("{}d {}h {}m {}s", days, hours, mins, secs)
    } else if hours > 0 {
        format!("{}h {}m {}s", hours, mins, secs)
    } else if mins > 0 {
        format!("{}m {}s", mins, secs)
    } else {
        format!("{}s", secs)
    }
}

pub fn print_progress(message: String) {
    print!("{}... ", message);
    let _ = std::io::stdout().flush();
}

pub fn print_done() {
    println!("done");
}

pub fn print_failed(err: String) {
    println!("failed: {}", err);
}

pub fn confirm(message: String) -> bool {
    print!("{} [y/N]: ", message);
    let _ = std::io::stdout().flush();
    let mut line = String::new();
    if std::io::stdin().lock().read_line(&mut line).is_err() {
        return false;
    }
    matches!(line.trim().to_lowercase().as_str(), "y" | "yes")
}
