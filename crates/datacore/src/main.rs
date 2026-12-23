// DataCore Rust broker entry point.
use datacore::config;
use datacore::infra::storage::plugins::memory::MemoryStore;
use datacore::interface::server::broker_server;
use std::collections::HashMap;
use std::process::ExitCode;
use std::sync::Arc;

fn print_help() {
    println!("DataCore {} (Rust)", env!("CARGO_PKG_VERSION"));
    println!("Usage: datacore <command> [options]");
    println!(
        "  broker start [--config=config.toml] [--broker-port=9092] [--storage-engine=memory]"
    );
    println!("  topic <create|list|delete|describe> [--broker=host:port] ...");
    println!("  produce <topic> <message> [--key=...] [--partition=N] [--broker=host:port]");
    println!(
        "  consume <topic> [--partition=N] [--offset=N] [--max-messages=N] [--broker=host:port]"
    );
    println!("  health [--broker=host:port]");
    println!("  version");
    println!("  help");
}

fn parse_flags(args: &[String]) -> (Option<String>, HashMap<String, String>) {
    let mut config_path: Option<String> = None;
    let mut flags = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if let Some(rest) = arg.strip_prefix("--") {
            if let Some((k, v)) = rest.split_once('=') {
                if k == "config" {
                    config_path = Some(v.to_string());
                } else {
                    flags.insert(k.to_string(), v.to_string());
                }
            } else if i + 1 < args.len() && !args[i + 1].starts_with("--") {
                let v = args[i + 1].clone();
                i += 1;
                if rest == "config" {
                    config_path = Some(v);
                } else {
                    flags.insert(rest.to_string(), v);
                }
            }
        }
        i += 1;
    }
    (config_path, flags)
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("help") | Some("-h") | Some("--help") => {
            print_help();
            ExitCode::SUCCESS
        }
        Some("version") | Some("-v") | Some("--version") => {
            println!("DataCore {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some("broker") => {
            let sub = args.get(1).map(String::as_str).unwrap_or("");
            if sub != "start" {
                eprintln!("Usage: datacore broker start [options]");
                return ExitCode::from(1);
            }
            let (config_path, flags) = parse_flags(&args[2..]);
            let path = config_path.or_else(|| {
                if std::path::Path::new("config.toml").exists() {
                    Some("config.toml".to_string())
                } else {
                    None
                }
            });
            let cfg = match path {
                Some(p) => config::load_config_with_args(p, flags),
                None => config::load_default_config_with_overrides(flags),
            };
            let cfg = match cfg {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("Error: {}", e);
                    return ExitCode::from(1);
                }
            };
            if cfg.get_storage_engine() != "memory" {
                eprintln!(
                    "[datacore] storage engine '{}' not implemented in Rust core yet; using memory",
                    cfg.storage.engine
                );
            }
            let store = Arc::new(MemoryStore::new());
            if let Err(e) = broker_server::run_broker_server(cfg, store) {
                eprintln!("Error: {}", e);
                return ExitCode::from(1);
            }
            ExitCode::SUCCESS
        }
        Some("topic") => match datacore::interface::cli::broker_client::run_topic(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {}", e);
                ExitCode::from(1)
            }
        },
        Some("produce") => match datacore::interface::cli::broker_client::run_produce(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {}", e);
                ExitCode::from(1)
            }
        },
        Some("consume") => match datacore::interface::cli::broker_client::run_consume(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {}", e);
                ExitCode::from(1)
            }
        },
        Some("health") => match datacore::interface::cli::broker_client::run_health(&args[1..]) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("Error: {}", e);
                ExitCode::from(1)
            }
        },
        Some(cmd) => {
            eprintln!(
                "Command '{}' is not implemented in the Rust broker yet",
                cmd
            );
            ExitCode::from(1)
        }
    }
}
