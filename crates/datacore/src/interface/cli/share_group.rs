// Kafka share group CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

pub struct ShareGroupOptions {
    pub bootstrap_server: String,
    pub group_id: String,
}

pub fn parse_share_group_options(args: Vec<String>) -> ShareGroupOptions {
    let mut opts = ShareGroupOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        group_id: String::new(),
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
            "--group" | "--group-id" | "-g" => opts.group_id = value(),
            other if !other.starts_with('-') => {
                if opts.group_id.is_empty() {
                    opts.group_id = a;
                }
            }
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_share_group_list(opts: ShareGroupOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        16,
        0,
        build_list_share_groups_request(),
    )?;
    let resp = read_kafka_response(conn)?;
    for g in parse_list_groups_response(resp) {
        println!("{}\t{}", g.group_id, g.state);
    }
    Ok(())
}

pub fn run_share_group_describe(opts: ShareGroupOptions) -> Result<(), String> {
    if opts.group_id.is_empty() {
        return Err("group id is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        15,
        0,
        crate::interface::cli::group::build_describe_groups_request(opts.group_id),
    )?;
    let resp = read_kafka_response(conn)?;
    println!("Share group description response ({} bytes)", resp.len());
    Ok(())
}

pub fn run_share_group_delete(opts: ShareGroupOptions) -> Result<(), String> {
    if opts.group_id.is_empty() {
        return Err("group id is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        42,
        1,
        build_delete_groups_request(opts.group_id),
    )?;
    let resp = read_kafka_response(conn)?;
    println!("Delete share group response ({} bytes)", resp.len());
    Ok(())
}

pub fn print_share_group_help() {
    println!("Usage: datacore share-group <list|describe|delete> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --group <group-id>");
}

pub struct GroupSummary {
    pub group_id: String,
    pub state: String,
}

pub fn build_list_share_groups_request() -> Vec<u8> {
    Vec::new()
}

pub fn build_delete_groups_request(group_id: String) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(group_id);
    w.bytes()
}

pub fn parse_list_groups_response(response: Vec<u8>) -> Vec<GroupSummary> {
    let mut r = new_reader(response);
    let Ok(_corr) = r.read_i32() else {
        return Vec::new();
    };
    let _error = r.read_i16().unwrap_or(0);
    let count = r.read_array_len().unwrap_or(0);
    let mut out = Vec::new();
    for _ in 0..count {
        let group_id = match r.read_string() {
            Ok(s) => s,
            Err(_) => break,
        };
        let protocol = r.read_string().unwrap_or_default();
        out.push(GroupSummary {
            group_id,
            state: protocol,
        });
    }
    out
}
