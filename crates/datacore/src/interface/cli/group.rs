// Kafka consumer group CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

pub fn print_group_help() {
    println!("Usage: datacore group <list|describe|delete|reset-offset> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --group <group-id>");
    println!("  --topic <topic>");
    println!("  --partition <n>");
    println!("  --offset <n>");
    println!("  --to-earliest | --to-latest");
}

pub struct GroupOptions {
    pub bootstrap_server: String,
    pub group_id: String,
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub to_earliest: bool,
    pub to_latest: bool,
}

pub fn parse_group_options(args: Vec<String>) -> GroupOptions {
    let mut opts = GroupOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        group_id: String::new(),
        topic: String::new(),
        partition: 0,
        offset: 0,
        to_earliest: false,
        to_latest: false,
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
            "--topic" | "-t" => opts.topic = value(),
            "--partition" | "-p" => {
                if let Ok(n) = value().parse() {
                    opts.partition = n;
                }
            }
            "--offset" | "-o" => {
                if let Ok(n) = value().parse() {
                    opts.offset = n;
                }
            }
            "--to-earliest" => opts.to_earliest = true,
            "--to-latest" => opts.to_latest = true,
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

fn print_group_list_response(resp: Vec<u8>) {
    let mut r = new_reader(resp);
    if r.read_i32().is_err() {
        return;
    }
    let _error = r.read_i16().unwrap_or(0);
    let count = r.read_array_len().unwrap_or(0);
    for _ in 0..count {
        let g = r.read_string().unwrap_or_default();
        let protocol = r.read_string().unwrap_or_default();
        println!("{}\t{}", g, protocol);
    }
}

pub fn run_group_list(opts: GroupOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        16,
        0,
        build_list_groups_request(),
    )?;
    let resp = read_kafka_response(conn)?;
    print_group_list_response(resp);
    Ok(())
}

pub fn run_group_describe(opts: GroupOptions) -> Result<(), String> {
    if opts.group_id.is_empty() {
        return Err("group id is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        15,
        0,
        build_describe_groups_request(opts.group_id),
    )?;
    let resp = read_kafka_response(conn)?;
    println!("Group description response ({} bytes)", resp.len());
    Ok(())
}

pub fn run_group_delete(opts: GroupOptions) -> Result<(), String> {
    if opts.group_id.is_empty() {
        return Err("group id is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        42,
        1,
        build_delete_groups_request_v2(opts.group_id),
    )?;
    let resp = read_kafka_response(conn)?;
    println!("Delete group response ({} bytes)", resp.len());
    Ok(())
}

pub fn run_group_reset_offset(opts: GroupOptions) -> Result<(), String> {
    if opts.group_id.is_empty() || opts.topic.is_empty() {
        return Err("group id and topic are required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    let target = if opts.to_earliest {
        crate::interface::cli::consume::get_list_offset(
            conn.try_clone().map_err(|e| e.to_string())?,
            opts.topic.clone(),
            opts.partition,
            -2,
        )?
    } else if opts.to_latest {
        crate::interface::cli::consume::get_list_offset(
            conn.try_clone().map_err(|e| e.to_string())?,
            opts.topic.clone(),
            opts.partition,
            -1,
        )?
    } else {
        opts.offset
    };
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        8,
        2,
        build_group_offset_commit_request(
            opts.group_id.clone(),
            opts.topic.clone(),
            opts.partition,
            target,
        ),
    )?;
    let _resp = read_kafka_response(conn)?;
    println!("Committed offset {} for group {}", target, opts.group_id);
    Ok(())
}

pub fn build_group_offset_commit_request(
    group_id: String,
    topic: String,
    partition: isize,
    offset: i64,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_string(group_id);
    w.write_i32(-1); // generation_id
    w.write_string(String::new()); // member_id
    w.write_i64(-1); // retention_time
    w.write_array_len(1);
    w.write_string(topic);
    w.write_array_len(1);
    w.write_i32(partition as i32);
    w.write_i64(offset);
    w.write_nullable_string(Some(String::new())); // metadata
    w.bytes()
}

pub fn build_list_groups_request() -> Vec<u8> {
    Vec::new()
}

pub fn build_delete_groups_request_v2(group_id: String) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(group_id);
    w.bytes()
}

pub fn build_describe_groups_request(group_id: String) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(group_id);
    w.bytes()
}
