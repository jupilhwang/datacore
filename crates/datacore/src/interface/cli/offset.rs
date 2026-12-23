// Kafka offset CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

pub struct OffsetOptions {
    pub bootstrap_server: String,
    pub group_id: String,
    pub topic: String,
    pub partition: isize,
    pub offset: i64,
    pub to_earliest: bool,
    pub to_latest: bool,
}

pub fn parse_offset_options(args: Vec<String>) -> OffsetOptions {
    let mut opts = OffsetOptions {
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
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_offset_get(opts: OffsetOptions) -> Result<(), String> {
    if opts.group_id.is_empty() || opts.topic.is_empty() {
        return Err("group id and topic are required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server)?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        9,
        1,
        build_offset_fetch_request(opts.group_id, opts.topic, opts.partition),
    )?;
    let resp = read_kafka_response(conn)?;
    let offset = parse_offset_fetch_response(resp);
    println!("{}", offset);
    Ok(())
}

pub fn run_offset_set(opts: OffsetOptions) -> Result<(), String> {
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
        build_offset_commit_request(opts.group_id, opts.topic, opts.partition, target),
    )?;
    let _resp = read_kafka_response(conn)?;
    println!("Committed offset {}", target);
    Ok(())
}

pub fn print_offset_help() {
    println!("Usage: datacore offset <get|set> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --group <group-id>");
    println!("  --topic <topic>");
    println!("  --partition <n>");
    println!("  --offset <n>");
    println!("  --to-earliest | --to-latest");
}

pub fn build_offset_fetch_request(group_id: String, topic: String, partition: isize) -> Vec<u8> {
    let mut w = new_writer();
    w.write_string(group_id);
    w.write_array_len(1);
    w.write_string(topic);
    w.write_array_len(1);
    w.write_i32(partition as i32);
    w.bytes()
}

pub fn build_offset_commit_request(
    group_id: String,
    topic: String,
    partition: isize,
    offset: i64,
) -> Vec<u8> {
    crate::interface::cli::group::build_group_offset_commit_request(
        group_id, topic, partition, offset,
    )
}

pub fn parse_offset_fetch_response(response: Vec<u8>) -> i64 {
    let mut r = new_reader(response);
    if r.read_i32().is_err() {
        return -1;
    }
    let topic_count = r.read_array_len().unwrap_or(0);
    for _ in 0..topic_count {
        let _topic = r.read_string().unwrap_or_default();
        let part_count = r.read_array_len().unwrap_or(0);
        for _ in 0..part_count {
            let _partition = r.read_i32().unwrap_or(0);
            let offset = r.read_i64().unwrap_or(-1);
            let _metadata = r.read_nullable_string().unwrap_or_default();
            let _error = r.read_i16().unwrap_or(0);
            return offset;
        }
    }
    -1
}
