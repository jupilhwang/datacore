// Kafka consume CLI command and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};
use std::io::Read;

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

#[derive(Clone)]
pub struct ConsumeOptions {
    pub bootstrap_server: String,
    pub topic: String,
    pub partition: isize,
    pub group: String,
    pub offset: String,
    pub max_messages: isize,
    pub timeout_ms: isize,
    pub from_beginning: bool,
}

pub fn set_bootstrap_server_opt(
    mut opts: ConsumeOptions,
    args: Vec<String>,
    i: isize,
) -> ConsumeOptions {
    opts.bootstrap_server = arg_or_default(&args, i);
    opts
}
pub fn set_topic_opt(mut opts: ConsumeOptions, args: Vec<String>, i: isize) -> ConsumeOptions {
    opts.topic = arg_or_default(&args, i);
    opts
}
pub fn set_partition_opt(mut opts: ConsumeOptions, args: Vec<String>, i: isize) -> ConsumeOptions {
    if let Ok(n) = arg_or_default(&args, i).parse() {
        opts.partition = n;
    }
    opts
}
pub fn set_group_opt(mut opts: ConsumeOptions, args: Vec<String>, i: isize) -> ConsumeOptions {
    opts.group = arg_or_default(&args, i);
    opts
}
pub fn set_offset_opt(mut opts: ConsumeOptions, args: Vec<String>, i: isize) -> ConsumeOptions {
    opts.offset = arg_or_default(&args, i);
    opts
}
pub fn set_max_messages_opt(
    mut opts: ConsumeOptions,
    args: Vec<String>,
    i: isize,
) -> ConsumeOptions {
    if let Ok(n) = arg_or_default(&args, i).parse() {
        opts.max_messages = n;
    }
    opts
}
pub fn set_from_beginning_opt(mut opts: ConsumeOptions) -> ConsumeOptions {
    opts.from_beginning = true;
    opts.offset = "earliest".to_string();
    opts
}
pub fn set_positional_topic(mut opts: ConsumeOptions, arg: String) -> ConsumeOptions {
    if opts.topic.is_empty() {
        opts.topic = arg;
    }
    opts
}

pub fn parse_consume_options(args: Vec<String>) -> ConsumeOptions {
    let mut opts = ConsumeOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        topic: String::new(),
        partition: 0,
        group: String::new(),
        offset: "latest".to_string(),
        max_messages: 10,
        timeout_ms: 5000,
        from_beginning: false,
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
            "--bootstrap-server" | "-b" => {
                let v = value();
                opts = set_bootstrap_server_opt(opts, vec![v], 0);
            }
            "--topic" | "-t" => {
                let v = value();
                opts = set_topic_opt(opts, vec![v], 0);
            }
            "--partition" | "-p" => {
                let v = value();
                opts = set_partition_opt(opts, vec![v], 0);
            }
            "--group" | "--group-id" | "-g" => {
                let v = value();
                opts = set_group_opt(opts, vec![v], 0);
            }
            "--offset" | "-o" => {
                let v = value();
                opts = set_offset_opt(opts, vec![v], 0);
            }
            "--max-messages" | "-n" => {
                let v = value();
                opts = set_max_messages_opt(opts, vec![v], 0);
            }
            "--timeout-ms" | "--timeout" => {
                if let Ok(n) = value().parse() {
                    opts.timeout_ms = n;
                }
            }
            "--from-beginning" => opts = set_from_beginning_opt(opts),
            other if !other.starts_with('-') => {
                opts = set_positional_topic(opts, a);
            }
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn print_record(
    record: ConsumedRecord,
    opts: ConsumeOptions,
    topic: String,
    partition: isize,
) -> i64 {
    let key = String::from_utf8_lossy(&record.key);
    let value = String::from_utf8_lossy(&record.value);
    if opts.group.is_empty() {
        println!(
            "{}:{}:{} key={} value={}",
            topic, partition, record.offset, key, value
        );
    } else {
        println!(
            "{}:{}:{} key={} value={} timestamp={}",
            topic, partition, record.offset, key, value, record.timestamp
        );
    }
    record.timestamp
}

pub fn should_stop_consuming(message_count: isize, max_messages: isize) -> bool {
    max_messages > 0 && message_count >= max_messages
}

pub fn fetch_and_process_records(
    conn: std::net::TcpStream,
    opts: ConsumeOptions,
    fetch_offset: i64,
    message_count: isize,
) -> (i64, isize, bool) {
    let body = build_fetch_request(
        opts.topic.clone(),
        opts.partition,
        fetch_offset,
        1024 * 1024,
        opts.timeout_ms,
    );
    let clone = match conn.try_clone() {
        Ok(c) => c,
        Err(_) => return (fetch_offset, message_count, true),
    };
    if send_kafka_request(clone, 1, 0, body).is_err() {
        return (fetch_offset, message_count, true);
    }
    let response = match read_kafka_response(conn) {
        Ok(r) => r,
        Err(_) => return (fetch_offset, message_count, true),
    };
    let records = parse_fetch_response(response);
    let mut offset = fetch_offset;
    let mut count = message_count;
    for r in records {
        offset = offset.max(r.offset + 1);
        count += 1;
        let _ = print_record(r, opts.clone(), opts.topic.clone(), opts.partition);
        if should_stop_consuming(count, opts.max_messages) {
            return (offset, count, true);
        }
    }
    (offset, count, false)
}

pub fn run_consume(opts: ConsumeOptions) -> Result<(), String> {
    if opts.topic.is_empty() {
        return Err("topic is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    let mut fetch_offset =
        get_starting_offset(conn.try_clone().map_err(|e| e.to_string())?, opts.clone())?;
    let mut message_count = 0isize;
    let mut empty_rounds = 0;
    loop {
        let (next_offset, count, stop) = fetch_and_process_records(
            conn.try_clone().map_err(|e| e.to_string())?,
            opts.clone(),
            fetch_offset,
            message_count,
        );
        if count == message_count && !stop {
            empty_rounds += 1;
            if empty_rounds >= 3 {
                break;
            }
        } else {
            empty_rounds = 0;
        }
        fetch_offset = next_offset;
        message_count = count;
        if stop || should_stop_consuming(message_count, opts.max_messages) {
            break;
        }
    }
    Ok(())
}

pub struct ConsumedRecord {
    pub offset: i64,
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub timestamp: i64,
}

pub fn get_starting_offset(conn: std::net::TcpStream, opts: ConsumeOptions) -> Result<i64, String> {
    if opts.from_beginning || opts.offset.eq_ignore_ascii_case("earliest") {
        return get_list_offset(conn, opts.topic, opts.partition, -2);
    }
    if opts.offset.is_empty() || opts.offset.eq_ignore_ascii_case("latest") {
        return get_list_offset(conn, opts.topic, opts.partition, -1);
    }
    opts.offset
        .parse::<i64>()
        .map_err(|_| format!("invalid offset: {}", opts.offset))
}

pub fn get_list_offset(
    conn: std::net::TcpStream,
    topic: String,
    partition: isize,
    timestamp: i64,
) -> Result<i64, String> {
    let body = build_list_offsets_request(topic, partition, timestamp);
    send_kafka_request(conn.try_clone().map_err(|e| e.to_string())?, 2, 1, body)?;
    let response = read_kafka_response(conn)?;
    parse_list_offsets_response(response)
}

pub fn build_list_offsets_request(topic: String, partition: isize, timestamp: i64) -> Vec<u8> {
    let mut w = new_writer();
    w.write_i32(-1); // replica_id
    w.write_array_len(1);
    w.write_string(topic);
    w.write_array_len(1);
    w.write_i32(partition as i32);
    w.write_i64(timestamp);
    w.bytes()
}

pub fn parse_list_offsets_response(response: Vec<u8>) -> Result<i64, String> {
    let mut r = new_reader(response);
    let _corr = r.read_i32()?;
    let topic_count = r.read_array_len()?;
    if topic_count <= 0 {
        return Err("empty ListOffsets response".to_string());
    }
    let _topic = r.read_string()?;
    let part_count = r.read_array_len()?;
    if part_count <= 0 {
        return Err("empty ListOffsets partitions".to_string());
    }
    let _partition = r.read_i32()?;
    let error_code = r.read_i16()?;
    if error_code != 0 {
        return Err(format!("ListOffsets failed with code {}", error_code));
    }
    let _timestamp = r.read_i64()?;
    let offset = r.read_i64()?;
    Ok(offset)
}

pub fn write_negative_i32(mut body: Vec<u8>) {
    body.extend_from_slice(&(-1i32).to_be_bytes());
}

pub fn write_zeroes(mut body: Vec<u8>, count: isize) {
    for _ in 0..count.max(0) {
        body.push(0);
    }
}

pub fn build_fetch_request(
    topic: String,
    partition: isize,
    offset: i64,
    max_bytes: isize,
    timeout_ms: isize,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_i32(-1); // replica_id
    w.write_i32(timeout_ms as i32);
    w.write_i32(1); // min_bytes
    w.write_array_len(1);
    w.write_string(topic);
    w.write_array_len(1);
    w.write_i32(partition as i32);
    w.write_i64(offset);
    w.write_i32(max_bytes as i32);
    w.bytes()
}

pub fn parse_fetch_response(response: Vec<u8>) -> Vec<ConsumedRecord> {
    let mut r = new_reader(response);
    let Ok(_corr) = r.read_i32() else {
        return Vec::new();
    };
    let Ok(topic_count) = r.read_array_len() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for _ in 0..topic_count {
        let Ok(_topic) = r.read_string() else {
            break;
        };
        let Ok(part_count) = r.read_array_len() else {
            break;
        };
        for _ in 0..part_count {
            let Ok(_partition) = r.read_i32() else {
                return out;
            };
            let Ok(_error) = r.read_i16() else {
                return out;
            };
            let Ok(_hwm) = r.read_i64() else {
                return out;
            };
            let Ok(data) = r.read_bytes() else {
                return out;
            };
            out.extend(try_parse_record_batch(data, 0));
        }
    }
    out
}

pub fn try_parse_record_batch(data: Vec<u8>, start: isize) -> Vec<ConsumedRecord> {
    let start = start.max(0) as usize;
    if start >= data.len() {
        return Vec::new();
    }
    let slice = data[start..].to_vec();
    if let Ok(batch) = crate::infra::protocol::kafka::codec::parse_record_batch(slice.clone()) {
        return batch
            .records
            .into_iter()
            .enumerate()
            .map(|(i, r)| ConsumedRecord {
                offset: batch.base_offset + i as i64,
                key: r.key,
                value: r.value,
                timestamp: r.timestamp,
            })
            .collect();
    }
    if let Ok(batch) = crate::infra::protocol::kafka::codec::parse_message_set(slice) {
        return batch
            .records
            .into_iter()
            .enumerate()
            .map(|(i, r)| ConsumedRecord {
                offset: batch.base_offset + i as i64,
                key: r.key,
                value: r.value,
                timestamp: r.timestamp,
            })
            .collect();
    }
    Vec::new()
}

pub fn print_consume_help() {
    println!("Usage: datacore consume <topic> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --partition <n>");
    println!("  --group <group-id>");
    println!("  --offset <earliest|latest|n>");
    println!("  --from-beginning");
    println!("  --max-messages <n>");
    println!("  --timeout-ms <ms>");
}
