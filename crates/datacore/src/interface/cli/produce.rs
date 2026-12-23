// Kafka produce CLI command and protocol helpers.

use crate::domain::{ControlRecordType, Record};
use crate::infra::protocol::kafka::codec::{encode_record_batch, new_reader, new_writer};
use crate::interface::cli::topic::{connect_broker, read_kafka_response, send_kafka_request};
use std::io::{BufRead, Read};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn arg_or_default(args: &[String], i: isize) -> String {
    args.get(i.max(0) as usize).cloned().unwrap_or_default()
}

#[derive(Clone)]
pub struct ProduceOptions {
    pub bootstrap_server: String,
    pub topic: String,
    pub partition: isize,
    pub key: String,
    pub value: String,
    pub file: String,
    pub stdin: bool,
    pub timeout_ms: isize,
    pub acks: isize,
}

pub fn set_produce_bootstrap_server(
    mut opts: ProduceOptions,
    args: Vec<String>,
    i: isize,
) -> ProduceOptions {
    opts.bootstrap_server = arg_or_default(&args, i);
    opts
}
pub fn set_produce_topic(mut opts: ProduceOptions, args: Vec<String>, i: isize) -> ProduceOptions {
    opts.topic = arg_or_default(&args, i);
    opts
}
pub fn set_produce_partition(
    mut opts: ProduceOptions,
    args: Vec<String>,
    i: isize,
) -> ProduceOptions {
    if let Ok(n) = arg_or_default(&args, i).parse() {
        opts.partition = n;
    }
    opts
}
pub fn set_produce_key(mut opts: ProduceOptions, args: Vec<String>, i: isize) -> ProduceOptions {
    opts.key = arg_or_default(&args, i);
    opts
}
pub fn set_produce_value(mut opts: ProduceOptions, args: Vec<String>, i: isize) -> ProduceOptions {
    opts.value = arg_or_default(&args, i);
    opts
}
pub fn set_produce_file(mut opts: ProduceOptions, args: Vec<String>, i: isize) -> ProduceOptions {
    opts.file = arg_or_default(&args, i);
    opts
}
pub fn set_produce_stdin(mut opts: ProduceOptions) -> ProduceOptions {
    opts.stdin = true;
    opts
}
pub fn set_produce_acks(mut opts: ProduceOptions, args: Vec<String>, i: isize) -> ProduceOptions {
    if let Ok(n) = arg_or_default(&args, i).parse() {
        opts.acks = n;
    }
    opts
}
pub fn set_produce_positional_topic(mut opts: ProduceOptions, arg: String) -> ProduceOptions {
    if opts.topic.is_empty() {
        opts.topic = arg;
    } else if opts.value.is_empty() {
        opts.value = arg;
    }
    opts
}

pub fn parse_produce_options(args: Vec<String>) -> ProduceOptions {
    let mut opts = ProduceOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        topic: String::new(),
        partition: 0,
        key: String::new(),
        value: String::new(),
        file: String::new(),
        stdin: false,
        timeout_ms: 5000,
        acks: 1,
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
                opts = set_produce_bootstrap_server(opts, vec![v], 0);
            }
            "--topic" | "-t" => {
                let v = value();
                opts = set_produce_topic(opts, vec![v], 0);
            }
            "--partition" | "-p" => {
                let v = value();
                opts = set_produce_partition(opts, vec![v], 0);
            }
            "--key" | "-k" => {
                let v = value();
                opts = set_produce_key(opts, vec![v], 0);
            }
            "--value" | "-v" => {
                let v = value();
                opts = set_produce_value(opts, vec![v], 0);
            }
            "--file" | "-f" => {
                let v = value();
                opts = set_produce_file(opts, vec![v], 0);
            }
            "--timeout-ms" | "--timeout" => {
                if let Ok(n) = value().parse() {
                    opts.timeout_ms = n;
                }
            }
            "--acks" => {
                let v = value();
                opts = set_produce_acks(opts, vec![v], 0);
            }
            "--stdin" => opts = set_produce_stdin(opts),
            other if !other.starts_with('-') => {
                opts = set_produce_positional_topic(opts, a);
            }
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn collect_messages_from_file(
    _messages: Vec<ProduceMessage>,
    file: String,
    key: String,
) -> Result<(), String> {
    let content = std::fs::read_to_string(&file)
        .map_err(|e| format!("failed to read file {}: {}", file, e))?;
    for _line in content.lines() {
        let _ = key.as_bytes();
    }
    Ok(())
}

pub fn collect_messages_from_stdin(_messages: Vec<ProduceMessage>, _key: String) {
    let mut s = String::new();
    let _ = std::io::stdin().read_to_string(&mut s);
}

pub fn collect_messages(opts: ProduceOptions) -> Result<Vec<ProduceMessage>, String> {
    let key = opts.key.as_bytes().to_vec();
    let mut out = Vec::new();
    if !opts.file.is_empty() {
        let content = std::fs::read_to_string(&opts.file)
            .map_err(|e| format!("failed to read file {}: {}", opts.file, e))?;
        for line in content.lines() {
            out.push(ProduceMessage {
                key: key.clone(),
                value: line.as_bytes().to_vec(),
            });
        }
    } else if opts.stdin {
        for line in std::io::stdin().lock().lines().flatten() {
            out.push(ProduceMessage {
                key: key.clone(),
                value: line.into_bytes(),
            });
        }
    } else if !opts.value.is_empty() {
        out.push(ProduceMessage {
            key,
            value: opts.value.into_bytes(),
        });
    }
    if out.is_empty() {
        return Err("no messages to produce".to_string());
    }
    Ok(out)
}

pub fn send_produce_request(
    conn: std::net::TcpStream,
    topic: String,
    partition: isize,
    messages: Vec<ProduceMessage>,
    acks: isize,
    timeout_ms: isize,
) -> Result<ProduceResult, String> {
    let body = build_produce_request(topic, partition, messages, acks, timeout_ms);
    send_kafka_request(conn.try_clone().map_err(|e| e.to_string())?, 0, 0, body)?;
    let response = read_kafka_response(conn)?;
    parse_produce_response(response)
}

pub fn run_produce(opts: ProduceOptions) -> Result<(), String> {
    if opts.topic.is_empty() {
        return Err("topic is required".to_string());
    }
    let messages = collect_messages(opts.clone())?;
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    let result = send_produce_request(
        conn,
        opts.topic.clone(),
        opts.partition,
        messages,
        opts.acks,
        opts.timeout_ms,
    )?;
    if result.error_code != 0 {
        return Err(format!(
            "produce failed with error code {}",
            result.error_code
        ));
    }
    println!(
        "Produced to {} base_offset={}",
        opts.topic, result.base_offset
    );
    Ok(())
}

#[derive(Clone)]
pub struct ProduceMessage {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
}

pub struct ProduceResult {
    pub base_offset: i64,
    pub error_code: i16,
}

pub fn build_produce_request(
    topic: String,
    partition: isize,
    messages: Vec<ProduceMessage>,
    acks: isize,
    timeout_ms: isize,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_i16(acks as i16);
    w.write_i32(timeout_ms as i32);
    w.write_array_len(1);
    w.write_string(topic);
    w.write_array_len(1);
    w.write_i32(partition as i32);
    w.write_bytes(build_record_batch(messages));
    w.bytes()
}

pub fn build_record_batch(messages: Vec<ProduceMessage>) -> Vec<u8> {
    let now = now_ms();
    let records: Vec<Record> = messages
        .into_iter()
        .map(|m| Record {
            key: m.key,
            value: m.value,
            headers: std::collections::HashMap::new(),
            timestamp: now,
            compression_type: 0,
            is_control_record: false,
            control_type: ControlRecordType::none,
            producer_id: -1,
            producer_epoch: -1,
        })
        .collect();
    encode_record_batch(records, 0)
}

pub fn encode_record(msg: ProduceMessage, offset_delta: isize, timestamp_delta: i64) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(0u8);
    body.extend_from_slice(&encode_signed_varint(timestamp_delta));
    body.extend_from_slice(&encode_signed_varint(offset_delta as i64));
    body.extend_from_slice(&encode_signed_varint(msg.key.len() as i64));
    body.extend_from_slice(&msg.key);
    body.extend_from_slice(&encode_signed_varint(msg.value.len() as i64));
    body.extend_from_slice(&msg.value);
    body.extend_from_slice(&encode_signed_varint(0));
    let mut out = encode_varint(body.len() as isize);
    out.extend_from_slice(&body);
    out
}

pub fn encode_varint(mut val: isize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut v = val as u64;
    loop {
        if v < 0x80 {
            out.push(v as u8);
            break;
        }
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    let _ = &mut val;
    out
}

pub fn encode_signed_varint(val: i64) -> Vec<u8> {
    let zz = ((val << 1) ^ (val >> 63)) as u64;
    let mut out = Vec::new();
    let mut v = zz;
    loop {
        if v < 0x80 {
            out.push(v as u8);
            break;
        }
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
    out
}

pub fn parse_produce_response(response: Vec<u8>) -> Result<ProduceResult, String> {
    let mut r = new_reader(response);
    let _corr = r.read_i32()?;
    let topic_count = r.read_array_len()?;
    if topic_count <= 0 {
        return Err("empty produce response".to_string());
    }
    let _topic = r.read_string()?;
    let part_count = r.read_array_len()?;
    if part_count <= 0 {
        return Err("empty produce response partitions".to_string());
    }
    let _partition = r.read_i32()?;
    let error_code = r.read_i16()?;
    let base_offset = r.read_i64()?;
    Ok(ProduceResult {
        base_offset,
        error_code,
    })
}

pub fn print_produce_help() {
    println!("Usage: datacore produce <topic> <value> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --partition <n>");
    println!("  --key <key>");
    println!("  --file <path>");
    println!("  --stdin");
    println!("  --acks <n>");
    println!("  --timeout-ms <ms>");
}
