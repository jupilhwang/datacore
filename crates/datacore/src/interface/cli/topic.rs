// Kafka topic CLI commands and protocol helpers.

use crate::infra::protocol::kafka::codec::{new_reader, new_writer};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicI32, Ordering};

static CLI_CORRELATION_ID: AtomicI32 = AtomicI32::new(1);

fn next_correlation_id() -> i32 {
    CLI_CORRELATION_ID.fetch_add(1, Ordering::Relaxed)
}

pub struct TopicOptions {
    pub bootstrap_server: String,
    pub topic: String,
    pub partitions: isize,
    pub replication: isize,
    pub timeout_ms: isize,
    pub new_partitions: isize,
}

pub fn print_topic_help() {
    println!("Usage: datacore topic <create|list|describe|delete|alter> [options]");
    println!("Options:");
    println!("  --bootstrap-server <host:port>");
    println!("  --topic <name>");
    println!("  --partitions <n>");
    println!("  --replication-factor <n>");
    println!("  --new-partitions <n>");
    println!("  --timeout-ms <ms>");
}

fn parse_i64(s: &str, default: isize) -> isize {
    s.parse::<isize>().unwrap_or(default)
}

pub fn parse_topic_options(args: Vec<String>) -> TopicOptions {
    let mut opts = TopicOptions {
        bootstrap_server: "127.0.0.1:9092".to_string(),
        topic: String::new(),
        partitions: 1,
        replication: 1,
        timeout_ms: 5000,
        new_partitions: 0,
    };
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        let mut take_val = |i: &mut usize| -> String {
            if let Some((_, v)) = a.split_once('=') {
                v.to_string()
            } else {
                *i += 1;
                args.get(*i).cloned().unwrap_or_default()
            }
        };
        match a.split('=').next().unwrap_or("") {
            "--bootstrap-server" | "-b" => opts.bootstrap_server = take_val(&mut i),
            "--topic" | "-t" => opts.topic = take_val(&mut i),
            "--partitions" | "-p" => opts.partitions = parse_i64(&take_val(&mut i), 1),
            "--replication-factor" | "--replication" | "-r" => {
                opts.replication = parse_i64(&take_val(&mut i), 1)
            }
            "--timeout-ms" | "--timeout" => opts.timeout_ms = parse_i64(&take_val(&mut i), 5000),
            "--new-partitions" => opts.new_partitions = parse_i64(&take_val(&mut i), 0),
            other if !other.starts_with('-') => {
                if opts.topic.is_empty() {
                    opts.topic = a.clone();
                }
            }
            _ => {}
        }
        i += 1;
    }
    opts
}

pub fn run_topic_create(opts: TopicOptions) -> Result<(), String> {
    if opts.topic.is_empty() {
        return Err("topic name is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        19,
        0,
        build_create_topic_request(
            opts.topic.clone(),
            opts.partitions,
            opts.replication,
            opts.timeout_ms,
        ),
    )?;
    let resp = read_kafka_response(conn)?;
    check_create_topic_response(resp, opts.topic.clone())?;
    println!("Created topic {}", opts.topic);
    Ok(())
}

pub fn run_topic_list(opts: TopicOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        3,
        0,
        build_metadata_request(Vec::new()),
    )?;
    let resp = read_kafka_response(conn)?;
    for t in parse_metadata_response_topics(resp) {
        println!("{}\t{}", t.name, t.partitions);
    }
    Ok(())
}

pub fn run_topic_describe(opts: TopicOptions) -> Result<(), String> {
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        3,
        0,
        build_metadata_request(vec![opts.topic.clone()]),
    )?;
    let resp = read_kafka_response(conn)?;
    for t in parse_metadata_response_topics(resp) {
        println!(
            "Topic: {} (partitions={}, internal={})",
            t.name, t.partitions, t.is_internal
        );
        print_partition_details(t.partition_details);
    }
    Ok(())
}

pub fn run_topic_delete(opts: TopicOptions) -> Result<(), String> {
    if opts.topic.is_empty() {
        return Err("topic name is required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        20,
        0,
        build_delete_topic_request(opts.topic.clone(), opts.timeout_ms),
    )?;
    let resp = read_kafka_response(conn)?;
    check_delete_topic_response(resp, opts.topic.clone())?;
    println!("Deleted topic {}", opts.topic);
    Ok(())
}

pub fn run_topic_alter(opts: TopicOptions) -> Result<(), String> {
    if opts.topic.is_empty() || opts.new_partitions <= 0 {
        return Err("topic and --new-partitions are required".to_string());
    }
    let conn = connect_broker(opts.bootstrap_server.clone())?;
    send_kafka_request(
        conn.try_clone().map_err(|e| e.to_string())?,
        37,
        0,
        build_create_partitions_request(opts.topic.clone(), opts.new_partitions, opts.timeout_ms),
    )?;
    let resp = read_kafka_response(conn)?;
    if resp.len() < 10 {
        return Err("invalid CreatePartitions response".to_string());
    }
    println!("Altered topic {}", opts.topic);
    Ok(())
}

pub struct TopicInfo {
    pub name: String,
    pub partitions: isize,
    pub is_internal: bool,
    pub partition_details: Vec<PartitionDetail>,
}

pub struct PartitionDetail {
    pub id: i32,
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
}

pub struct ParseResult {
    pub topic: TopicInfo,
    pub pos: isize,
}

pub fn connect_broker(addr: String) -> Result<std::net::TcpStream, String> {
    let stream = std::net::TcpStream::connect(&addr)
        .map_err(|e| format!("failed to connect to {}: {}", addr, e))?;
    let timeout = Some(std::time::Duration::from_secs(5));
    let _ = stream.set_read_timeout(timeout);
    let _ = stream.set_write_timeout(timeout);
    Ok(stream)
}

pub fn send_kafka_request(
    mut conn: std::net::TcpStream,
    api_key: i16,
    api_version: i16,
    body: Vec<u8>,
) -> Result<(), String> {
    let mut w = new_writer();
    w.write_i16(api_key);
    w.write_i16(api_version);
    w.write_i32(next_correlation_id());
    w.write_nullable_string(Some("datacore-cli".to_string()));
    w.write_raw(body);
    let frame = w.bytes();
    conn.write_all(&(frame.len() as i32).to_be_bytes())
        .map_err(|e| format!("send failed: {}", e))?;
    conn.write_all(&frame)
        .map_err(|e| format!("send failed: {}", e))?;
    conn.flush().map_err(|e| e.to_string())
}

pub fn read_kafka_response(mut conn: std::net::TcpStream) -> Result<Vec<u8>, String> {
    let mut len_buf = [0u8; 4];
    conn.read_exact(&mut len_buf)
        .map_err(|e| format!("read response length failed: {}", e))?;
    let len = i32::from_be_bytes(len_buf);
    if len < 0 || len > 100 * 1024 * 1024 {
        return Err(format!("invalid response length: {}", len));
    }
    let mut data = vec![0u8; len as usize];
    conn.read_exact(&mut data)
        .map_err(|e| format!("read response body failed: {}", e))?;
    Ok(data)
}

pub fn build_create_topic_request(
    name: String,
    partitions: isize,
    replication: isize,
    timeout_ms: isize,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(name);
    w.write_i32(partitions as i32);
    w.write_i16(replication as i16);
    w.write_array_len(0); // replica assignments
    w.write_array_len(0); // configs
    w.write_i32(timeout_ms as i32);
    w.bytes()
}

pub fn build_metadata_request(topics: Vec<String>) -> Vec<u8> {
    let mut w = new_writer();
    if topics.is_empty() {
        w.write_i32(-1);
    } else {
        w.write_array_len(topics.len() as isize);
        for t in topics {
            w.write_string(t);
        }
    }
    w.bytes()
}

pub fn build_delete_topic_request(name: String, timeout_ms: isize) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(name);
    w.write_i32(timeout_ms as i32);
    w.bytes()
}

pub fn read_string_at(response: Vec<u8>, pos: isize) -> Result<(String, isize), String> {
    let mut r = new_reader(response);
    r.pos = pos.max(0);
    let s = r.read_string()?;
    Ok((s, r.pos))
}

pub fn read_error_message_at(response: Vec<u8>, pos: isize) -> (String, isize) {
    if pos < 0 || pos as usize + 2 > response.len() {
        return (String::new(), pos);
    }
    let len = i16::from_be_bytes([response[pos as usize], response[pos as usize + 1]]);
    if len <= 0 {
        return (String::new(), pos + 2);
    }
    let start = pos as usize + 2;
    let end = (start + len as usize).min(response.len());
    (
        String::from_utf8_lossy(&response[start..end]).to_string(),
        end as isize,
    )
}

fn read_i16_at(data: &[u8], pos: &mut usize) -> Result<i16, String> {
    if *pos + 2 > data.len() {
        return Err("unexpected end of response".to_string());
    }
    let v = i16::from_be_bytes([data[*pos], data[*pos + 1]]);
    *pos += 2;
    Ok(v)
}

fn read_i32_at(data: &[u8], pos: &mut usize) -> Result<i32, String> {
    if *pos + 4 > data.len() {
        return Err("unexpected end of response".to_string());
    }
    let v = i32::from_be_bytes([data[*pos], data[*pos + 1], data[*pos + 2], data[*pos + 3]]);
    *pos += 4;
    Ok(v)
}

fn read_i64_at(data: &[u8], pos: &mut usize) -> Result<i64, String> {
    if *pos + 8 > data.len() {
        return Err("unexpected end of response".to_string());
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&data[*pos..*pos + 8]);
    *pos += 8;
    Ok(i64::from_be_bytes(b))
}

fn read_string_at_slice(data: &[u8], pos: &mut usize) -> Result<String, String> {
    let len = read_i16_at(data, pos)?;
    if len < 0 {
        return Ok(String::new());
    }
    let end = *pos + len as usize;
    if end > data.len() {
        return Err("unexpected end of response string".to_string());
    }
    let s = String::from_utf8_lossy(&data[*pos..end]).to_string();
    *pos = end;
    Ok(s)
}

pub fn check_create_topic_response(
    response: Vec<u8>,
    expected_topic: String,
) -> Result<(), String> {
    let mut pos = 4usize; // correlation id
    let _throttle = read_i32_at(&response, &mut pos)?;
    let count = read_i32_at(&response, &mut pos)?;
    if count <= 0 {
        return Err("empty CreateTopics response".to_string());
    }
    let name = read_string_at_slice(&response, &mut pos)?;
    let error_code = read_i16_at(&response, &mut pos)?;
    let message = read_string_at_slice(&response, &mut pos).unwrap_or_default();
    if error_code != 0 {
        return Err(format!(
            "create topic failed (code {}): {}",
            error_code,
            if message.is_empty() {
                "unknown error".to_string()
            } else {
                message
            }
        ));
    }
    if !expected_topic.is_empty() && name != expected_topic {
        return Err(format!("unexpected topic in response: {}", name));
    }
    Ok(())
}

pub fn check_delete_topic_response(
    response: Vec<u8>,
    expected_topic: String,
) -> Result<(), String> {
    let mut pos = 4usize;
    let _throttle = read_i32_at(&response, &mut pos)?;
    let count = read_i32_at(&response, &mut pos)?;
    if count <= 0 {
        return Err("empty DeleteTopics response".to_string());
    }
    let name = read_string_at_slice(&response, &mut pos)?;
    let error_code = read_i16_at(&response, &mut pos)?;
    if error_code != 0 {
        return Err(format!(
            "delete topic failed (code {}): {}",
            error_code, name
        ));
    }
    if !expected_topic.is_empty() && name != expected_topic {
        return Err(format!("unexpected topic in response: {}", name));
    }
    Ok(())
}

pub fn build_create_partitions_request(
    topic: String,
    new_count: isize,
    timeout_ms: isize,
) -> Vec<u8> {
    let mut w = new_writer();
    w.write_array_len(1);
    w.write_string(topic);
    w.write_i32(new_count as i32);
    w.write_i32(-1); // nullable assignments
    w.write_i32(timeout_ms as i32);
    w.write_i8(0); // validate_only = false
    w.bytes()
}

pub fn skip_brokers_array(response: Vec<u8>, pos: isize) -> isize {
    let mut r = new_reader(response);
    r.pos = pos.max(0);
    let Ok(count) = r.read_array_len() else {
        return pos;
    };
    for _ in 0..count {
        if r.read_i32().is_err() {
            break;
        }
        if r.read_string().is_err() {
            break;
        }
        if r.read_i32().is_err() {
            break;
        }
    }
    r.pos
}

pub fn parse_single_topic(response: Vec<u8>, pos: isize) -> Option<ParseResult> {
    let mut p = pos.max(0) as usize;
    let _error_code = read_i16_at(&response, &mut p).ok()?;
    let name = read_string_at_slice(&response, &mut p).ok()?;
    if p >= response.len() {
        return None;
    }
    let is_internal = response[p] != 0;
    p += 1;
    let part_count = read_i32_at(&response, &mut p).ok()?;
    let mut details = Vec::new();
    for _ in 0..part_count.max(0) {
        let _p_err = read_i16_at(&response, &mut p).ok()?;
        let id = read_i32_at(&response, &mut p).ok()?;
        let leader = read_i32_at(&response, &mut p).ok()?;
        let replica_count = read_i32_at(&response, &mut p).ok()?;
        let mut replicas = Vec::new();
        for _ in 0..replica_count.max(0) {
            replicas.push(read_i32_at(&response, &mut p).ok()?);
        }
        let isr_count = read_i32_at(&response, &mut p).ok()?;
        let mut isr = Vec::new();
        for _ in 0..isr_count.max(0) {
            isr.push(read_i32_at(&response, &mut p).ok()?);
        }
        details.push(PartitionDetail {
            id,
            leader,
            replicas,
            isr,
        });
    }
    Some(ParseResult {
        topic: TopicInfo {
            name,
            partitions: part_count.max(0) as isize,
            is_internal,
            partition_details: details,
        },
        pos: p as isize,
    })
}

pub fn parse_metadata_response_topics(response: Vec<u8>) -> Vec<TopicInfo> {
    let mut pos = 4usize; // correlation id
    let broker_end = skip_brokers_array(response.clone(), pos as isize);
    if broker_end < 0 || broker_end as usize > response.len() {
        return Vec::new();
    }
    pos = broker_end as usize;
    let Ok(count) = read_i32_at(&response, &mut pos) else {
        return Vec::new();
    };
    let mut topics = Vec::new();
    for _ in 0..count.max(0) {
        match parse_single_topic(response.clone(), pos as isize) {
            Some(res) => {
                topics.push(res.topic);
                if res.pos <= pos as isize {
                    break;
                }
                pos = res.pos as usize;
            }
            None => break,
        }
    }
    topics
}

pub fn read_compact_i32_array(data: Vec<u8>, pos: isize) -> Result<(Vec<i32>, isize), String> {
    let mut r = new_reader(data);
    r.pos = pos.max(0);
    let len = r.read_compact_array_len()?;
    let mut out = Vec::new();
    for _ in 0..len {
        out.push(r.read_i32()?);
    }
    Ok((out, r.pos))
}

pub fn parse_partition_detail(
    response: Vec<u8>,
    pos: isize,
) -> Result<(PartitionDetail, isize), String> {
    let mut r = new_reader(response);
    r.pos = pos.max(0);
    let _error_code = r.read_i16()?;
    let id = r.read_i32()?;
    let leader = r.read_i32()?;
    let _leader_epoch = r.read_i32()?;
    let mut replicas = Vec::new();
    let replica_len = r.read_compact_array_len()?;
    for _ in 0..replica_len {
        replicas.push(r.read_i32()?);
    }
    let mut isr = Vec::new();
    let isr_len = r.read_compact_array_len()?;
    for _ in 0..isr_len {
        isr.push(r.read_i32()?);
    }
    let _offline_len = r.read_compact_array_len()?;
    let _tag_count = r.read_uvarint()?;
    let detail = PartitionDetail {
        id,
        leader,
        replicas,
        isr,
    };
    Ok((detail, r.pos))
}

pub fn print_partition_details(details: Vec<PartitionDetail>) {
    for d in details {
        println!(
            "  Partition: {} Leader: {} Replicas: {:?} ISR: {:?}",
            d.id, d.leader, d.replicas, d.isr
        );
    }
}

#[allow(dead_code)]
fn _use_i64(_: fn(&[u8], &mut usize) -> Result<i64, String>) {
    let _ = read_i64_at;
}
