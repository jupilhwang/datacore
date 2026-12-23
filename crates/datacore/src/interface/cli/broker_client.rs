// Minimal Kafka client used by the Rust CLI subcommands.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;

pub struct KafkaClient {
    stream: TcpStream,
    corr: i32,
}

struct R<'a> {
    d: &'a [u8],
    p: usize,
}

impl<'a> R<'a> {
    fn new(d: &'a [u8]) -> Self {
        Self { d, p: 0 }
    }
    fn remaining(&self) -> usize {
        self.d.len().saturating_sub(self.p)
    }
    fn i8(&mut self) -> Result<i8, String> {
        if self.remaining() < 1 {
            return Err("short read i8".into());
        }
        let v = self.d[self.p] as i8;
        self.p += 1;
        Ok(v)
    }
    fn i16(&mut self) -> Result<i16, String> {
        if self.remaining() < 2 {
            return Err("short read i16".into());
        }
        let v = i16::from_be_bytes(self.d[self.p..self.p + 2].try_into().unwrap());
        self.p += 2;
        Ok(v)
    }
    fn i32(&mut self) -> Result<i32, String> {
        if self.remaining() < 4 {
            return Err("short read i32".into());
        }
        let v = i32::from_be_bytes(self.d[self.p..self.p + 4].try_into().unwrap());
        self.p += 4;
        Ok(v)
    }
    fn i64(&mut self) -> Result<i64, String> {
        if self.remaining() < 8 {
            return Err("short read i64".into());
        }
        let v = i64::from_be_bytes(self.d[self.p..self.p + 8].try_into().unwrap());
        self.p += 8;
        Ok(v)
    }
    fn string(&mut self) -> Result<String, String> {
        let len = self.i16()?;
        if len < 0 {
            return Ok(String::new());
        }
        let n = len as usize;
        if self.remaining() < n {
            return Err("short read string".into());
        }
        let s = String::from_utf8_lossy(&self.d[self.p..self.p + n]).into_owned();
        self.p += n;
        Ok(s)
    }
    fn nullable_string(&mut self) -> Result<Option<String>, String> {
        let len = self.i16()?;
        if len < 0 {
            return Ok(None);
        }
        let n = len as usize;
        if self.remaining() < n {
            return Err("short read nullable string".into());
        }
        let s = String::from_utf8_lossy(&self.d[self.p..self.p + n]).into_owned();
        self.p += n;
        Ok(Some(s))
    }
    fn bytes(&mut self) -> Result<Vec<u8>, String> {
        let len = self.i32()?;
        if len < 0 {
            return Ok(Vec::new());
        }
        let n = len as usize;
        if self.remaining() < n {
            return Err("short read bytes".into());
        }
        let v = self.d[self.p..self.p + n].to_vec();
        self.p += n;
        Ok(v)
    }
    fn uvarint(&mut self) -> Result<u64, String> {
        let mut result = 0u64;
        let mut shift = 0;
        loop {
            let b = self.i8()? as u8;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift >= 64 {
                return Err("varint overflow".into());
            }
        }
        Ok(result)
    }
    fn varint(&mut self) -> Result<i64, String> {
        let u = self.uvarint()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }
}

struct W {
    b: Vec<u8>,
}
impl W {
    fn new() -> Self {
        Self { b: Vec::new() }
    }
    fn raw(&mut self, d: &[u8]) {
        self.b.extend_from_slice(d);
    }
    fn i8(&mut self, v: i8) {
        self.b.push(v as u8);
    }
    fn i16(&mut self, v: i16) {
        self.b.extend_from_slice(&v.to_be_bytes());
    }
    fn i32(&mut self, v: i32) {
        self.b.extend_from_slice(&v.to_be_bytes());
    }
    fn i64(&mut self, v: i64) {
        self.b.extend_from_slice(&v.to_be_bytes());
    }
    fn string(&mut self, s: &str) {
        self.i16(s.len() as i16);
        self.raw(s.as_bytes());
    }
    fn nullable_string(&mut self, s: Option<&str>) {
        match s {
            Some(s) => self.string(s),
            None => self.i16(-1),
        }
    }
    fn array_len(&mut self, n: usize) {
        self.i32(n as i32);
    }
    fn bytes(&mut self, d: &[u8]) {
        self.i32(d.len() as i32);
        self.raw(d);
    }
    fn uvarint(&mut self, mut v: u64) {
        loop {
            if v < 0x80 {
                self.b.push(v as u8);
                break;
            }
            self.b.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
    }
    fn varint(&mut self, n: i64) {
        self.uvarint(((n << 1) ^ (n >> 63)) as u64);
    }
}

fn crc32c(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for &byte in data {
        crc ^= byte as u32;
        for _ in 0..8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82f6_3b78;
            } else {
                crc >>= 1;
            }
        }
    }
    !crc
}

pub fn encode_record_batch(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut rec_body = Vec::new();
    rec_body.push(0); // attributes
    let mut vw = W::new();
    vw.varint(0); // timestamp delta
    vw.varint(0); // offset delta
    if key.is_empty() {
        vw.varint(-1);
    } else {
        vw.varint(key.len() as i64);
        vw.raw(key);
    }
    if value.is_empty() {
        vw.varint(-1);
    } else {
        vw.varint(value.len() as i64);
        vw.raw(value);
    }
    vw.varint(0); // headers
    rec_body.extend_from_slice(&vw.b);
    let mut rec = W::new();
    rec.varint(rec_body.len() as i64);
    rec.raw(&rec_body);

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let mut b = W::new();
    b.i64(0); // base offset
    b.i32(0); // batch length placeholder
    b.i32(-1); // leader epoch
    b.i8(2); // magic
    b.i32(0); // crc placeholder
    b.i16(0); // attributes
    b.i32(0); // last offset delta
    b.i64(now);
    b.i64(now);
    b.i64(-1); // producer id
    b.i16(-1); // producer epoch
    b.i32(-1); // base sequence
    b.i32(1); // records count
    b.raw(&rec.b);
    let batch_len = (b.b.len() - 12) as i32;
    b.b[8..12].copy_from_slice(&batch_len.to_be_bytes());
    let crc = crc32c(&b.b[21..]);
    b.b[17..21].copy_from_slice(&crc.to_be_bytes());
    b.b
}

pub fn decode_record_batches(data: &[u8]) -> Result<Vec<(i64, i64, Vec<u8>, Vec<u8>)>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < data.len() {
        if data.len() - pos < 61 {
            return Err("record batch too short".into());
        }
        let batch_len = i32::from_be_bytes(data[pos + 8..pos + 12].try_into().unwrap());
        if batch_len < 49 {
            return Err("invalid batch length".into());
        }
        let total = 12 + batch_len as usize;
        if pos + total > data.len() {
            return Err("truncated batch".into());
        }
        let magic = data[pos + 16] as i8;
        if magic != 2 {
            return Err(format!("unsupported magic {}", magic));
        }
        let attrs = i16::from_be_bytes(data[pos + 21..pos + 23].try_into().unwrap());
        if attrs & 0x7 != 0 {
            return Err("compressed batches not supported by CLI consume".into());
        }
        let base_offset = i64::from_be_bytes(data[pos..pos + 8].try_into().unwrap());
        let first_ts = i64::from_be_bytes(data[pos + 27..pos + 35].try_into().unwrap());
        let count = i32::from_be_bytes(data[pos + 57..pos + 61].try_into().unwrap());
        let mut cur = pos + 61;
        let end = pos + total;
        for _ in 0..count.max(0) {
            if cur >= end {
                break;
            }
            let mut rr = R::new(&data[cur..end]);
            let rec_len = rr.varint()? as usize;
            let rec_end = cur + rr.p + rec_len;
            let _rec_attrs = rr.i8()?;
            let ts_delta = rr.varint()?;
            let off_delta = rr.varint()?;
            let klen = rr.varint()?;
            let key = if klen < 0 {
                Vec::new()
            } else {
                let n = klen as usize;
                let v = rr.d[rr.p..rr.p + n].to_vec();
                rr.p += n;
                v
            };
            let vlen = rr.varint()?;
            let value = if vlen < 0 {
                Vec::new()
            } else {
                let n = vlen as usize;
                let v = rr.d[rr.p..rr.p + n].to_vec();
                rr.p += n;
                v
            };
            out.push((base_offset + off_delta, first_ts + ts_delta, key, value));
            cur = rec_end;
        }
        pos += total;
    }
    Ok(out)
}

impl KafkaClient {
    pub fn connect(addr: &str) -> Result<Self, String> {
        let stream = TcpStream::connect(addr).map_err(|e| format!("connect {}: {}", addr, e))?;
        let _ = stream.set_nodelay(true);
        Ok(Self { stream, corr: 0 })
    }

    fn send(&mut self, api_key: i16, version: i16, body: &[u8]) -> Result<Vec<u8>, String> {
        self.corr += 1;
        let corr = self.corr;
        let mut req = W::new();
        req.i16(api_key);
        req.i16(version);
        req.i32(corr);
        req.string("datacore-cli");
        req.raw(body);
        let mut frame = Vec::with_capacity(4 + req.b.len());
        frame.extend_from_slice(&(req.b.len() as i32).to_be_bytes());
        frame.extend_from_slice(&req.b);
        self.stream
            .write_all(&frame)
            .map_err(|e| format!("write request: {}", e))?;
        self.stream
            .flush()
            .map_err(|e| format!("flush request: {}", e))?;
        let mut len_buf = [0u8; 4];
        self.stream
            .read_exact(&mut len_buf)
            .map_err(|e| format!("read response size: {}", e))?;
        let len = i32::from_be_bytes(len_buf);
        if len <= 0 {
            return Err("invalid response size".into());
        }
        let mut resp = vec![0u8; len as usize];
        self.stream
            .read_exact(&mut resp)
            .map_err(|e| format!("read response: {}", e))?;
        let mut r = R::new(&resp);
        let got = r.i32()?;
        if got != corr {
            return Err(format!("correlation mismatch: {} != {}", got, corr));
        }
        Ok(resp[r.p..].to_vec())
    }

    pub fn metadata(
        &mut self,
        topics: Option<&[&str]>,
        auto_create: bool,
    ) -> Result<Vec<TopicMeta>, String> {
        let mut b = W::new();
        match topics {
            Some(list) => {
                b.array_len(list.len());
                for t in list {
                    b.string(t);
                }
            }
            None => b.i32(-1),
        }
        b.i8(if auto_create { 1 } else { 0 });
        let resp = self.send(3, 4, &b.b)?;
        let mut r = R::new(&resp);
        let _throttle = r.i32()?;
        let brokers = r.i32()?;
        for _ in 0..brokers.max(0) {
            let _node = r.i32()?;
            let _host = r.string()?;
            let _port = r.i32()?;
            let _rack = r.nullable_string()?;
        }
        let _cluster = r.nullable_string()?;
        let _controller = r.i32()?;
        let tcount = r.i32()?;
        let mut out = Vec::new();
        for _ in 0..tcount.max(0) {
            let error = r.i16()?;
            let name = r.string()?;
            let internal = r.i8()? != 0;
            let pcount = r.i32()?;
            let mut partitions = Vec::new();
            for _ in 0..pcount.max(0) {
                let _perr = r.i16()?;
                let index = r.i32()?;
                let _leader = r.i32()?;
                let rcount = r.i32()?;
                for _ in 0..rcount.max(0) {
                    let _ = r.i32()?;
                }
                let icount = r.i32()?;
                for _ in 0..icount.max(0) {
                    let _ = r.i32()?;
                }
                partitions.push(index);
            }
            out.push(TopicMeta {
                name,
                error,
                internal,
                partitions,
            });
        }
        Ok(out)
    }

    pub fn create_topic(&mut self, name: &str, partitions: i32) -> Result<(), String> {
        let mut b = W::new();
        b.array_len(1);
        b.string(name);
        b.i32(partitions);
        b.i16(1); // replication factor
        b.array_len(0); // assignments
        b.array_len(0); // configs
        b.i32(5000); // timeout
        let resp = self.send(19, 1, &b.b)?;
        let mut r = R::new(&resp);
        let tcount = r.i32()?;
        if tcount < 1 {
            return Err("empty create topics response".into());
        }
        let _name = r.string()?;
        let error = r.i16()?;
        let msg = r.nullable_string()?;
        if error != 0 {
            return Err(format!(
                "create topic failed (error {}): {}",
                error,
                msg.unwrap_or_default()
            ));
        }
        Ok(())
    }

    pub fn delete_topic(&mut self, name: &str) -> Result<(), String> {
        let mut b = W::new();
        b.array_len(1);
        b.string(name);
        b.i32(5000);
        let resp = self.send(20, 1, &b.b)?;
        let mut r = R::new(&resp);
        let _throttle = r.i32()?;
        let tcount = r.i32()?;
        if tcount < 1 {
            return Err("empty delete topics response".into());
        }
        let _name = r.string()?;
        let error = r.i16()?;
        if error != 0 {
            return Err(format!("delete topic failed (error {})", error));
        }
        Ok(())
    }

    pub fn list_offset(
        &mut self,
        topic: &str,
        partition: i32,
        timestamp: i64,
    ) -> Result<i64, String> {
        let mut b = W::new();
        b.i32(-1); // replica
        b.array_len(1);
        b.string(topic);
        b.array_len(1);
        b.i32(partition);
        b.i64(timestamp);
        let resp = self.send(2, 1, &b.b)?;
        let mut r = R::new(&resp);
        let tcount = r.i32()?;
        if tcount < 1 {
            return Err("empty list offsets response".into());
        }
        let _name = r.string()?;
        let pcount = r.i32()?;
        if pcount < 1 {
            return Err("empty partition offsets".into());
        }
        let _index = r.i32()?;
        let error = r.i16()?;
        if error != 0 {
            return Err(format!("list offsets error {}", error));
        }
        let _ts = r.i64()?;
        let offset = r.i64()?;
        Ok(offset)
    }

    pub fn produce(
        &mut self,
        topic: &str,
        partition: i32,
        key: &[u8],
        value: &[u8],
    ) -> Result<i64, String> {
        let batch = encode_record_batch(key, value);
        let mut b = W::new();
        b.nullable_string(None); // transactional id
        b.i16(1); // acks
        b.i32(3000);
        b.array_len(1);
        b.string(topic);
        b.array_len(1);
        b.i32(partition);
        b.bytes(&batch);
        let resp = self.send(0, 3, &b.b)?;
        let mut r = R::new(&resp);
        let tcount = r.i32()?;
        if tcount < 1 {
            return Err("empty produce response".into());
        }
        let _name = r.string()?;
        let pcount = r.i32()?;
        if pcount < 1 {
            return Err("empty produce partition response".into());
        }
        let _index = r.i32()?;
        let error = r.i16()?;
        if error != 0 {
            return Err(format!("produce error {}", error));
        }
        let base_offset = r.i64()?;
        Ok(base_offset)
    }

    pub fn fetch(
        &mut self,
        topic: &str,
        partition: i32,
        offset: i64,
        max_bytes: i32,
    ) -> Result<(i64, Vec<u8>), String> {
        let mut b = W::new();
        b.i32(-1); // replica
        b.i32(0); // max wait
        b.i32(0); // min bytes
        b.i32(max_bytes); // max bytes
        b.i8(0); // isolation
        b.array_len(1);
        b.string(topic);
        b.array_len(1);
        b.i32(partition);
        b.i64(offset);
        b.i32(max_bytes);
        let resp = self.send(1, 4, &b.b)?;
        let mut r = R::new(&resp);
        let _throttle = r.i32()?;
        let tcount = r.i32()?;
        if tcount < 1 {
            return Err("empty fetch response".into());
        }
        let _name = r.string()?;
        let pcount = r.i32()?;
        if pcount < 1 {
            return Err("empty fetch partition response".into());
        }
        let _index = r.i32()?;
        let error = r.i16()?;
        if error != 0 {
            return Err(format!("fetch error {}", error));
        }
        let high_watermark = r.i64()?;
        let _last_stable = r.i64()?;
        let aborted = r.i32()?;
        for _ in 0..aborted.max(0) {
            let _ = r.i32()?;
        }
        let records = r.bytes()?;
        Ok((high_watermark, records))
    }

    pub fn health(&mut self) -> Result<(), String> {
        let mut b = W::new();
        b.array_len(0);
        let _ = self.send(18, 2, &b.b)?;
        Ok(())
    }
}

pub struct TopicMeta {
    pub name: String,
    pub error: i16,
    pub internal: bool,
    pub partitions: Vec<i32>,
}

fn parse_common_args(args: &[String]) -> (String, HashMap<String, String>, Vec<String>) {
    let mut broker = "127.0.0.1:9092".to_string();
    let mut flags = HashMap::new();
    let mut positional = Vec::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(rest) = a.strip_prefix("--") {
            let (k, v) = if let Some((k, v)) = rest.split_once('=') {
                (k.to_string(), v.to_string())
            } else if i + 1 < args.len() && !args[i + 1].starts_with("--") {
                i += 1;
                (rest.to_string(), args[i].clone())
            } else {
                (rest.to_string(), "true".to_string())
            };
            if k == "broker" {
                broker = v.clone();
            } else {
                flags.insert(k, v);
            }
        } else {
            positional.push(a.clone());
        }
        i += 1;
    }
    (broker, flags, positional)
}

pub fn run_topic(args: &[String]) -> Result<(), String> {
    let (broker, flags, positional) = parse_common_args(args);
    let sub = positional.first().map(String::as_str).unwrap_or("");
    let mut client = KafkaClient::connect(&broker)?;
    match sub {
        "list" => {
            let topics = client.metadata(None, false)?;
            for t in topics {
                println!("{}\tpartitions={}", t.name, t.partitions.len());
            }
            Ok(())
        }
        "create" => {
            let name = positional
                .get(1)
                .ok_or("Usage: topic create <name> [--partitions=N]")?;
            let partitions = flags
                .get("partitions")
                .and_then(|v| v.parse().ok())
                .unwrap_or(1);
            client.create_topic(name, partitions)?;
            println!("Created topic '{}' with {} partitions", name, partitions);
            Ok(())
        }
        "delete" => {
            let name = positional.get(1).ok_or("Usage: topic delete <name>")?;
            client.delete_topic(name)?;
            println!("Deleted topic '{}'", name);
            Ok(())
        }
        "describe" => {
            let name = positional.get(1).ok_or("Usage: topic describe <name>")?;
            let topics = client.metadata(Some(&[name.as_str()]), false)?;
            for t in topics {
                if t.error != 0 {
                    return Err(format!("topic {} error {}", t.name, t.error));
                }
                println!(
                    "Topic: {} internal={} partitions={:?}",
                    t.name, t.internal, t.partitions
                );
            }
            Ok(())
        }
        _ => Err("Usage: datacore topic <create|list|delete|describe> ...".into()),
    }
}

pub fn run_produce(args: &[String]) -> Result<(), String> {
    let (broker, flags, positional) = parse_common_args(args);
    let topic = positional
        .first()
        .ok_or("Usage: produce <topic> <message>")?;
    let message = positional
        .get(1)
        .ok_or("Usage: produce <topic> <message>")?;
    let key = flags.get("key").map(|s| s.as_bytes()).unwrap_or(&[]);
    let mut client = KafkaClient::connect(&broker)?;
    let topics = client.metadata(Some(&[topic.as_str()]), true)?;
    let partitions = topics
        .first()
        .map(|t| t.partitions.len().max(1))
        .unwrap_or(1);
    let partition = flags
        .get("partition")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
        .min((partitions - 1) as i32);
    let offset = client.produce(topic, partition, key, message.as_bytes())?;
    println!(
        "Produced message to topic '{}' partition {} offset {}",
        topic, partition, offset
    );
    Ok(())
}

pub fn run_consume(args: &[String]) -> Result<(), String> {
    let (broker, flags, positional) = parse_common_args(args);
    let topic = positional.first().ok_or("Usage: consume <topic>")?;
    let partition = flags
        .get("partition")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let max_messages = flags
        .get("max-messages")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(10);
    let mut client = KafkaClient::connect(&broker)?;
    let mut offset = if flags.contains_key("offset") {
        flags
            .get("offset")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    } else if flags.contains_key("from-beginning") {
        client.list_offset(topic, partition, -2)?
    } else {
        client.list_offset(topic, partition, -2)?
    };
    let mut printed = 0usize;
    while printed < max_messages {
        let (high, records) = client.fetch(topic, partition, offset, 1024 * 1024)?;
        if records.is_empty() {
            if offset >= high {
                break;
            }
            continue;
        }
        let batch = decode_record_batches(&records)?;
        if batch.is_empty() {
            break;
        }
        let mut advanced = false;
        for (off, ts, key, value) in batch {
            if off < offset {
                continue;
            }
            println!(
                "offset={} timestamp={} key={} value={}",
                off,
                ts,
                String::from_utf8_lossy(&key),
                String::from_utf8_lossy(&value)
            );
            offset = off + 1;
            printed += 1;
            advanced = true;
            if printed >= max_messages {
                break;
            }
        }
        if !advanced {
            break;
        }
    }
    Ok(())
}

pub fn run_health(args: &[String]) -> Result<(), String> {
    let (broker, _flags, _pos) = parse_common_args(args);
    let mut client = KafkaClient::connect(&broker)?;
    client.health()?;
    println!("OK: broker {} reachable", broker);
    Ok(())
}
