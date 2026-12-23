use datacore::config;
use datacore::infra::storage::plugins::memory::MemoryStore;
use datacore::interface::server::broker_server;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;

fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        if v < 0x80 {
            out.push(v as u8);
            break;
        }
        out.push(((v & 0x7f) as u8) | 0x80);
        v >>= 7;
    }
}

fn put_varint(out: &mut Vec<u8>, n: i64) {
    let v = ((n << 1) ^ (n >> 63)) as u64;
    put_uvarint(out, v);
}

fn encode_record_batch(key: &[u8], value: &[u8], timestamp: i64) -> Vec<u8> {
    let mut rec = Vec::new();
    let mut body = Vec::new();
    body.push(0); // attributes
    put_varint(&mut body, 0); // timestamp delta
    put_varint(&mut body, 0); // offset delta
    if key.is_empty() {
        put_varint(&mut body, -1);
    } else {
        put_varint(&mut body, key.len() as i64);
        body.extend_from_slice(key);
    }
    if value.is_empty() {
        put_varint(&mut body, -1);
    } else {
        put_varint(&mut body, value.len() as i64);
        body.extend_from_slice(value);
    }
    put_varint(&mut body, 0); // headers count
    put_varint(&mut rec, body.len() as i64);
    rec.extend_from_slice(&body);

    let mut batch = Vec::new();
    batch.extend_from_slice(&0i64.to_be_bytes()); // base offset
    batch.extend_from_slice(&(0i32).to_be_bytes()); // batch length placeholder
    batch.extend_from_slice(&(-1i32).to_be_bytes()); // leader epoch
    batch.push(2); // magic
    batch.extend_from_slice(&0u32.to_be_bytes()); // crc
    batch.extend_from_slice(&0i16.to_be_bytes()); // attributes
    batch.extend_from_slice(&0i32.to_be_bytes()); // last offset delta
    batch.extend_from_slice(&timestamp.to_be_bytes());
    batch.extend_from_slice(&timestamp.to_be_bytes());
    batch.extend_from_slice(&(-1i64).to_be_bytes()); // producer id
    batch.extend_from_slice(&(-1i16).to_be_bytes()); // producer epoch
    batch.extend_from_slice(&(-1i32).to_be_bytes()); // base sequence
    batch.extend_from_slice(&1i32.to_be_bytes()); // records count
    batch.extend_from_slice(&rec);
    let batch_len = (batch.len() - 12) as i32;
    batch[8..12].copy_from_slice(&batch_len.to_be_bytes());
    batch
}

fn send_request(stream: &mut TcpStream, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(&(payload.len() as i32).to_be_bytes());
    frame.extend_from_slice(payload);
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = i32::from_be_bytes(len_buf) as usize;
    let mut resp = vec![0u8; len];
    stream.read_exact(&mut resp).unwrap();
    resp
}

fn request_header(api_key: i16, version: i16, corr: i32, client: &str) -> Vec<u8> {
    let mut v = Vec::new();
    v.extend_from_slice(&api_key.to_be_bytes());
    v.extend_from_slice(&version.to_be_bytes());
    v.extend_from_slice(&corr.to_be_bytes());
    v.extend_from_slice(&(client.len() as i16).to_be_bytes());
    v.extend_from_slice(client.as_bytes());
    v
}

struct Cur<'a> {
    d: &'a [u8],
    p: usize,
}
impl<'a> Cur<'a> {
    fn new(d: &'a [u8]) -> Self {
        Self { d, p: 0 }
    }
    fn i8(&mut self) -> i8 {
        let v = self.d[self.p] as i8;
        self.p += 1;
        v
    }
    fn i16(&mut self) -> i16 {
        let v = i16::from_be_bytes(self.d[self.p..self.p + 2].try_into().unwrap());
        self.p += 2;
        v
    }
    fn i32(&mut self) -> i32 {
        let v = i32::from_be_bytes(self.d[self.p..self.p + 4].try_into().unwrap());
        self.p += 4;
        v
    }
    fn i64(&mut self) -> i64 {
        let v = i64::from_be_bytes(self.d[self.p..self.p + 8].try_into().unwrap());
        self.p += 8;
        v
    }
    fn uvarint(&mut self) -> u64 {
        let mut result = 0u64;
        let mut shift = 0;
        loop {
            let b = self.d[self.p];
            self.p += 1;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                break;
            }
            shift += 7;
        }
        result
    }
    fn string(&mut self) -> String {
        let len = self.i16();
        if len < 0 {
            return String::new();
        }
        let s = String::from_utf8_lossy(&self.d[self.p..self.p + len as usize]).into_owned();
        self.p += len as usize;
        s
    }
    fn nullable_string(&mut self) -> Option<String> {
        let len = self.i16();
        if len < 0 {
            return None;
        }
        let s = String::from_utf8_lossy(&self.d[self.p..self.p + len as usize]).into_owned();
        self.p += len as usize;
        Some(s)
    }
    fn bytes(&mut self) -> Vec<u8> {
        let len = self.i32();
        if len < 0 {
            return Vec::new();
        }
        let v = self.d[self.p..self.p + len as usize].to_vec();
        self.p += len as usize;
        v
    }
}

#[test]
fn test_load_config_toml() {
    let cfg_path = format!("{}/../../config.toml", env!("CARGO_MANIFEST_DIR"));
    let cfg = config::load_config(cfg_path.clone()).unwrap();
    assert_eq!(cfg.broker.broker_id, 1);
    assert_eq!(cfg.broker.port, 9092);
    assert_eq!(cfg.broker.cluster_id, "datacore-cluster");
    assert_eq!(cfg.storage.engine, "memory");
    let mut flags = std::collections::HashMap::new();
    flags.insert("broker-port".to_string(), "19092".to_string());
    let cfg = config::load_config_with_args(cfg_path, flags).unwrap();
    assert_eq!(cfg.broker.port, 19092);
}

#[test]
fn test_memory_store_append_fetch() {
    let store = MemoryStore::new();
    let b1 = encode_record_batch(b"k1", b"v1", 1000);
    let b2 = encode_record_batch(b"k2", b"v2", 2000);
    let r1 = store.append("t", 0, &b1).unwrap();
    assert_eq!(r1.base_offset, 0);
    assert_eq!(r1.record_count, 1);
    let r2 = store.append("t", 0, &b2).unwrap();
    assert_eq!(r2.base_offset, 1);
    let f = store.fetch("t", 0, 0, 1024 * 1024).unwrap();
    assert_eq!(f.high_watermark, 2);
    assert_eq!(f.records.len(), b1.len() + b2.len());
    assert_eq!(i64::from_be_bytes(f.records[0..8].try_into().unwrap()), 0);
    assert_eq!(store.list_offset("t", 0, -2).unwrap().1, 0);
    assert_eq!(store.list_offset("t", 0, -1).unwrap().1, 2);
    assert_eq!(store.list_offset("t", 0, 1500).unwrap().1, 1);
    let f1 = store.fetch("t", 0, 1, 1024 * 1024).unwrap();
    assert_eq!(f1.records.len(), b2.len());
}

#[test]
fn test_broker_core_protocol() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg = config::Config::default();
    cfg.broker.broker_id = 7;
    cfg.broker.port = addr.port() as isize;
    cfg.broker.advertised_host = "127.0.0.1".to_string();
    let store = Arc::new(MemoryStore::new());
    let (_addr, _handle) = broker_server::start_on_listener(cfg, Arc::clone(&store), listener);
    let mut stream = TcpStream::connect(addr).unwrap();

    // ApiVersions v2
    let req = request_header(18, 2, 1, "test");
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i16(), 0);
    let n = c.i32();
    assert!(n >= 5);
    for _ in 0..n {
        let _api = c.i16();
        let _min = c.i16();
        let _max = c.i16();
    }
    let _throttle = c.i32();

    // ApiVersions v3 flexible request/response (request header v2 has tagged fields)
    let mut req = request_header(18, 3, 2, "test");
    req.push(0); // request header tagged fields
    let mut body = Vec::new();
    let name = b"test-client";
    put_uvarint(&mut body, name.len() as u64 + 1);
    body.extend_from_slice(name);
    let ver = b"1.0";
    put_uvarint(&mut body, ver.len() as u64 + 1);
    body.extend_from_slice(ver);
    put_uvarint(&mut body, 0);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 2);
    assert_eq!(c.i16(), 0);
    let n = c.uvarint();
    assert!(n >= 6);
    for _ in 0..n - 1 {
        let _api = c.i16();
        let _min = c.i16();
        let _max = c.i16();
        assert_eq!(c.uvarint(), 0);
    }
    let _throttle = c.i32();
    assert_eq!(c.uvarint(), 0);

    // Metadata v4 for topic test-topic (auto-create)
    let mut req = request_header(3, 4, 3, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&1i32.to_be_bytes());
    let topic = b"test-topic";
    body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
    body.extend_from_slice(topic);
    body.push(1); // allow_auto_topic_creation
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 3);
    let _throttle = c.i32();
    assert_eq!(c.i32(), 1); // brokers
    assert_eq!(c.i32(), 7); // node id
    assert_eq!(c.string(), "127.0.0.1");
    assert_eq!(c.i32(), addr.port() as i32);
    assert!(c.nullable_string().is_none());
    assert_eq!(c.nullable_string().as_deref(), Some("datacore-cluster"));
    assert_eq!(c.i32(), 7);
    assert_eq!(c.i32(), 1); // topics
    assert_eq!(c.i16(), 0);
    assert_eq!(c.string(), "test-topic");
    assert_eq!(c.i8(), 0); // is_internal
    assert_eq!(c.i32(), 1); // partitions
    assert_eq!(c.i16(), 0);
    assert_eq!(c.i32(), 0); // partition index
    assert_eq!(c.i32(), 7); // leader
    assert_eq!(c.i32(), 1); // replicas
    assert_eq!(c.i32(), 7);
    assert_eq!(c.i32(), 1); // isr
    assert_eq!(c.i32(), 7);
    assert!(store.get_topic("test-topic").is_some());

    // Produce v3 x2
    for expected_base in [0i64, 1i64] {
        let mut req = request_header(0, 3, 4, "test");
        let mut body = Vec::new();
        body.extend_from_slice(&(-1i16).to_be_bytes()); // transactional_id null
        body.extend_from_slice(&1i16.to_be_bytes()); // acks
        body.extend_from_slice(&3000i32.to_be_bytes()); // timeout
        body.extend_from_slice(&1i32.to_be_bytes()); // topics
        let topic = b"test-topic";
        body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
        body.extend_from_slice(topic);
        body.extend_from_slice(&1i32.to_be_bytes()); // partitions
        body.extend_from_slice(&0i32.to_be_bytes()); // index
        let batch = encode_record_batch(b"k", b"v", 1000);
        body.extend_from_slice(&(batch.len() as i32).to_be_bytes());
        body.extend_from_slice(&batch);
        req.extend_from_slice(&body);
        let resp = send_request(&mut stream, &req);
        let mut c = Cur::new(&resp);
        assert_eq!(c.i32(), 4);
        assert_eq!(c.i32(), 1); // topics
        assert_eq!(c.string(), "test-topic");
        assert_eq!(c.i32(), 1); // partitions
        assert_eq!(c.i32(), 0); // index
        assert_eq!(c.i16(), 0); // error
        assert_eq!(c.i64(), expected_base);
        let _log_append_time = c.i64();
        let _throttle = c.i32();
    }

    // ListOffsets v1 latest
    let mut req = request_header(2, 1, 5, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(-1i32).to_be_bytes()); // replica
    body.extend_from_slice(&1i32.to_be_bytes()); // topics
    let topic = b"test-topic";
    body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
    body.extend_from_slice(topic);
    body.extend_from_slice(&1i32.to_be_bytes()); // partitions
    body.extend_from_slice(&0i32.to_be_bytes()); // index
    body.extend_from_slice(&(-1i64).to_be_bytes()); // latest
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 5);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "test-topic");
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i32(), 0);
    assert_eq!(c.i16(), 0);
    let _ts = c.i64();
    assert_eq!(c.i64(), 2);

    // Fetch v4 offset 0
    let mut req = request_header(1, 4, 6, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(-1i32).to_be_bytes()); // replica
    body.extend_from_slice(&0i32.to_be_bytes()); // max wait
    body.extend_from_slice(&0i32.to_be_bytes()); // min bytes
    body.extend_from_slice(&(1024 * 1024i32).to_be_bytes()); // max bytes
    body.push(0); // isolation
    body.extend_from_slice(&1i32.to_be_bytes()); // topics
    let topic = b"test-topic";
    body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
    body.extend_from_slice(topic);
    body.extend_from_slice(&1i32.to_be_bytes()); // partitions
    body.extend_from_slice(&0i32.to_be_bytes()); // index
    body.extend_from_slice(&0i64.to_be_bytes()); // fetch offset
    body.extend_from_slice(&(1024 * 1024i32).to_be_bytes()); // max bytes
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 6);
    let _throttle = c.i32();
    assert_eq!(c.i32(), 1); // topics
    assert_eq!(c.string(), "test-topic");
    assert_eq!(c.i32(), 1); // partitions
    assert_eq!(c.i32(), 0);
    assert_eq!(c.i16(), 0);
    assert_eq!(c.i64(), 2); // high watermark
    assert_eq!(c.i64(), 2); // last stable offset
    assert_eq!(c.i32(), 0); // aborted transactions
    let records = c.bytes();
    assert!(!records.is_empty());
    let batch1_len = 12 + i32::from_be_bytes(records[8..12].try_into().unwrap()) as usize;
    assert_eq!(i64::from_be_bytes(records[0..8].try_into().unwrap()), 0);
    assert_eq!(
        i64::from_be_bytes(records[batch1_len..batch1_len + 8].try_into().unwrap()),
        1
    );
}

#[test]
fn test_broker_admin_and_offsets() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg = config::Config::default();
    cfg.broker.broker_id = 9;
    cfg.broker.port = addr.port() as isize;
    cfg.broker.advertised_host = "127.0.0.1".to_string();
    let store = Arc::new(MemoryStore::new());
    let (_addr, _handle) = broker_server::start_on_listener(cfg, Arc::clone(&store), listener);
    let mut stream = TcpStream::connect(addr).unwrap();

    // CreateTopics v1
    let mut req = request_header(19, 1, 1, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&1i32.to_be_bytes());
    let name = b"admin-topic";
    body.extend_from_slice(&(name.len() as i16).to_be_bytes());
    body.extend_from_slice(name);
    body.extend_from_slice(&2i32.to_be_bytes()); // num partitions
    body.extend_from_slice(&1i16.to_be_bytes()); // replication factor
    body.extend_from_slice(&0i32.to_be_bytes()); // assignments
    body.extend_from_slice(&0i32.to_be_bytes()); // configs
    body.extend_from_slice(&1000i32.to_be_bytes()); // timeout
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "admin-topic");
    assert_eq!(c.i16(), 0);
    assert!(c.nullable_string().is_none());
    assert_eq!(store.get_topic("admin-topic").unwrap().partition_count, 2);

    // DeleteTopics v1
    let mut req = request_header(20, 1, 2, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&1i32.to_be_bytes());
    let name = b"admin-topic";
    body.extend_from_slice(&(name.len() as i16).to_be_bytes());
    body.extend_from_slice(name);
    body.extend_from_slice(&1000i32.to_be_bytes());
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 2);
    let _throttle = c.i32();
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "admin-topic");
    assert_eq!(c.i16(), 0);
    assert!(store.get_topic("admin-topic").is_none());

    // FindCoordinator v1
    let mut req = request_header(10, 1, 3, "test");
    let mut body = Vec::new();
    let key = b"g1";
    body.extend_from_slice(&(key.len() as i16).to_be_bytes());
    body.extend_from_slice(key);
    body.push(0); // key_type group
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 3);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);
    assert!(c.nullable_string().is_none());
    assert_eq!(c.i32(), 9);
    assert_eq!(c.string(), "127.0.0.1");
    assert_eq!(c.i32(), addr.port() as i32);

    // OffsetCommit v3
    let mut req = request_header(8, 3, 4, "test");
    let mut body = Vec::new();
    let gid = b"g1";
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&(-1i32).to_be_bytes()); // generation
    body.extend_from_slice(&0i16.to_be_bytes()); // member_id ""
    body.extend_from_slice(&(-1i64).to_be_bytes()); // retention
    body.extend_from_slice(&1i32.to_be_bytes()); // topics
    let topic = b"test-topic";
    body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
    body.extend_from_slice(topic);
    body.extend_from_slice(&1i32.to_be_bytes()); // partitions
    body.extend_from_slice(&0i32.to_be_bytes()); // index
    body.extend_from_slice(&5i64.to_be_bytes()); // offset
    body.extend_from_slice(&(-1i64).to_be_bytes()); // commit timestamp
    body.extend_from_slice(&(-1i16).to_be_bytes()); // metadata null
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 4);
    let _throttle = c.i32();
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "test-topic");
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i32(), 0);
    assert_eq!(c.i16(), 0);

    // OffsetFetch v1
    let mut req = request_header(9, 1, 5, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&(topic.len() as i16).to_be_bytes());
    body.extend_from_slice(topic);
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&0i32.to_be_bytes());
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 5);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "test-topic");
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i32(), 0);
    assert_eq!(c.i64(), 5);
    assert!(c.nullable_string().is_none());
    assert_eq!(c.i16(), 0);
}

#[test]
fn test_broker_consumer_groups() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut cfg = config::Config::default();
    cfg.broker.broker_id = 11;
    cfg.broker.port = addr.port() as isize;
    cfg.broker.advertised_host = "127.0.0.1".to_string();
    let store = Arc::new(MemoryStore::new());
    let (_addr, _handle) = broker_server::start_on_listener(cfg, store, listener);
    let mut stream = TcpStream::connect(addr).unwrap();

    // JoinGroup v2
    let mut req = request_header(11, 2, 1, "test");
    let mut body = Vec::new();
    let gid = b"cg1";
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&10000i32.to_be_bytes()); // session timeout
    body.extend_from_slice(&10000i32.to_be_bytes()); // rebalance timeout
    body.extend_from_slice(&0i16.to_be_bytes()); // member id ""
    let ptype = b"consumer";
    body.extend_from_slice(&(ptype.len() as i16).to_be_bytes());
    body.extend_from_slice(ptype);
    body.extend_from_slice(&1i32.to_be_bytes()); // protocols
    let pname = b"range";
    body.extend_from_slice(&(pname.len() as i16).to_be_bytes());
    body.extend_from_slice(pname);
    body.extend_from_slice(&3i32.to_be_bytes());
    body.extend_from_slice(&[1, 2, 3]);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 1);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);
    assert_eq!(c.i32(), 1); // generation
    assert_eq!(c.string(), "range");
    assert_eq!(c.string(), "member-1");
    assert_eq!(c.string(), "member-1");
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "member-1");
    assert_eq!(c.bytes(), vec![1, 2, 3]);

    // SyncGroup v1
    let mut req = request_header(14, 1, 2, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&1i32.to_be_bytes()); // generation
    let mid = b"member-1";
    body.extend_from_slice(&(mid.len() as i16).to_be_bytes());
    body.extend_from_slice(mid);
    body.extend_from_slice(&1i32.to_be_bytes()); // assignments
    body.extend_from_slice(&(mid.len() as i16).to_be_bytes());
    body.extend_from_slice(mid);
    body.extend_from_slice(&2i32.to_be_bytes());
    body.extend_from_slice(&[9, 9]);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 2);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);
    assert_eq!(c.bytes(), vec![9, 9]);

    // Heartbeat v1
    let mut req = request_header(12, 1, 3, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&(mid.len() as i16).to_be_bytes());
    body.extend_from_slice(mid);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 3);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);

    // LeaveGroup v1
    let mut req = request_header(13, 1, 4, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    body.extend_from_slice(&(mid.len() as i16).to_be_bytes());
    body.extend_from_slice(mid);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 4);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);

    // ListGroups v1
    let req = request_header(16, 1, 5, "test");
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 5);
    let _throttle = c.i32();
    assert_eq!(c.i16(), 0);
    assert_eq!(c.i32(), 1);
    assert_eq!(c.string(), "cg1");
    assert_eq!(c.string(), "consumer");

    // DescribeGroups v1
    let mut req = request_header(15, 1, 6, "test");
    let mut body = Vec::new();
    body.extend_from_slice(&1i32.to_be_bytes());
    body.extend_from_slice(&(gid.len() as i16).to_be_bytes());
    body.extend_from_slice(gid);
    req.extend_from_slice(&body);
    let resp = send_request(&mut stream, &req);
    let mut c = Cur::new(&resp);
    assert_eq!(c.i32(), 6);
    let _throttle = c.i32();
    assert_eq!(c.i32(), 1);
    assert_eq!(c.i16(), 0);
    assert_eq!(c.string(), "cg1");
    assert_eq!(c.string(), "Empty");
    assert_eq!(c.string(), "consumer");
    assert_eq!(c.string(), "range");
    assert_eq!(c.i32(), 0);
}
