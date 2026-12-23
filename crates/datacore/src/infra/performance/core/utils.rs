// Performance utilities: ring buffer, hashing, checksums, varints, endian helpers.

use crate::common::binary_utils;

fn now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

impl RingBuffer {
    pub fn write(&mut self, data: Vec<u8>) -> isize {
        if self.capacity <= 0 {
            return 0;
        }
        let free = self.free_space();
        let n = (data.len() as isize).min(free);
        if n <= 0 {
            return 0;
        }
        for i in 0..n {
            let idx = ((self.tail + i) % self.capacity) as usize;
            self.buffer[idx] = data[i as usize];
        }
        self.tail += n;
        n
    }
    pub fn read(&mut self, buf: Vec<u8>) -> isize {
        if self.capacity <= 0 {
            return 0;
        }
        let avail = self.available();
        let n = (buf.len() as isize).min(avail);
        if n <= 0 {
            return 0;
        }
        self.head += n;
        n
    }
    pub fn available(&self) -> isize {
        if self.capacity <= 0 {
            return 0;
        }
        (self.tail - self.head).max(0)
    }
    pub fn free_space(&self) -> isize {
        (self.capacity - self.available()).max(0)
    }
    pub fn is_empty(&self) -> bool {
        self.head == self.tail
    }
    pub fn is_full(&self) -> bool {
        self.available() >= self.capacity
    }
    pub fn clear(&mut self) {
        self.head = 0;
        self.tail = 0;
    }
}

pub fn generate_uuid() -> Vec<u8> {
    let nanos = now_nanos() as u64;
    let mut x = nanos ^ 0x9e3779b97f4a7c15;
    let mut out = Vec::with_capacity(16);
    for _ in 0..16 {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push(x as u8);
    }
    out
}

pub const c1: i64 = 3432918353;

pub const c2: i64 = 461845907;

pub fn rotl32(x: u32, r: isize) -> u32 {
    let r = (r as u32) % 32;
    if r == 0 {
        x
    } else {
        (x << r) | (x >> (32 - r))
    }
}

pub fn fmix32(mut h_in: u32) -> u32 {
    h_in ^= h_in >> 16;
    h_in = h_in.wrapping_mul(0x85ebca6b);
    h_in ^= h_in >> 13;
    h_in = h_in.wrapping_mul(0xc2b2ae35);
    h_in ^= h_in >> 16;
    h_in
}

pub fn murmur3_32(data: Vec<u8>, seed: u32) -> u32 {
    let mut h1 = seed;
    let c1u = c1 as u32;
    let c2u = c2 as u32;
    let nblocks = data.len() / 4;
    for i in 0..nblocks {
        let k1 = u32::from_le_bytes([
            data[i * 4],
            data[i * 4 + 1],
            data[i * 4 + 2],
            data[i * 4 + 3],
        ]);
        let mut k1 = k1.wrapping_mul(c1u);
        k1 = rotl32(k1, 15);
        k1 = k1.wrapping_mul(c2u);
        h1 ^= k1;
        h1 = rotl32(h1, 13);
        h1 = h1.wrapping_mul(5).wrapping_add(0xe6546b64);
    }
    let tail = &data[nblocks * 4..];
    let mut k1 = 0u32;
    if tail.len() >= 3 {
        k1 ^= (tail[2] as u32) << 16;
    }
    if tail.len() >= 2 {
        k1 ^= (tail[1] as u32) << 8;
    }
    if !tail.is_empty() {
        k1 ^= tail[0] as u32;
        k1 = k1.wrapping_mul(c1u);
        k1 = rotl32(k1, 15);
        k1 = k1.wrapping_mul(c2u);
        h1 ^= k1;
    }
    h1 ^= data.len() as u32;
    fmix32(h1)
}

pub fn kafka_partition(key: Vec<u8>, num_partitions: isize) -> isize {
    if num_partitions <= 0 {
        return 0;
    }
    if key.is_empty() {
        return 0;
    }
    let hash = murmur3_32(key, 0) & 0x7fff_ffff;
    (hash as isize) % num_partitions
}

pub fn crc32_ieee(data: Vec<u8>) -> u32 {
    crate::common::crc32_ieee::crc32_ieee(data)
}

pub fn crc32_update(crc: u32, data: Vec<u8>) -> u32 {
    crate::common::crc32_ieee::crc32_ieee_update(crc, data)
}

pub fn encode_varint(value: i64) -> Vec<u8> {
    binary_utils::encode_varint(value)
}

pub fn encode_uvarint(value: u64) -> Vec<u8> {
    binary_utils::encode_uvarint(value)
}

pub fn decode_varint(data: Vec<u8>) -> (i64, isize) {
    binary_utils::decode_varint(data)
}

pub fn decode_uvarint(data: Vec<u8>) -> (u64, isize) {
    binary_utils::decode_uvarint(data)
}

pub fn varint_size(value: i64) -> isize {
    binary_utils::varint_size(value)
}

pub fn uvarint_size(value: u64) -> isize {
    binary_utils::uvarint_size(value)
}

pub fn hex_nibble_to_char(n: u8) -> String {
    let n = n & 0x0f;
    if n < 10 {
        ((b'0' + n) as char).to_string()
    } else {
        ((b'a' + n - 10) as char).to_string()
    }
}

pub fn write_u32_be(mut buf: Vec<u8>, val: u32) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn write_i32_be_at(mut buf: Vec<u8>, pos: isize, val: i32) {
    let bytes = val.to_be_bytes();
    for (i, b) in bytes.iter().enumerate() {
        let idx = pos + i as isize;
        if idx >= 0 && (idx as usize) < buf.len() {
            buf[idx as usize] = *b;
        }
    }
}

pub fn write_u32_be_at(buf: Vec<u8>, pos: isize, val: u32) {
    write_i32_be_at(buf, pos, val as i32);
}

pub fn read_u16_be(data: Vec<u8>) -> u16 {
    if data.len() < 2 {
        return 0;
    }
    u16::from_be_bytes([data[0], data[1]])
}

pub fn read_u32_be(data: Vec<u8>) -> u32 {
    if data.len() < 4 {
        return 0;
    }
    u32::from_be_bytes([data[0], data[1], data[2], data[3]])
}

pub fn write_i16_be(mut buf: Vec<u8>, val: i16) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn write_i32_be(mut buf: Vec<u8>, val: i32) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn write_i64_be(mut buf: Vec<u8>, val: i64) {
    buf.extend_from_slice(&val.to_be_bytes());
}

pub fn read_i16_be(data: Vec<u8>) -> i16 {
    read_u16_be(data) as i16
}

pub fn read_i32_be(data: Vec<u8>) -> i32 {
    read_u32_be(data) as i32
}

pub fn read_i64_be(data: Vec<u8>) -> i64 {
    if data.len() < 8 {
        return 0;
    }
    i64::from_be_bytes([
        data[0], data[1], data[2], data[3], data[4], data[5], data[6], data[7],
    ])
}

pub fn hex_char_to_nibble(c: u8) -> isize {
    binary_utils::hex_char_to_nibble(c)
}

pub fn escape_json_string(s: String) -> String {
    binary_utils::escape_json_string(s)
}

pub struct RingBuffer {
    pub buffer: Vec<u8>,
    pub capacity: isize,
    pub mask: isize,
    pub head: isize,
    pub tail: isize,
}

pub fn new_ring_buffer(size: isize) -> Box<RingBuffer> {
    let cap = size.max(1);
    Box::new(RingBuffer {
        buffer: vec![0u8; cap as usize],
        capacity: cap,
        mask: cap - 1,
        head: 0,
        tail: 0,
    })
}

pub fn count_leading_zeros(x: u64) -> isize {
    x.leading_zeros() as isize
}

pub fn count_trailing_zeros(x: u64) -> isize {
    x.trailing_zeros() as isize
}

pub fn popcount(x: u64) -> isize {
    x.count_ones() as isize
}
