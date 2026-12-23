// LZ4 frame compressor/decompressor (pure Rust, Kafka-compatible frame format).

impl Lz4Compressor {
    pub fn compress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        let mut result = Vec::with_capacity(data.len() + 32);
        result.extend_from_slice(lz4_magic_number);
        let flg = lz4_frame_version as u8;
        let bd = lz4_block_default as u8;
        result.push(flg);
        result.push(bd);
        result.push(calculate_header_checksum(vec![flg, bd]));
        let mut offset = 0usize;
        while offset < data.len() {
            let block_len = (data.len() - offset).min(65536);
            let block_size = (block_len as u32) | 0x8000_0000;
            result.extend_from_slice(&block_size.to_le_bytes());
            result.extend_from_slice(&data[offset..offset + block_len]);
            offset += block_len;
        }
        result.extend_from_slice(&0u32.to_le_bytes());
        Ok(result)
    }
    pub fn decompress(&self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        if data.is_empty() {
            return Ok(Vec::new());
        }
        if data.len() < 4 || data[0..4] != [0x04, 0x22, 0x4d, 0x18] {
            return Ok(data);
        }
        let mut pos = 4usize;
        if pos + 3 > data.len() {
            return Err("incomplete LZ4 frame header".to_string());
        }
        let flg = data[pos];
        pos += 1;
        let _bd = data[pos];
        pos += 1;
        let _checksum = data[pos];
        pos += 1;
        let mut result = Vec::new();
        while pos + 4 <= data.len() {
            let block_size =
                u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]);
            pos += 4;
            if block_size == 0 {
                break;
            }
            let is_uncompressed = (block_size & 0x8000_0000) != 0;
            let size = (block_size & 0x7fff_ffff) as usize;
            if pos + size > data.len() {
                return Err("incomplete LZ4 block".to_string());
            }
            if is_uncompressed {
                result.extend_from_slice(&data[pos..pos + size]);
            } else {
                let dec = lz4_decompress_block(data[pos..pos + size].to_vec())?;
                result.extend_from_slice(&dec);
            }
            pos += size;
            if flg & 0x10 != 0 {
                if pos + 4 > data.len() {
                    return Err("incomplete LZ4 block checksum".to_string());
                }
                pos += 4;
            }
        }
        Ok(result)
    }
    pub fn compression_type(&self) -> crate::infra::compression::CompressionType {
        crate::infra::compression::CompressionType::lz4
    }
}

impl crate::infra::compression::Compressor for Lz4Compressor {
    fn compress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Lz4Compressor::compress(self, data)
    }
    fn decompress(&mut self, data: Vec<u8>) -> Result<Vec<u8>, String> {
        Lz4Compressor::decompress(self, data)
    }
    fn compression_type(&mut self) -> crate::infra::compression::CompressionType {
        Lz4Compressor::compression_type(self)
    }
}

pub struct Lz4Compressor {}

pub const lz4_magic_number: &'static [u8] = &[4, 34, 77, 24];
pub const lz4_frame_version: i64 = 64;
pub const lz4_block_default: i64 = 64;

pub fn new_lz4_compressor() -> Box<Lz4Compressor> {
    Box::new(Lz4Compressor {})
}

pub fn lz4_decompress_block(compressed_data: Vec<u8>) -> Result<Vec<u8>, String> {
    let src = compressed_data;
    let mut out = Vec::new();
    let mut ip = 0usize;
    while ip < src.len() {
        let token = src[ip];
        ip += 1;
        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if ip >= src.len() {
                    return Err("incomplete lz4 literal length".to_string());
                }
                let b = src[ip] as usize;
                ip += 1;
                lit_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        if ip + lit_len > src.len() {
            return Err("incomplete lz4 literals".to_string());
        }
        out.extend_from_slice(&src[ip..ip + lit_len]);
        ip += lit_len;
        if ip >= src.len() {
            break;
        }
        if ip + 2 > src.len() {
            return Err("incomplete lz4 offset".to_string());
        }
        let offset = src[ip] as usize | ((src[ip + 1] as usize) << 8);
        ip += 2;
        if offset == 0 || offset > out.len() {
            return Err("invalid lz4 offset".to_string());
        }
        let mut match_len = (token & 0x0f) as usize;
        if match_len == 15 {
            loop {
                if ip >= src.len() {
                    return Err("incomplete lz4 match length".to_string());
                }
                let b = src[ip] as usize;
                ip += 1;
                match_len += b;
                if b != 255 {
                    break;
                }
            }
        }
        match_len += 4;
        let start = out.len() - offset;
        for i in 0..match_len {
            let b = out[start + i];
            out.push(b);
        }
    }
    Ok(out)
}

pub fn calculate_header_checksum(header: Vec<u8>) -> u8 {
    (xxh32(&header, 0) >> 8) as u8
}

fn xxh32(data: &[u8], seed: u32) -> u32 {
    const P1: u32 = 0x9E3779B1;
    const P2: u32 = 0x85EBCA77;
    const P3: u32 = 0xC2B2AE3D;
    const P4: u32 = 0x27D4EB2F;
    const P5: u32 = 0x165667B1;
    let mut h: u32;
    let mut i = 0usize;
    if data.len() >= 16 {
        let mut v1 = seed.wrapping_add(P1).wrapping_add(P2);
        let mut v2 = seed.wrapping_add(P2);
        let mut v3 = seed;
        let mut v4 = seed.wrapping_sub(P1);
        while i + 16 <= data.len() {
            let round = |acc: u32, lane: u32| -> u32 {
                acc.wrapping_add(lane.wrapping_mul(P2))
                    .rotate_left(13)
                    .wrapping_mul(P1)
            };
            let l1 = u32::from_le_bytes(data[i..i + 4].try_into().unwrap());
            let l2 = u32::from_le_bytes(data[i + 4..i + 8].try_into().unwrap());
            let l3 = u32::from_le_bytes(data[i + 8..i + 12].try_into().unwrap());
            let l4 = u32::from_le_bytes(data[i + 12..i + 16].try_into().unwrap());
            v1 = round(v1, l1);
            v2 = round(v2, l2);
            v3 = round(v3, l3);
            v4 = round(v4, l4);
            i += 16;
        }
        h = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
    } else {
        h = seed.wrapping_add(P5);
    }
    h = h.wrapping_add(data.len() as u32);
    while i + 4 <= data.len() {
        let lane = u32::from_le_bytes(data[i..i + 4].try_into().unwrap());
        h = h
            .wrapping_add(lane.wrapping_mul(P3))
            .rotate_left(17)
            .wrapping_mul(P4);
        i += 4;
    }
    while i < data.len() {
        h = h
            .wrapping_add((data[i] as u32).wrapping_mul(P5))
            .rotate_left(11)
            .wrapping_mul(P1);
        i += 1;
    }
    h ^= h >> 15;
    h = h.wrapping_mul(P2);
    h ^= h >> 13;
    h = h.wrapping_mul(P3);
    h ^= h >> 16;
    h
}
