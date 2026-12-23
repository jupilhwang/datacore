// Minimal Avro encoding for Iceberg manifests.

use crate::infra::storage::plugins::s3::{IcebergDataFile, IcebergManifest};
use std::collections::HashMap;

fn avro_zigzag(n: i64) -> Vec<u8> {
    let mut u = ((n << 1) ^ (n >> 63)) as u64;
    let mut out = Vec::new();
    loop {
        if u < 0x80 {
            out.push(u as u8);
            break;
        }
        out.push(((u & 0x7f) as u8) | 0x80);
        u >>= 7;
    }
    out
}

fn append_string(buf: &mut Vec<u8>, s: String) {
    buf.extend_from_slice(&avro_zigzag(s.len() as i64));
    buf.extend_from_slice(s.as_bytes());
}

fn append_bytes(buf: &mut Vec<u8>, data: Vec<u8>) {
    buf.extend_from_slice(&avro_zigzag(data.len() as i64));
    buf.extend_from_slice(&data);
}

fn append_map_string(buf: &mut Vec<u8>, map: HashMap<String, String>) {
    if map.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(map.len() as i64));
    for (k, v) in map {
        append_string(buf, k);
        append_string(buf, v);
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

fn append_manifest_entry(buf: &mut Vec<u8>, file: &IcebergDataFile, snapshot_id: i64) {
    buf.extend_from_slice(&avro_zigzag(1));
    append_string(buf, file.file_path.clone());
    append_string(buf, file.file_format.clone());
    append_map_string(buf, file.partition.clone());
    buf.extend_from_slice(&avro_zigzag(file.record_count));
    buf.extend_from_slice(&avro_zigzag(file.file_size_in_bytes));
    append_int_long_map(buf, file.column_sizes.clone());
    append_int_long_map(buf, file.value_counts.clone());
    append_int_long_map(buf, file.null_value_counts.clone());
    append_int_bytes_map(buf, file.lower_bounds.clone());
    append_int_bytes_map(buf, file.upper_bounds.clone());
    buf.extend_from_slice(&avro_zigzag(snapshot_id));
    buf.extend_from_slice(&avro_zigzag(file.row_lineage_first));
    buf.extend_from_slice(&avro_zigzag(file.row_lineage_last));
}

fn append_int_long_map(buf: &mut Vec<u8>, m: HashMap<isize, i64>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(k as i64));
        buf.extend_from_slice(&avro_zigzag(v));
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

fn append_int_bytes_map(buf: &mut Vec<u8>, m: HashMap<isize, Vec<u8>>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(k as i64));
        append_bytes(buf, v);
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

impl crate::infra::storage::plugins::s3::IcebergWriter {
    pub fn encode_manifest(&self, data_files: Vec<IcebergDataFile>) -> Result<Vec<u8>, String> {
        let mut buf = b"Obj\x01".to_vec();
        let mut meta = HashMap::new();
        meta.insert("format-version".to_string(), "2".to_string());
        append_map_string(&mut buf, meta);
        let sync = avro_generate_sync_marker("manifest".to_string());
        buf.extend_from_slice(&sync);
        let mut block = Vec::new();
        for f in &data_files {
            append_manifest_entry(&mut block, f, 0);
        }
        if !data_files.is_empty() {
            buf.extend_from_slice(&avro_zigzag(data_files.len() as i64));
            buf.extend_from_slice(&avro_zigzag(block.len() as i64));
            buf.extend_from_slice(&block);
            buf.extend_from_slice(&sync);
        }
        Ok(buf)
    }
    pub fn encode_manifest_list(&self, manifest: IcebergManifest) -> Result<Vec<u8>, String> {
        let mut buf = b"Obj\x01".to_vec();
        let mut meta = HashMap::new();
        meta.insert("format-version".to_string(), "2".to_string());
        append_map_string(&mut buf, meta);
        let sync = avro_generate_sync_marker("manifest-list".to_string());
        buf.extend_from_slice(&sync);
        let mut block = Vec::new();
        append_string(&mut block, manifest.manifest_path);
        block.extend_from_slice(&avro_zigzag(manifest.manifest_length));
        block.extend_from_slice(&avro_zigzag(manifest.snapshot_id));
        block.extend_from_slice(&avro_zigzag(manifest.added_files as i64));
        block.extend_from_slice(&avro_zigzag(manifest.deleted_files as i64));
        block.extend_from_slice(&avro_zigzag(manifest.added_rows));
        block.extend_from_slice(&avro_zigzag(manifest.deleted_rows));
        buf.extend_from_slice(&avro_zigzag(1));
        buf.extend_from_slice(&avro_zigzag(block.len() as i64));
        buf.extend_from_slice(&block);
        buf.extend_from_slice(&sync);
        Ok(buf)
    }
}

pub fn avro_generate_sync_marker(source: String) -> Vec<u8> {
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x84222325cbf29ce4;
    for b in source.bytes() {
        h1 ^= b as u64;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 ^= (b as u64).rotate_left(3);
        h2 = h2.wrapping_mul(0x100000001b3);
    }
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(&h1.to_le_bytes());
    out.extend_from_slice(&h2.to_le_bytes());
    out
}

pub fn avro_write_varint(mut buf: Vec<u8>, n: i64) {
    buf.extend_from_slice(&avro_zigzag(n));
}

pub fn avro_write_string(mut buf: Vec<u8>, s: String) {
    append_string(&mut buf, s);
}

pub fn avro_write_bytes(mut buf: Vec<u8>, data: Vec<u8>) {
    append_bytes(&mut buf, data);
}

pub fn avro_write_meta_map(mut buf: Vec<u8>, meta: HashMap<String, String>) {
    append_map_string(&mut buf, meta);
}

pub fn avro_write_nullable_long(mut buf: Vec<u8>, value: i64) {
    buf.extend_from_slice(&avro_zigzag(1));
    buf.extend_from_slice(&avro_zigzag(value));
}

pub fn avro_write_manifest_entry(mut buf: Vec<u8>, file: IcebergDataFile, snapshot_id: i64) {
    buf.extend_from_slice(&avro_zigzag(1));
    append_string(&mut buf, file.file_path);
    append_string(&mut buf, file.file_format);
    append_map_string(&mut buf, file.partition);
    buf.extend_from_slice(&avro_zigzag(file.record_count));
    buf.extend_from_slice(&avro_zigzag(file.file_size_in_bytes));
    avro_write_int_long_map(buf.clone(), file.column_sizes);
    avro_write_int_long_map(buf.clone(), file.value_counts);
    avro_write_int_long_map(buf.clone(), file.null_value_counts);
    avro_write_int_bytes_map(buf.clone(), file.lower_bounds);
    avro_write_int_bytes_map(buf.clone(), file.upper_bounds);
    buf.extend_from_slice(&avro_zigzag(snapshot_id));
    buf.extend_from_slice(&avro_zigzag(file.row_lineage_first));
    buf.extend_from_slice(&avro_zigzag(file.row_lineage_last));
}

pub fn avro_write_nullable_int_long_map(mut buf: Vec<u8>, m: HashMap<isize, i64>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(1));
        buf.extend_from_slice(&avro_zigzag(k as i64));
        buf.extend_from_slice(&avro_zigzag(v));
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

pub fn avro_write_nullable_int_bytes_map(mut buf: Vec<u8>, m: HashMap<isize, Vec<u8>>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(1));
        buf.extend_from_slice(&avro_zigzag(k as i64));
        append_bytes(&mut buf, v);
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

pub fn avro_write_int_long_map(mut buf: Vec<u8>, m: HashMap<isize, i64>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(k as i64));
        buf.extend_from_slice(&avro_zigzag(v));
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

pub fn avro_write_int_bytes_map(mut buf: Vec<u8>, m: HashMap<isize, Vec<u8>>) {
    if m.is_empty() {
        buf.extend_from_slice(&avro_zigzag(0));
        return;
    }
    buf.extend_from_slice(&avro_zigzag(m.len() as i64));
    for (k, v) in m {
        buf.extend_from_slice(&avro_zigzag(k as i64));
        append_bytes(&mut buf, v);
    }
    buf.extend_from_slice(&avro_zigzag(0));
}

pub fn avro_write_manifest_file_entry(mut buf: Vec<u8>, manifest: IcebergManifest) {
    append_string(&mut buf, manifest.manifest_path);
    buf.extend_from_slice(&avro_zigzag(manifest.manifest_length));
    buf.extend_from_slice(&avro_zigzag(manifest.snapshot_id));
    buf.extend_from_slice(&avro_zigzag(manifest.added_files as i64));
    buf.extend_from_slice(&avro_zigzag(manifest.deleted_files as i64));
    buf.extend_from_slice(&avro_zigzag(manifest.added_rows));
    buf.extend_from_slice(&avro_zigzag(manifest.deleted_rows));
}

pub fn avro_write_nullable_int(mut buf: Vec<u8>, value: isize) {
    buf.extend_from_slice(&avro_zigzag(1));
    buf.extend_from_slice(&avro_zigzag(value as i64));
}

pub fn iceberg_serialize_long(v: i64) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

pub fn iceberg_serialize_int(v: i32) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

pub fn iceberg_serialize_string(s: String) -> Vec<u8> {
    let mut out = (s.len() as i32).to_be_bytes().to_vec();
    out.extend_from_slice(s.as_bytes());
    out
}
