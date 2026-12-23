// Record batch size calculation and zero-copy encoding helpers.

pub fn calculate_record_size(
    timestamp_delta: i64,
    offset_delta: i32,
    record: Box<crate::domain::Record>,
) -> isize {
    fn varint_len(v: i64) -> isize {
        let mut u = ((v << 1) ^ (v >> 63)) as u64;
        let mut n = 1;
        while u >= 0x80 {
            u >>= 7;
            n += 1;
        }
        n
    }
    let mut size = 1isize;
    size += varint_len(timestamp_delta);
    size += varint_len(offset_delta as i64);
    size += varint_len(record.key.len() as i64) + record.key.len() as isize;
    size += varint_len(record.value.len() as i64) + record.value.len() as isize;
    size += varint_len(record.headers.len() as i64);
    for (k, v) in &record.headers {
        size += varint_len(k.len() as i64) + k.len() as isize;
        size += varint_len(v.len() as i64) + v.len() as isize;
    }
    let body_len = size;
    varint_len(body_len as i64) + body_len
}

pub fn encode_record_batch_zerocopy(
    records: Vec<crate::domain::Record>,
    base_offset: i64,
) -> Vec<u8> {
    crate::infra::protocol::kafka::codec::encode_record_batch(records, base_offset)
}

pub fn estimate_batch_size(records: Vec<crate::domain::Record>) -> isize {
    let base_timestamp = records.first().map(|r| r.timestamp).unwrap_or(0);
    let records_size: isize = records
        .iter()
        .enumerate()
        .map(|(i, r)| {
            calculate_record_size(r.timestamp - base_timestamp, i as i32, Box::new(r.clone()))
        })
        .sum();
    61 + records_size
}

pub fn calculate_crc32c(data: Vec<u8>) -> u32 {
    crate::common::crc32c::crc32c(data)
}
