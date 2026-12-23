// Little-endian integer helpers.

pub fn read_le_u32(data: Vec<u8>, pos: isize) -> u32 {
    let p = pos.max(0) as usize;
    if p + 4 > data.len() {
        return 0;
    }
    u32::from_le_bytes([data[p], data[p + 1], data[p + 2], data[p + 3]])
}

pub fn read_le_i32(data: Vec<u8>, pos: isize) -> i32 {
    read_le_u32(data, pos) as i32
}

pub fn read_le_u64(data: Vec<u8>, pos: isize) -> u64 {
    let p = pos.max(0) as usize;
    if p + 8 > data.len() {
        return 0;
    }
    u64::from_le_bytes([
        data[p],
        data[p + 1],
        data[p + 2],
        data[p + 3],
        data[p + 4],
        data[p + 5],
        data[p + 6],
        data[p + 7],
    ])
}

pub fn read_le_i64(data: Vec<u8>, pos: isize) -> i64 {
    read_le_u64(data, pos) as i64
}

pub fn write_le_u32(mut buf: Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

pub fn write_le_u64(mut buf: Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}
