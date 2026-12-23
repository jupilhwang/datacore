// Portable zero-copy style helpers.

use std::io::{Read, Seek, SeekFrom, Write};

impl TransferStats {
    pub fn average_transfer_size(&self) -> f64 {
        if self.total_operations == 0 {
            0.0
        } else {
            self.total_bytes_transferred as f64 / self.total_operations as f64
        }
    }
    pub fn success_rate(&self) -> f64 {
        if self.total_operations == 0 {
            0.0
        } else {
            (self.total_operations - self.failed_operations) as f64 / self.total_operations as f64
        }
    }
}

pub fn zero_copy_file_to_file(
    src_path: String,
    dst_path: String,
    offset: i64,
    length: i64,
) -> TransferResult {
    let mut src = match std::fs::File::open(&src_path) {
        Ok(f) => f,
        Err(e) => {
            return TransferResult {
                bytes_transferred: 0,
                success: false,
                error_msg: e.to_string(),
            }
        }
    };
    if offset > 0 {
        if let Err(e) = src.seek(SeekFrom::Start(offset as u64)) {
            return TransferResult {
                bytes_transferred: 0,
                success: false,
                error_msg: e.to_string(),
            };
        }
    }
    let mut data = Vec::new();
    let limit = if length > 0 {
        length as usize
    } else {
        usize::MAX
    };
    let mut buf = vec![0u8; 64 * 1024];
    while data.len() < limit {
        let want = (limit - data.len()).min(buf.len());
        match src.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(n) => data.extend_from_slice(&buf[..n]),
            Err(e) => {
                return TransferResult {
                    bytes_transferred: data.len() as i64,
                    success: false,
                    error_msg: e.to_string(),
                }
            }
        }
    }
    let mut dst = match std::fs::File::create(&dst_path) {
        Ok(f) => f,
        Err(e) => {
            return TransferResult {
                bytes_transferred: 0,
                success: false,
                error_msg: e.to_string(),
            }
        }
    };
    match dst.write_all(&data) {
        Ok(()) => TransferResult {
            bytes_transferred: data.len() as i64,
            success: true,
            error_msg: String::new(),
        },
        Err(e) => TransferResult {
            bytes_transferred: 0,
            success: false,
            error_msg: e.to_string(),
        },
    }
}

pub fn buffered_copy(
    mut src: std::fs::File,
    mut dst: std::fs::File,
    length: i64,
) -> TransferResult {
    let limit = if length > 0 { length as u64 } else { u64::MAX };
    let mut remaining = limit;
    let mut buf = vec![0u8; 64 * 1024];
    let mut total = 0i64;
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        match src.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(n) => {
                if let Err(e) = dst.write_all(&buf[..n]) {
                    return TransferResult {
                        bytes_transferred: total,
                        success: false,
                        error_msg: e.to_string(),
                    };
                }
                total += n as i64;
                remaining -= n as u64;
            }
            Err(e) => {
                return TransferResult {
                    bytes_transferred: total,
                    success: false,
                    error_msg: e.to_string(),
                }
            }
        }
    }
    TransferResult {
        bytes_transferred: total,
        success: true,
        error_msg: String::new(),
    }
}

pub struct IoVec {
    pub data: Vec<u8>,
}

pub fn scatter_read(
    mut file: std::fs::File,
    buffers: Vec<Box<crate::infra::performance::core::Buffer>>,
) -> TransferResult {
    let mut total = 0i64;
    for mut b in buffers {
        let mut tmp = vec![0u8; b.remaining().max(0) as usize];
        match file.read(&mut tmp) {
            Ok(n) => {
                b.write(tmp[..n].to_vec());
                total += n as i64;
            }
            Err(e) => {
                return TransferResult {
                    bytes_transferred: total,
                    success: false,
                    error_msg: e.to_string(),
                }
            }
        }
    }
    TransferResult {
        bytes_transferred: total,
        success: true,
        error_msg: String::new(),
    }
}

pub fn gather_write(
    mut file: std::fs::File,
    buffers: Vec<Box<crate::infra::performance::core::Buffer>>,
) -> TransferResult {
    let mut total = 0i64;
    for b in buffers {
        let data = b.bytes();
        if let Err(e) = file.write_all(&data) {
            return TransferResult {
                bytes_transferred: total,
                success: false,
                error_msg: e.to_string(),
            };
        }
        total += data.len() as i64;
    }
    TransferResult {
        bytes_transferred: total,
        success: true,
        error_msg: String::new(),
    }
}

pub fn fast_copy(mut dst: Vec<u8>, src: Vec<u8>) -> isize {
    let n = dst.len().min(src.len());
    dst[..n].copy_from_slice(&src[..n]);
    n as isize
}

pub fn fast_zero(mut buf: Vec<u8>) {
    for b in buf.iter_mut() {
        *b = 0;
    }
}

pub const page_size: i64 = 4096;

pub fn allocate_page_aligned(size: isize) -> Vec<u8> {
    vec![0u8; size.max(0) as usize]
}

pub struct TransferResult {
    pub bytes_transferred: i64,
    pub success: bool,
    pub error_msg: String,
}

pub struct TransferStats {
    pub total_bytes_transferred: u64,
    pub total_operations: u64,
    pub zero_copy_operations: u64,
    pub buffered_operations: u64,
    pub failed_operations: u64,
}
