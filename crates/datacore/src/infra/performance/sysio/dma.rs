// DMA / scatter-gather helpers with portable fallbacks.

use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::io::{AsRawFd, FromRawFd};

fn file_from_fd(fd: isize) -> Result<std::fs::File, String> {
    if fd < 0 {
        return Err("invalid file descriptor".to_string());
    }
    let file = unsafe { std::fs::File::from_raw_fd(fd as i32) };
    let dup = file.try_clone().map_err(|e| e.to_string())?;
    std::mem::forget(file);
    Ok(dup)
}

impl DmaTransfer {
    pub fn scatter_read(&mut self, fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
        let result = scatter_read_fallback(fd, buffers);
        self.record(&result);
        result
    }
    pub fn gather_write(&mut self, fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
        let result = gather_write_fallback(fd, buffers);
        self.record(&result);
        result
    }
    pub fn sendfile(&mut self, out_fd: isize, in_fd: isize, offset: i64, count: i64) -> DmaResult {
        let result = sendfile_fallback(out_fd, in_fd, offset, count);
        self.record(&result);
        result
    }
    pub fn copy_file(&mut self, fd_in: isize, fd_out: isize, count: i64) -> DmaResult {
        let result = sendfile_fallback(fd_out, fd_in, 0, count);
        self.record(&result);
        result
    }
    fn record(&mut self, result: &DmaResult) {
        self.stats.total_transfers += 1;
        if result.success {
            if result.used_zero_copy {
                self.stats.zero_copy_transfers += 1;
                self.stats.bytes_zero_copy += result.bytes_transferred.max(0) as u64;
            } else {
                self.stats.fallback_transfers += 1;
                self.stats.bytes_fallback += result.bytes_transferred.max(0) as u64;
            }
        }
    }
    pub fn get_stats(&self) -> DmaStats {
        DmaStats {
            total_transfers: self.stats.total_transfers,
            zero_copy_transfers: self.stats.zero_copy_transfers,
            fallback_transfers: self.stats.fallback_transfers,
            bytes_zero_copy: self.stats.bytes_zero_copy,
            bytes_fallback: self.stats.bytes_fallback,
        }
    }
    pub fn zero_copy_ratio(&self) -> f64 {
        if self.stats.total_transfers == 0 {
            0.0
        } else {
            self.stats.zero_copy_transfers as f64 / self.stats.total_transfers as f64
        }
    }
}

pub struct PlatformCapabilities {
    pub has_scatter_gather: bool,
    pub has_sendfile: bool,
    pub has_splice: bool,
    pub has_copy_file_range: bool,
    pub os_name: String,
}

pub fn get_platform_capabilities() -> PlatformCapabilities {
    PlatformCapabilities {
        has_scatter_gather: true,
        has_sendfile: true,
        has_splice: true,
        has_copy_file_range: true,
        os_name: std::env::consts::OS.to_string(),
    }
}

#[derive(Clone, Debug)]
pub struct DmaResult {
    pub bytes_transferred: i64,
    pub success: bool,
    pub error_msg: String,
    pub used_zero_copy: bool,
    pub new_offset: i64,
}

pub fn dma_success(bytes: i64, zero_copy: bool) -> DmaResult {
    dma_success_with_offset(bytes, zero_copy, 0)
}

pub fn dma_success_with_offset(bytes: i64, zero_copy: bool, offset: i64) -> DmaResult {
    DmaResult {
        bytes_transferred: bytes,
        success: true,
        error_msg: String::new(),
        used_zero_copy: zero_copy,
        new_offset: offset,
    }
}

pub fn dma_error(msg: String) -> DmaResult {
    DmaResult {
        bytes_transferred: 0,
        success: false,
        error_msg: msg,
        used_zero_copy: false,
        new_offset: 0,
    }
}

pub struct ScatterGatherBuffer {
    pub data: Vec<u8>,
    pub len: isize,
}

pub fn new_sg_buffer(size: isize) -> ScatterGatherBuffer {
    ScatterGatherBuffer {
        data: vec![0u8; size.max(0) as usize],
        len: size.max(0),
    }
}

pub fn new_sg_buffer_from(data: Vec<u8>) -> ScatterGatherBuffer {
    let len = data.len() as isize;
    ScatterGatherBuffer { data, len }
}

pub fn scatter_read_native(fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    scatter_read_fallback(fd, buffers)
}

pub fn scatter_read_fallback(fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    let mut file = match file_from_fd(fd) {
        Ok(f) => f,
        Err(e) => return dma_error(e),
    };
    let mut total = 0i64;
    for mut b in buffers {
        let mut tmp = vec![0u8; b.len.max(0) as usize];
        match file.read(&mut tmp) {
            Ok(n) => {
                b.data = tmp[..n].to_vec();
                b.len = n as isize;
                total += n as i64;
            }
            Err(e) => return dma_error(e.to_string()),
        }
    }
    dma_success(total, false)
}

pub fn gather_write_native(fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    gather_write_fallback(fd, buffers)
}

pub fn gather_write_fallback(fd: isize, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    let mut file = match file_from_fd(fd) {
        Ok(f) => f,
        Err(e) => return dma_error(e),
    };
    let mut total = 0i64;
    for b in buffers {
        let n = (b.len.max(0) as usize).min(b.data.len());
        if let Err(e) = file.write_all(&b.data[..n]) {
            return dma_error(e.to_string());
        }
        total += n as i64;
    }
    dma_success(total, false)
}

pub fn sendfile_native(out_fd: isize, in_fd: isize, offset: i64, count: i64) -> DmaResult {
    sendfile_fallback(out_fd, in_fd, offset, count)
}

pub fn sendfile_fallback(out_fd: isize, in_fd: isize, offset: i64, count: i64) -> DmaResult {
    let mut src = match file_from_fd(in_fd) {
        Ok(f) => f,
        Err(e) => return dma_error(e),
    };
    let mut dst = match file_from_fd(out_fd) {
        Ok(f) => f,
        Err(e) => return dma_error(e),
    };
    if offset > 0 {
        if let Err(e) = src.seek(SeekFrom::Start(offset as u64)) {
            return dma_error(e.to_string());
        }
    }
    let mut remaining = if count > 0 { count as u64 } else { u64::MAX };
    let mut buf = vec![0u8; 64 * 1024];
    let mut total = 0i64;
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        match src.read(&mut buf[..want]) {
            Ok(0) => break,
            Ok(n) => {
                if let Err(e) = dst.write_all(&buf[..n]) {
                    return dma_error(e.to_string());
                }
                total += n as i64;
                remaining -= n as u64;
            }
            Err(e) => return dma_error(e.to_string()),
        }
    }
    dma_success_with_offset(total, false, offset + total)
}

pub fn splice_native(fd_in: isize, fd_out: isize, count: i64, _use_pipe: bool) -> DmaResult {
    sendfile_fallback(fd_out, fd_in, 0, count)
}

pub fn copy_file_range_native(
    fd_in: isize,
    off_in: i64,
    fd_out: isize,
    _off_out: i64,
    count: i64,
) -> DmaResult {
    sendfile_fallback(fd_out, fd_in, off_in, count)
}

pub struct DmaTransfer {
    pub capabilities: PlatformCapabilities,
    pub stats: DmaStats,
}

#[derive(Clone, Debug, Default)]
pub struct DmaStats {
    pub total_transfers: u64,
    pub zero_copy_transfers: u64,
    pub fallback_transfers: u64,
    pub bytes_zero_copy: u64,
    pub bytes_fallback: u64,
}

pub fn new_dma_transfer() -> DmaTransfer {
    DmaTransfer {
        capabilities: get_platform_capabilities(),
        stats: DmaStats::default(),
    }
}

pub fn get_fd(file: std::fs::File) -> isize {
    let fd = file.as_raw_fd() as isize;
    std::mem::forget(file);
    fd
}

pub fn scatter_read_file(file: std::fs::File, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    scatter_read_fallback(get_fd(file), buffers)
}

pub fn gather_write_file(file: std::fs::File, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    gather_write_fallback(get_fd(file), buffers)
}
