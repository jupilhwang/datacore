// @generated from src/infra/performance/sysio/dma.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl DmaTransfer {
    pub fn scatter_read(&mut self, fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
        todo!()
    }
    pub fn gather_write(&mut self, fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
        todo!()
    }
    pub fn sendfile(&mut self, out_fd: i32, in_fd: i32, offset: i64, count: i64) -> DmaResult {
        todo!()
    }
    pub fn copy_file(&mut self, fd_in: i32, fd_out: i32, count: i64) -> DmaResult {
        todo!()
    }
    pub fn get_stats(&self) -> DmaStats {
        todo!()
    }
    pub fn zero_copy_ratio(&self) -> f64 {
        todo!()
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
    todo!()
}

pub struct DmaResult {
    pub bytes_transferred: i64,
    pub success: bool,
    pub error_msg: String,
    pub used_zero_copy: bool,
    pub new_offset: i64,
}

pub fn dma_success(bytes: i64, zero_copy: bool) -> DmaResult {
    todo!()
}

pub fn dma_success_with_offset(bytes: i64, zero_copy: bool, offset: i64) -> DmaResult {
    todo!()
}

pub fn dma_error(msg: String) -> DmaResult {
    todo!()
}

pub struct ScatterGatherBuffer {
    pub data: Vec<u8>,
    pub len: i32,
}

pub fn new_sg_buffer(size: i32) -> ScatterGatherBuffer {
    todo!()
}

pub fn new_sg_buffer_from(data: Vec<u8>) -> ScatterGatherBuffer {
    todo!()
}

pub fn scatter_read_native(fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}

pub fn scatter_read_fallback(fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}

pub fn gather_write_native(fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}

pub fn gather_write_fallback(fd: i32, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}

pub fn sendfile_native(out_fd: i32, in_fd: i32, offset: i64, count: i64) -> DmaResult {
    todo!()
}

pub fn sendfile_fallback(out_fd: i32, in_fd: i32, offset: i64, count: i64) -> DmaResult {
    todo!()
}

pub fn splice_native(fd_in: i32, fd_out: i32, count: i64, use_pipe: bool) -> DmaResult {
    todo!()
}

pub fn copy_file_range_native(
    fd_in: i32,
    off_in: i64,
    fd_out: i32,
    off_out: i64,
    count: i64,
) -> DmaResult {
    todo!()
}

pub struct DmaTransfer {
    pub capabilities: PlatformCapabilities,
    pub stats: DmaStats,
}

pub struct DmaStats {
    pub total_transfers: u64,
    pub zero_copy_transfers: u64,
    pub fallback_transfers: u64,
    pub bytes_zero_copy: u64,
    pub bytes_fallback: u64,
}

pub fn new_dma_transfer() -> DmaTransfer {
    todo!()
}

pub fn get_fd(file: std::fs::File) -> i32 {
    todo!()
}

pub fn scatter_read_file(file: std::fs::File, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}

pub fn gather_write_file(file: std::fs::File, buffers: Vec<ScatterGatherBuffer>) -> DmaResult {
    todo!()
}
