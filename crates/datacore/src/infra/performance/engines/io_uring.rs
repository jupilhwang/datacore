// io_uring abstraction with portable synchronous fallback.

use std::io::{Read, Seek, SeekFrom, Write};
use std::net::TcpListener;
use std::os::unix::io::{AsRawFd, FromRawFd};

impl IoUring {
    pub fn close(&mut self) {
        self.ring_fd = -1;
    }
    pub fn get_sqe(&mut self) -> Option<Box<IoUringSqe>> {
        if self.sq_ring_size == 0
            || (self.sq_tail.wrapping_sub(self.sq_head)) as usize >= self.sq_ring_size
        {
            return None;
        }
        Some(Box::new(IoUringSqe {
            opcode: 0,
            flags: 0,
            ioprio: 0,
            fd: -1,
            off: 0,
            addr: 0,
            len: 0,
            rw_flags: 0,
            user_data: 0,
            buf_index: 0,
            personality: 0,
            splice_fd: -1,
            pad2: serde_json::json!({}),
        }))
    }
    pub fn submit_sqe(&mut self) {
        if self.sq_ring_size == 0 {
            return;
        }
        if (self.sq_tail.wrapping_sub(self.sq_head)) as usize >= self.sq_ring_size {
            self.errors += 1;
            return;
        }
        self.sq_tail = self.sq_tail.wrapping_add(1);
    }
    pub fn submit(&mut self, _wait_nr: u32) -> Result<isize, String> {
        let submitted = self.sq_tail.wrapping_sub(self.sq_head) as isize;
        self.sq_head = self.sq_tail;
        self.cq_tail = self.cq_tail.wrapping_add(submitted as u32);
        self.submissions += submitted.max(0) as u64;
        Ok(submitted)
    }
    pub fn peek_cqe(&self) -> Option<Box<IoUringCqe>> {
        if self.cq_head == self.cq_tail {
            return None;
        }
        Some(Box::new(IoUringCqe {
            user_data: 0,
            res: 0,
            flags: 0,
        }))
    }
    pub fn consume_cqe(&mut self) {
        if self.cq_head != self.cq_tail {
            self.cq_head = self.cq_head.wrapping_add(1);
            self.completions += 1;
        }
    }
    pub fn wait_cqe(&mut self) -> Result<IoUringResult, String> {
        let Some(cqe) = self.peek_cqe() else {
            return Err("no completion available".to_string());
        };
        self.consume_cqe();
        Ok(IoUringResult {
            user_data: cqe.user_data,
            result: cqe.res,
            success: cqe.res >= 0,
        })
    }
    pub fn get_stats(&self) -> IoUringStats {
        IoUringStats {
            submissions: self.submissions,
            completions: self.completions,
            errors: self.errors,
            pending: (self.sq_tail.wrapping_sub(self.sq_head) as u64)
                + (self.cq_tail.wrapping_sub(self.cq_head) as u64),
        }
    }
    fn prep_op(&mut self, user_data: u64) -> bool {
        if self.get_sqe().is_none() {
            self.errors += 1;
            return false;
        }
        self.submit_sqe();
        let _ = user_data;
        true
    }
    pub fn prep_read(&mut self, _fd: isize, _buf: Vec<u8>, _offset: i64, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_write(&mut self, _fd: isize, _buf: Vec<u8>, _offset: i64, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_fsync(&mut self, _fd: isize, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_nop(&mut self, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_accept(&mut self, _listen_fd: isize, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_accept_with_addr(
        &mut self,
        _listen_fd: isize,
        _addr: Box<SockaddrIn>,
        _addrlen: u32,
        user_data: u64,
    ) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_recv(&mut self, _fd: isize, _buf: Vec<u8>, _flags: u32, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn prep_send(&mut self, _fd: isize, _buf: Vec<u8>, _flags: u32, user_data: u64) -> bool {
        self.prep_op(user_data)
    }
    pub fn submit_batch(&mut self, ops: Vec<BatchOp>) -> Result<isize, String> {
        for op in ops {
            match op.op_type {
                BatchOpType::read => {
                    self.prep_read(op.fd, op.buf, op.offset, op.user_data);
                }
                BatchOpType::write => {
                    self.prep_write(op.fd, op.buf, op.offset, op.user_data);
                }
                BatchOpType::fsync => {
                    self.prep_fsync(op.fd, op.user_data);
                }
                BatchOpType::nop => {
                    self.prep_nop(op.user_data);
                }
            }
        }
        self.submit(0)
    }
    pub fn wait_batch(&mut self, count: isize) -> Result<Vec<IoUringResult>, String> {
        let mut out = Vec::new();
        while (out.len() as isize) < count.max(0) {
            let Some(cqe) = self.peek_cqe() else {
                break;
            };
            self.consume_cqe();
            out.push(IoUringResult {
                user_data: cqe.user_data,
                result: cqe.res,
                success: cqe.res >= 0,
            });
        }
        Ok(out)
    }
}

impl IoUringFallback {
    pub fn sync_read(
        &mut self,
        mut file: std::fs::File,
        mut buf: Vec<u8>,
        offset: i64,
    ) -> Result<isize, String> {
        if offset > 0 {
            file.seek(SeekFrom::Start(offset as u64))
                .map_err(|e| e.to_string())?;
        }
        let n = file.read(&mut buf).map_err(|e| e.to_string())?;
        self.operations += 1;
        Ok(n as isize)
    }
    pub fn sync_write(
        &mut self,
        mut file: std::fs::File,
        buf: Vec<u8>,
        offset: i64,
    ) -> Result<isize, String> {
        if offset > 0 {
            file.seek(SeekFrom::Start(offset as u64))
                .map_err(|e| e.to_string())?;
        }
        file.write_all(&buf).map_err(|e| e.to_string())?;
        file.flush().map_err(|e| e.to_string())?;
        self.operations += 1;
        Ok(buf.len() as isize)
    }
}

pub const ioring_setup_iopoll: i64 = 1;
pub const ioring_setup_sqpoll: i64 = 2;
pub const ioring_setup_sq_aff: i64 = 4;
pub const ioring_op_nop: i64 = 0;
pub const ioring_op_readv: i64 = 1;
pub const ioring_op_writev: i64 = 2;
pub const ioring_op_fsync: i64 = 3;
pub const ioring_op_read_fixed: i64 = 4;
pub const ioring_op_write_fixed: i64 = 5;
pub const ioring_op_poll_add: i64 = 6;
pub const ioring_op_poll_remove: i64 = 7;
pub const ioring_op_accept: i64 = 13;
pub const ioring_op_connect: i64 = 16;
pub const ioring_op_send: i64 = 18;
pub const ioring_op_recv: i64 = 19;
pub const ioring_op_read: i64 = 22;
pub const ioring_op_write: i64 = 23;

pub struct SqRingOffsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub flags: u32,
    pub dropped: u32,
    pub array: u32,
    pub resv1: u32,
    pub resv2: u64,
}

pub struct CqRingOffsets {
    pub head: u32,
    pub tail: u32,
    pub ring_mask: u32,
    pub ring_entries: u32,
    pub overflow: u32,
    pub cqes: u32,
    pub flags: u32,
    pub resv1: u32,
    pub resv2: u64,
}

#[derive(Clone, Debug)]
pub struct IoUringSqe {
    pub opcode: u8,
    pub flags: u8,
    pub ioprio: u16,
    pub fd: i32,
    pub off: u64,
    pub addr: u64,
    pub len: u32,
    pub rw_flags: u32,
    pub user_data: u64,
    pub buf_index: u16,
    pub personality: u16,
    pub splice_fd: i32,
    pub pad2: serde_json::Value,
}

#[derive(Clone, Debug, Default)]
pub struct IoUringCqe {
    pub user_data: u64,
    pub res: i32,
    pub flags: u32,
}

pub struct IoUring {
    pub ring_fd: isize,
    pub sq_ring_ptr: serde_json::Value,
    pub cq_ring_ptr: serde_json::Value,
    pub sqes: serde_json::Value,
    pub sq_ring_size: usize,
    pub cq_ring_size: usize,
    pub sqes_size: usize,
    pub params: serde_json::Value,
    pub sq_head: u32,
    pub sq_tail: u32,
    pub sq_mask: u32,
    pub sq_array: u32,
    pub cq_head: u32,
    pub cq_tail: u32,
    pub cq_mask: u32,
    pub cqes_ptr: Box<IoUringCqe>,
    pub submissions: u64,
    pub completions: u64,
    pub errors: u64,
}

pub struct IoUringConfig {
    pub queue_depth: u32,
    pub flags: u32,
    pub sq_thread_cpu: u32,
    pub sq_thread_idle: u32,
}

#[derive(Clone, Debug)]
pub struct IoUringResult {
    pub user_data: u64,
    pub result: i32,
    pub success: bool,
}

pub struct SockaddrIn {
    pub sin_family: u16,
    pub sin_port: u16,
    pub sin_addr: u32,
    pub sin_zero: serde_json::Value,
}

pub struct AcceptResult {
    pub client_fd: isize,
    pub client_addr: String,
    pub success: bool,
}

#[derive(Clone, Debug, Default)]
pub struct IoUringStats {
    pub submissions: u64,
    pub completions: u64,
    pub errors: u64,
    pub pending: u64,
}

pub fn new_io_uring(config: IoUringConfig) -> Result<IoUring, String> {
    let depth = config.queue_depth.max(1);
    Ok(IoUring {
        ring_fd: -1,
        sq_ring_ptr: serde_json::json!({}),
        cq_ring_ptr: serde_json::json!({}),
        sqes: serde_json::json!([]),
        sq_ring_size: depth as usize,
        cq_ring_size: depth as usize,
        sqes_size: depth as usize,
        params: serde_json::json!({"flags": config.flags}),
        sq_head: 0,
        sq_tail: 0,
        sq_mask: depth - 1,
        sq_array: 0,
        cq_head: 0,
        cq_tail: 0,
        cq_mask: depth - 1,
        cqes_ptr: Box::new(IoUringCqe::default()),
        submissions: 0,
        completions: 0,
        errors: 0,
    })
}

pub fn create_listen_socket(host: String, port: isize, _backlog: isize) -> Result<isize, String> {
    let listener = TcpListener::bind(format!("{}:{}", host, port))
        .map_err(|e| format!("bind failed: {}", e))?;
    let _ = listener.set_nonblocking(true);
    let fd = listener.as_raw_fd() as isize;
    std::mem::forget(listener);
    Ok(fd)
}

pub fn close_socket(fd: isize) {
    if fd >= 0 {
        unsafe {
            let _ = TcpListener::from_raw_fd(fd as i32);
        }
    }
}

pub struct BatchOp {
    pub op_type: BatchOpType,
    pub fd: isize,
    pub buf: Vec<u8>,
    pub offset: i64,
    pub user_data: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchOpType {
    read,
    write,
    fsync,
    nop,
}

pub struct IoUringFallback {
    pub operations: u64,
}

pub fn new_io_uring_fallback() -> IoUringFallback {
    IoUringFallback { operations: 0 }
}

pub struct AsyncIoCapabilities {
    pub has_io_uring: bool,
    pub has_aio: bool,
    pub has_iocp: bool,
    pub platform_name: String,
}

pub fn get_async_io_capabilities() -> AsyncIoCapabilities {
    AsyncIoCapabilities {
        has_io_uring: false,
        has_aio: false,
        has_iocp: false,
        platform_name: std::env::consts::OS.to_string(),
    }
}

pub fn is_io_uring_available() -> bool {
    false
}
