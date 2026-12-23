// Size-classed pooled writer implementation.

use crate::infra::performance::core::{get_size_class, size_class_bytes, PoolConfig, SizeClass};

impl WriterPool {
    pub fn prewarm(&mut self) {
        let counts = [
            (SizeClass::tiny, self.config.prewarm_tiny),
            (SizeClass::small, self.config.prewarm_small),
            (SizeClass::medium, self.config.prewarm_medium),
            (SizeClass::large, self.config.prewarm_large),
        ];
        for (sc, count) in counts {
            for _ in 0..count.max(0) {
                let w = Self::new_writer(sc);
                self.push_writer(w);
            }
        }
    }
    fn new_writer(sc: SizeClass) -> Box<PooledWriter> {
        let cap = size_class_bytes(sc);
        Box::new(PooledWriter {
            data: Vec::with_capacity(cap.max(0) as usize),
            len: 0,
            cap,
            size_class: sc,
        })
    }
    fn push_writer(&mut self, w: Box<PooledWriter>) {
        let sc = w.size_class;
        let max = self.max_for_class(sc);
        let pool = match sc {
            SizeClass::tiny => &mut self.tiny_pool,
            SizeClass::small => &mut self.small_pool,
            SizeClass::medium => &mut self.medium_pool,
            SizeClass::large => &mut self.large_pool,
            SizeClass::huge => &mut self.huge_pool,
        };
        if pool.len() < max.max(0) as usize {
            pool.push(w);
        }
    }
    pub fn allocate_writer(&mut self, sc: SizeClass) -> Box<PooledWriter> {
        let cap = size_class_bytes(sc);
        self.stats.allocations += 1;
        Self::new_writer(sc)
    }
    pub fn get(&mut self, min_size: isize) -> Box<PooledWriter> {
        let sc = get_size_class(min_size);
        let popped = match sc {
            SizeClass::tiny => self.tiny_pool.pop(),
            SizeClass::small => self.small_pool.pop(),
            SizeClass::medium => self.medium_pool.pop(),
            SizeClass::large => self.large_pool.pop(),
            SizeClass::huge => self.huge_pool.pop(),
        };
        if let Some(mut w) = popped {
            w.reset();
            self.stats.hits += 1;
            self.stats.bytes_saved += w.cap.max(0) as u64;
            w
        } else {
            self.stats.misses += 1;
            self.allocate_writer(sc)
        }
    }
    pub fn get_guard(&mut self, min_size: isize) -> WriterGuard {
        let writer = self.get(min_size);
        let pool = new_writer_pool(self.config.clone());
        WriterGuard {
            pool,
            writer,
            active: true,
        }
    }
    pub fn return_writer(&mut self, mut writer: PooledWriter) {
        writer.reset();
        self.stats.returns += 1;
        let sc = writer.size_class;
        let max = self.max_for_class(sc);
        let pool = match sc {
            SizeClass::tiny => &mut self.tiny_pool,
            SizeClass::small => &mut self.small_pool,
            SizeClass::medium => &mut self.medium_pool,
            SizeClass::large => &mut self.large_pool,
            SizeClass::huge => &mut self.huge_pool,
        };
        if pool.len() < max.max(0) as usize {
            pool.push(Box::new(writer));
        } else {
            self.stats.discards += 1;
        }
    }
    pub fn count_by_class(&self, sc: SizeClass) -> isize {
        match sc {
            SizeClass::tiny => self.tiny_pool.len() as isize,
            SizeClass::small => self.small_pool.len() as isize,
            SizeClass::medium => self.medium_pool.len() as isize,
            SizeClass::large => self.large_pool.len() as isize,
            SizeClass::huge => self.huge_pool.len() as isize,
        }
    }
    pub fn max_for_class(&self, sc: SizeClass) -> isize {
        match sc {
            SizeClass::tiny => self.config.max_tiny,
            SizeClass::small => self.config.max_small,
            SizeClass::medium => self.config.max_medium,
            SizeClass::large => self.config.max_large,
            SizeClass::huge => self.config.max_huge,
        }
    }
    pub fn get_stats(&mut self) -> WriterPoolStats {
        self.stats.clone()
    }
    pub fn shutdown(&mut self) {
        self.is_running = false;
        self.tiny_pool.clear();
        self.small_pool.clear();
        self.medium_pool.clear();
        self.large_pool.clear();
        self.huge_pool.clear();
    }
}

impl PooledWriter {
    pub fn reset(&mut self) {
        self.data.clear();
        self.len = 0;
    }
    pub fn write(&mut self, data: Vec<u8>) -> isize {
        let remaining = self.remaining().max(0) as usize;
        let n = data.len().min(remaining);
        if n > 0 {
            self.data.extend_from_slice(&data[..n]);
            self.len += n as isize;
        }
        n as isize
    }
    pub fn write_byte(&mut self, byte: u8) -> bool {
        if self.remaining() <= 0 {
            return false;
        }
        self.data.push(byte);
        self.len += 1;
        true
    }
    pub fn write_i16_be(&mut self, val: i16) -> bool {
        self.write(val.to_be_bytes().to_vec()) == 2
    }
    pub fn write_i32_be(&mut self, val: i32) -> bool {
        self.write(val.to_be_bytes().to_vec()) == 4
    }
    pub fn write_i64_be(&mut self, val: i64) -> bool {
        self.write(val.to_be_bytes().to_vec()) == 8
    }
    pub fn bytes(&self) -> Vec<u8> {
        let n = self.len.max(0) as usize;
        self.data[..n.min(self.data.len())].to_vec()
    }
    pub fn remaining(&self) -> isize {
        self.cap - self.len
    }
}

impl WriterGuard {
    pub fn release(&mut self) {
        if !self.active {
            return;
        }
        self.active = false;
        let w = std::mem::replace(
            &mut self.writer,
            Box::new(PooledWriter {
                data: Vec::new(),
                len: 0,
                cap: 0,
                size_class: SizeClass::tiny,
            }),
        );
        self.pool.return_writer(*w);
    }
    pub fn get_writer(&self) -> Box<PooledWriter> {
        Box::new(PooledWriter {
            data: self.writer.data.clone(),
            len: self.writer.len,
            cap: self.writer.cap,
            size_class: self.writer.size_class,
        })
    }
}

pub struct WriterPool {
    pub config: PoolConfig,
    pub tiny_pool: Vec<Box<PooledWriter>>,
    pub small_pool: Vec<Box<PooledWriter>>,
    pub medium_pool: Vec<Box<PooledWriter>>,
    pub large_pool: Vec<Box<PooledWriter>>,
    pub huge_pool: Vec<Box<PooledWriter>>,
    pub stats: WriterPoolStats,
    pub lock: std::sync::Mutex<()>,
    pub is_running: bool,
}

pub struct PooledWriter {
    pub data: Vec<u8>,
    pub len: isize,
    pub cap: isize,
    pub size_class: SizeClass,
}

#[derive(Clone, Debug, Default)]
pub struct WriterPoolStats {
    pub hits: u64,
    pub misses: u64,
    pub allocations: u64,
    pub returns: u64,
    pub discards: u64,
    pub bytes_saved: u64,
}

pub struct WriterGuard {
    pub pool: Box<WriterPool>,
    pub writer: Box<PooledWriter>,
    pub active: bool,
}

pub struct GlobalWriterPoolHolder {
    pub instance: Box<WriterPool>,
    pub is_init: bool,
    pub lock: std::sync::Mutex<()>,
}

pub const g_writer_pool_holder: &'static str = "";

pub fn init_global_writer_pool(config: PoolConfig) {
    let mut pool = new_writer_pool(config);
    pool.prewarm();
}

pub fn get_global_writer_pool() -> Box<WriterPool> {
    new_writer_pool(PoolConfig {
        max_tiny: 64,
        max_small: 32,
        max_medium: 16,
        max_large: 8,
        max_huge: 4,
        prewarm_tiny: 0,
        prewarm_small: 0,
        prewarm_medium: 0,
        prewarm_large: 0,
    })
}

pub fn new_writer_pool(config: PoolConfig) -> Box<WriterPool> {
    Box::new(WriterPool {
        config,
        tiny_pool: Vec::new(),
        small_pool: Vec::new(),
        medium_pool: Vec::new(),
        large_pool: Vec::new(),
        huge_pool: Vec::new(),
        stats: WriterPoolStats::default(),
        lock: std::sync::Mutex::new(()),
        is_running: true,
    })
}

pub fn pooled_writer(min_size: isize) -> Box<PooledWriter> {
    let sc = get_size_class(min_size);
    let cap = size_class_bytes(sc);
    Box::new(PooledWriter {
        data: Vec::with_capacity(cap.max(0) as usize),
        len: 0,
        cap,
        size_class: sc,
    })
}

pub fn release_writer(mut writer: PooledWriter) {
    writer.reset();
}

pub fn get_writer_stats() -> WriterPoolStats {
    WriterPoolStats::default()
}

pub fn reset_writer_pool_stats() {}
