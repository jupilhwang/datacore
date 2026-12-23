// Size-classed buffer pool.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeClass {
    tiny,
    small,
    medium,
    large,
    huge,
}

impl Buffer {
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
    pub fn reset(&mut self) {
        self.data.clear();
        self.len = 0;
    }
    pub fn remaining(&self) -> isize {
        self.cap - self.len
    }
}

impl PoolStats {
    pub fn total_hits(&self) -> u64 {
        self.hits_tiny + self.hits_small + self.hits_medium + self.hits_large + self.hits_huge
    }
    pub fn total_misses(&self) -> u64 {
        self.misses_tiny
            + self.misses_small
            + self.misses_medium
            + self.misses_large
            + self.misses_huge
    }
    pub fn hit_rate(&self) -> f64 {
        let total = self.total_hits() + self.total_misses();
        if total == 0 {
            0.0
        } else {
            self.total_hits() as f64 / total as f64
        }
    }
}

impl BufferPool {
    pub fn prewarm(&mut self) {
        let counts = [
            (SizeClass::tiny, self.config.prewarm_tiny),
            (SizeClass::small, self.config.prewarm_small),
            (SizeClass::medium, self.config.prewarm_medium),
            (SizeClass::large, self.config.prewarm_large),
        ];
        for (sc, count) in counts {
            for _ in 0..count.max(0) {
                let buf = Self::new_buffer(sc);
                self.push_to_pool(buf);
            }
        }
    }
    fn new_buffer(sc: SizeClass) -> Box<Buffer> {
        let cap = size_class_bytes(sc);
        Box::new(Buffer {
            data: Vec::with_capacity(cap.max(0) as usize),
            len: 0,
            cap,
            size_class: sc,
        })
    }
    fn push_to_pool(&mut self, buf: Box<Buffer>) {
        let sc = buf.size_class;
        let max = self.max_for_class(sc);
        let pool = match sc {
            SizeClass::tiny => &mut self.tiny_pool,
            SizeClass::small => &mut self.small_pool,
            SizeClass::medium => &mut self.medium_pool,
            SizeClass::large => &mut self.large_pool,
            SizeClass::huge => &mut self.huge_pool,
        };
        if pool.len() < max.max(0) as usize {
            pool.push(buf);
        }
    }
    fn max_for_class(&self, sc: SizeClass) -> isize {
        match sc {
            SizeClass::tiny => self.config.max_tiny,
            SizeClass::small => self.config.max_small,
            SizeClass::medium => self.config.max_medium,
            SizeClass::large => self.config.max_large,
            SizeClass::huge => self.config.max_huge,
        }
    }
    pub fn allocate_buffer(&mut self, sc: SizeClass) -> Box<Buffer> {
        let cap = size_class_bytes(sc);
        self.stats.bytes_allocated += cap.max(0) as u64;
        Self::new_buffer(sc)
    }
    pub fn get(&mut self, min_size: isize) -> Box<Buffer> {
        self.get_by_class(get_size_class(min_size))
    }
    pub fn get_by_class(&mut self, sc: SizeClass) -> Box<Buffer> {
        let popped = match sc {
            SizeClass::tiny => self.tiny_pool.pop(),
            SizeClass::small => self.small_pool.pop(),
            SizeClass::medium => self.medium_pool.pop(),
            SizeClass::large => self.large_pool.pop(),
            SizeClass::huge => self.huge_pool.pop(),
        };
        if let Some(mut buf) = popped {
            buf.reset();
            self.stats.bytes_reused += buf.cap.max(0) as u64;
            match sc {
                SizeClass::tiny => self.stats.hits_tiny += 1,
                SizeClass::small => self.stats.hits_small += 1,
                SizeClass::medium => self.stats.hits_medium += 1,
                SizeClass::large => self.stats.hits_large += 1,
                SizeClass::huge => self.stats.hits_huge += 1,
            }
            buf
        } else {
            match sc {
                SizeClass::tiny => self.stats.misses_tiny += 1,
                SizeClass::small => self.stats.misses_small += 1,
                SizeClass::medium => self.stats.misses_medium += 1,
                SizeClass::large => self.stats.misses_large += 1,
                SizeClass::huge => self.stats.misses_huge += 1,
            }
            self.allocate_buffer(sc)
        }
    }
    pub fn put(&mut self, mut buf: Box<Buffer>) {
        buf.reset();
        self.push_to_pool(buf);
    }
    pub fn get_stats(&mut self) -> PoolStats {
        self.stats.pool_size_tiny = self.tiny_pool.len() as isize;
        self.stats.pool_size_small = self.small_pool.len() as isize;
        self.stats.pool_size_medium = self.medium_pool.len() as isize;
        self.stats.pool_size_large = self.large_pool.len() as isize;
        self.stats.pool_size_huge = self.huge_pool.len() as isize;
        self.stats.clone()
    }
}

pub struct Buffer {
    pub data: Vec<u8>,
    pub len: isize,
    pub cap: isize,
    pub size_class: SizeClass,
}

pub fn size_class_bytes(sc: SizeClass) -> isize {
    match sc {
        SizeClass::tiny => 256,
        SizeClass::small => 1024,
        SizeClass::medium => 4096,
        SizeClass::large => 16384,
        SizeClass::huge => 65536,
    }
}

pub fn get_size_class(size: isize) -> SizeClass {
    if size <= 256 {
        SizeClass::tiny
    } else if size <= 1024 {
        SizeClass::small
    } else if size <= 4096 {
        SizeClass::medium
    } else if size <= 16384 {
        SizeClass::large
    } else {
        SizeClass::huge
    }
}

#[derive(Clone, Debug)]
pub struct PoolConfig {
    pub max_tiny: isize,
    pub max_small: isize,
    pub max_medium: isize,
    pub max_large: isize,
    pub max_huge: isize,
    pub prewarm_tiny: isize,
    pub prewarm_small: isize,
    pub prewarm_medium: isize,
    pub prewarm_large: isize,
}

#[derive(Clone, Debug, Default)]
pub struct PoolStats {
    pub hits_tiny: u64,
    pub hits_small: u64,
    pub hits_medium: u64,
    pub hits_large: u64,
    pub hits_huge: u64,
    pub misses_tiny: u64,
    pub misses_small: u64,
    pub misses_medium: u64,
    pub misses_large: u64,
    pub misses_huge: u64,
    pub pool_size_tiny: isize,
    pub pool_size_small: isize,
    pub pool_size_medium: isize,
    pub pool_size_large: isize,
    pub pool_size_huge: isize,
    pub bytes_allocated: u64,
    pub bytes_reused: u64,
}

pub struct BufferPool {
    pub tiny_pool: Vec<Box<Buffer>>,
    pub small_pool: Vec<Box<Buffer>>,
    pub medium_pool: Vec<Box<Buffer>>,
    pub large_pool: Vec<Box<Buffer>>,
    pub huge_pool: Vec<Box<Buffer>>,
    pub config: PoolConfig,
    pub stats: PoolStats,
    pub lock: std::sync::Mutex<()>,
}

pub fn new_buffer_pool(config: PoolConfig) -> Box<BufferPool> {
    Box::new(BufferPool {
        tiny_pool: Vec::new(),
        small_pool: Vec::new(),
        medium_pool: Vec::new(),
        large_pool: Vec::new(),
        huge_pool: Vec::new(),
        config,
        stats: PoolStats::default(),
        lock: std::sync::Mutex::new(()),
    })
}

pub fn new_default_pool() -> Box<BufferPool> {
    new_buffer_pool(PoolConfig {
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
