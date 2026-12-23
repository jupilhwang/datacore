// Zero-copy byte slices and slice-based readers.

impl ByteSlice {
    pub fn slice(&self, start: isize, end: isize) -> Result<ByteSlice, String> {
        if start < 0 || end < start || end > self.length {
            return Err("slice out of bounds".to_string());
        }
        Ok(ByteSlice {
            data: self.data.clone(),
            offset: self.offset + start,
            length: end - start,
        })
    }
    pub fn at(&self, index: isize) -> Result<u8, String> {
        if index < 0 || index >= self.length {
            return Err("index out of bounds".to_string());
        }
        let idx = self.offset + index;
        self.data
            .get(idx as usize)
            .copied()
            .ok_or_else(|| "index out of bounds".to_string())
    }
    pub fn to_owned(&self) -> Vec<u8> {
        self.bytes()
    }
    pub fn bytes(&self) -> Vec<u8> {
        let start = self.offset.max(0) as usize;
        let end = (self.offset + self.length).max(0) as usize;
        if start >= self.data.len() {
            return Vec::new();
        }
        self.data[start..end.min(self.data.len())].to_vec()
    }
    pub fn len(&self) -> isize {
        self.length
    }
    pub fn is_empty(&self) -> bool {
        self.length == 0
    }
}

impl RecordView {
    pub fn key(&self) -> Result<ByteSlice, String> {
        self.raw_data
            .slice(self.key_offset, self.key_offset + self.key_length)
    }
    pub fn value(&self) -> Result<ByteSlice, String> {
        self.raw_data
            .slice(self.value_offset, self.value_offset + self.value_length)
    }
    pub fn key_bytes(&self) -> Vec<u8> {
        self.key().map(|s| s.bytes()).unwrap_or_default()
    }
    pub fn value_bytes(&self) -> Vec<u8> {
        self.value().map(|s| s.bytes()).unwrap_or_default()
    }
}

impl SliceReader {
    fn take_slice(&mut self, n: isize) -> Result<ByteSlice, String> {
        if n < 0 || self.position + n > self.slice.length {
            return Err("unexpected end of slice".to_string());
        }
        let start = self.position;
        self.position += n;
        self.slice.slice(start, start + n)
    }
    pub fn remaining(&self) -> isize {
        (self.slice.length - self.position).max(0)
    }
    pub fn has_remaining(&self) -> bool {
        self.remaining() > 0
    }
    pub fn read_u8(&mut self) -> Result<u8, String> {
        let s = self.take_slice(1)?;
        s.at(0)
    }
    pub fn read_i16_be(&mut self) -> Result<i16, String> {
        let b = self.read_bytes(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }
    pub fn read_i32_be(&mut self) -> Result<i32, String> {
        let b = self.read_bytes(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub fn read_i64_be(&mut self) -> Result<i64, String> {
        let b = self.read_bytes(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub fn read_slice(&mut self, n: isize) -> Result<ByteSlice, String> {
        self.take_slice(n)
    }
    pub fn read_bytes(&mut self, n: isize) -> Result<Vec<u8>, String> {
        Ok(self.take_slice(n)?.bytes())
    }
    pub fn skip(&mut self, n: isize) -> Result<(), String> {
        if n < 0 || self.position + n > self.slice.length {
            return Err("unexpected end of slice".to_string());
        }
        self.position += n;
        Ok(())
    }
    pub fn reset(&mut self) {
        self.position = 0;
    }
    pub fn seek(&mut self, pos: isize) -> Result<(), String> {
        if pos < 0 || pos > self.slice.length {
            return Err("seek out of bounds".to_string());
        }
        self.position = pos;
        Ok(())
    }
}

impl BatchSliceIterator {
    pub fn count(&self) -> isize {
        self.record_count
    }
    pub fn has_next(&self) -> bool {
        self.current < self.record_count
    }
}

impl SlicePool {
    pub fn acquire(&mut self, data: Vec<u8>) -> ByteSlice {
        if let Some(mut s) = self.pool.pop() {
            self.reused += 1;
            s.data = data;
            s.offset = 0;
            s.length = s.data.len() as isize;
            return s;
        }
        self.created += 1;
        let length = data.len() as isize;
        ByteSlice {
            data,
            offset: 0,
            length,
        }
    }
    pub fn release(&mut self, slice: ByteSlice) {
        if (self.pool.len() as isize) < self.pool_size {
            self.pool.push(slice);
        }
    }
    pub fn stats(&self) -> (u64, u64, isize) {
        (self.created, self.reused, self.pool.len() as isize)
    }
}

impl SliceBenchmark {
    pub fn run_comparison(&self) -> (i64, i64) {
        let start = std::time::Instant::now();
        let mut sum: i64 = 0;
        for _ in 0..self.iterations.max(1) {
            let data = vec![1u8; self.data_size.max(1) as usize];
            let s = ByteSlice {
                length: data.len() as isize,
                data,
                offset: 0,
            };
            sum += s.bytes().len() as i64;
        }
        (sum, start.elapsed().as_nanos() as i64)
    }
}

#[derive(Clone, Debug)]
pub struct ByteSlice {
    pub data: Vec<u8>,
    pub offset: isize,
    pub length: isize,
}

pub struct RecordView {
    pub raw_data: ByteSlice,
    pub key_offset: isize,
    pub key_length: isize,
    pub value_offset: isize,
    pub value_length: isize,
    pub timestamp: i64,
    pub offset: i64,
}

pub struct SliceReader {
    pub slice: ByteSlice,
    pub position: isize,
}

pub struct BatchSliceIterator {
    pub reader: SliceReader,
    pub record_count: isize,
    pub current: isize,
}

pub struct SlicePool {
    pub pool: Vec<ByteSlice>,
    pub pool_size: isize,
    pub created: u64,
    pub reused: u64,
}

pub fn parse_i32_be(data: Vec<u8>, offset: isize) -> isize {
    let i = offset.max(0) as usize;
    if i + 4 > data.len() {
        return 0;
    }
    i32::from_be_bytes([data[i], data[i + 1], data[i + 2], data[i + 3]]) as isize
}

pub fn parse_i64_be(data: Vec<u8>, offset: isize) -> i64 {
    let i = offset.max(0) as usize;
    if i + 8 > data.len() {
        return 0;
    }
    i64::from_be_bytes([
        data[i],
        data[i + 1],
        data[i + 2],
        data[i + 3],
        data[i + 4],
        data[i + 5],
        data[i + 6],
        data[i + 7],
    ])
}

pub struct SliceBenchmark {
    pub iterations: u64,
    pub data_size: isize,
}
