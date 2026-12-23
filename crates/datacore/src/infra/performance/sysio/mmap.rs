// Portable mmap-style file region access backed by file reads/writes.

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};

fn read_range(file: &mut std::fs::File, offset: i64, length: isize) -> Result<Vec<u8>, String> {
    if offset > 0 {
        file.seek(SeekFrom::Start(offset as u64))
            .map_err(|e| e.to_string())?;
    }
    let mut data = vec![0u8; length.max(0) as usize];
    let mut read = 0usize;
    while read < data.len() {
        match file.read(&mut data[read..]) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(e) => return Err(e.to_string()),
        }
    }
    data.truncate(read);
    Ok(data)
}

fn write_range(path: &str, offset: i64, data: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    if offset > 0 {
        file.seek(SeekFrom::Start(offset as u64))
            .map_err(|e| e.to_string())?;
    }
    file.write_all(data).map_err(|e| e.to_string())?;
    file.flush().map_err(|e| e.to_string())
}

impl MmapFile {
    pub fn map_region(&mut self, offset: i64, length: isize) -> Result<Box<MmapRegion>, String> {
        if offset < 0 || length < 0 {
            return Err("invalid mmap region".to_string());
        }
        let data = if let Some(file) = self.file.as_mut() {
            read_range(file, offset, length)?
        } else {
            let mut file = if self.read_only {
                std::fs::File::open(&self.path).map_err(|e| e.to_string())?
            } else {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .open(&self.path)
                    .map_err(|e| e.to_string())?
            };
            let data = read_range(&mut file, offset, length)?;
            self.file = Some(file);
            data
        };
        let region = MmapRegion {
            file_path: self.path.clone(),
            offset,
            length: data.len() as isize,
            data: data.clone(),
            is_mapped: true,
            dirty: false,
        };
        self.regions.push(MmapRegion {
            file_path: self.path.clone(),
            offset,
            length: region.length,
            data,
            is_mapped: true,
            dirty: false,
        });
        Ok(Box::new(region))
    }
    pub fn unmap_region(&mut self, mut region: Box<MmapRegion>) -> Result<(), String> {
        if region.dirty && !self.read_only {
            write_range(&region.file_path, region.offset, &region.data)?;
        }
        region.is_mapped = false;
        self.regions
            .retain(|r| !(r.offset == region.offset && r.length == region.length));
        Ok(())
    }
    pub fn sync_region(&mut self, region: Box<MmapRegion>) -> Result<(), String> {
        if !self.read_only {
            write_range(&region.file_path, region.offset, &region.data)?;
        }
        Ok(())
    }
    pub fn sync_all(&mut self) -> Result<(), String> {
        if !self.read_only {
            let regions = self.regions.clone();
            for r in regions {
                write_range(&r.file_path, r.offset, &r.data)?;
            }
        }
        Ok(())
    }
    pub fn file_size(&self) -> i64 {
        self.size
    }
    pub fn extend(&mut self, new_size: i64) -> Result<(), String> {
        if new_size < self.size {
            return Err("cannot shrink mmap file".to_string());
        }
        if let Some(file) = self.file.as_ref() {
            file.set_len(new_size as u64).map_err(|e| e.to_string())?;
        } else {
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .open(&self.path)
                .map_err(|e| e.to_string())?;
            file.set_len(new_size as u64).map_err(|e| e.to_string())?;
        }
        self.size = new_size;
        Ok(())
    }
    pub fn close(&mut self) -> Result<(), String> {
        self.sync_all()?;
        self.regions.clear();
        self.file = None;
        Ok(())
    }
}

impl LogSegmentMmap {
    fn ensure_log_file(&mut self) -> Result<(), String> {
        if self.log_file.is_none() {
            let file = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&self.path)
                .map_err(|e| e.to_string())?;
            let size = file.metadata().map(|m| m.len() as i64).unwrap_or(0);
            self.log_file = Some(MmapFile {
                path: self.path.clone(),
                read_only: false,
                file: Some(file),
                size,
                regions: Vec::new(),
                page_size: 4096,
            });
        }
        Ok(())
    }
    pub fn append(&mut self, data: Vec<u8>) -> Result<i64, String> {
        self.ensure_log_file()?;
        if self.max_size > 0 && self.position + data.len() as i64 > self.max_size {
            return Err("log segment full".to_string());
        }
        write_range(&self.path, self.position, &data)?;
        let offset = self.position;
        self.position += data.len() as i64;
        if let Some(lf) = self.log_file.as_mut() {
            lf.size = lf.size.max(self.position);
        }
        Ok(offset)
    }
    pub fn read(&mut self, offset: i64, length: isize) -> Result<Vec<u8>, String> {
        let mut file = std::fs::File::open(&self.path).map_err(|e| e.to_string())?;
        read_range(&mut file, offset, length)
    }
    pub fn current_position(&self) -> i64 {
        self.position
    }
    pub fn remaining_capacity(&self) -> i64 {
        (self.max_size - self.position).max(0)
    }
    pub fn is_full(&self) -> bool {
        self.max_size > 0 && self.position >= self.max_size
    }
    pub fn flush(&mut self) -> Result<(), String> {
        if let Some(lf) = self.log_file.as_mut() {
            lf.sync_all()?;
        }
        Ok(())
    }
    pub fn close(&mut self) -> Result<(), String> {
        self.flush()?;
        if let Some(lf) = self.log_file.as_mut() {
            lf.close()?;
        }
        self.log_file = None;
        Ok(())
    }
}

impl MmapBenchmark {
    pub fn cleanup(&mut self) {
        let path = format!("{}/mmap_bench.tmp", self.temp_dir.trim_end_matches('/'));
        let _ = std::fs::remove_file(path);
    }
    pub fn benchmark_write(&mut self) -> Result<(i64, i64), String> {
        let path = format!("{}/mmap_bench.tmp", self.temp_dir.trim_end_matches('/'));
        let start = std::time::Instant::now();
        let data = vec![7u8; self.data_size.max(1) as usize];
        for _ in 0..self.iterations.max(1) {
            write_range(&path, 0, &data)?;
        }
        Ok((self.iterations as i64, start.elapsed().as_nanos() as i64))
    }
    pub fn benchmark_read(&mut self) -> Result<(i64, i64), String> {
        let path = format!("{}/mmap_bench.tmp", self.temp_dir.trim_end_matches('/'));
        let start = std::time::Instant::now();
        let mut total = 0i64;
        for _ in 0..self.iterations.max(1) {
            let mut file = std::fs::File::open(&path).map_err(|e| e.to_string())?;
            let data = read_range(&mut file, 0, self.data_size.max(1))?;
            total += data.len() as i64;
        }
        Ok((total, start.elapsed().as_nanos() as i64))
    }
}

#[derive(Clone, Debug)]
pub struct MmapRegion {
    pub file_path: String,
    pub offset: i64,
    pub length: isize,
    pub data: Vec<u8>,
    pub is_mapped: bool,
    pub dirty: bool,
}

pub struct MmapFile {
    pub path: String,
    pub read_only: bool,
    pub file: Option<std::fs::File>,
    pub size: i64,
    pub regions: Vec<MmapRegion>,
    pub page_size: isize,
}

pub struct LogSegmentMmap {
    pub base_offset: i64,
    pub path: String,
    pub log_file: Option<MmapFile>,
    pub index_file: Option<MmapFile>,
    pub position: i64,
    pub max_size: i64,
}

pub struct MmapBenchmark {
    pub iterations: u64,
    pub data_size: isize,
    pub temp_dir: String,
}
