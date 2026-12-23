// Memory-mapped partition store using LogSegmentMmap segments.

use crate::infra::performance::sysio::LogSegmentMmap;

impl MmapPartitionStore {
    pub fn load_existing_segments(&mut self) -> Result<(), String> {
        let dir = format!(
            "{}/{}-{}",
            self.base_dir.trim_end_matches('/'),
            self.topic_name,
            self.partition
        );
        let _ = std::fs::create_dir_all(&dir);
        let mut paths: Vec<std::path::PathBuf> = std::fs::read_dir(&dir)
            .map(|rd| {
                rd.filter_map(|e| e.ok())
                    .map(|e| e.path())
                    .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("log"))
                    .collect()
            })
            .unwrap_or_default();
        paths.sort();
        let mut max_offset = self.high_watermark;
        for path in paths {
            let size = std::fs::metadata(&path)
                .map(|m| m.len() as i64)
                .unwrap_or(0);
            let seg = Box::new(LogSegmentMmap {
                base_offset: self.high_watermark,
                path: path.to_string_lossy().to_string(),
                log_file: None,
                index_file: None,
                position: size,
                max_size: self.segment_size,
            });
            self.segments.push(seg);
            max_offset = self.high_watermark;
        }
        if let Some(last) = self.segments.last() {
            self.high_watermark = max_offset;
            let _ = last;
        }
        Ok(())
    }
    pub fn create_new_segment(&mut self) -> Result<(), String> {
        let dir = format!(
            "{}/{}-{}",
            self.base_dir.trim_end_matches('/'),
            self.topic_name,
            self.partition
        );
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let idx = self.segments.len();
        let path = format!("{}/segment-{}.log", dir, idx);
        let seg = Box::new(LogSegmentMmap {
            base_offset: self.high_watermark,
            path,
            log_file: None,
            index_file: None,
            position: 0,
            max_size: self.segment_size,
        });
        self.segments.push(seg);
        self.active_segment = self.segments.pop();
        Ok(())
    }
    pub fn append(&mut self, records: Vec<Vec<u8>>) -> Result<(i64, isize), String> {
        if self.active_segment.is_none() {
            self.create_new_segment()?;
        }
        let base_offset = self.high_watermark;
        let mut appended = 0isize;
        for frame in records {
            let need_new = self
                .active_segment
                .as_ref()
                .map(|s| s.is_full())
                .unwrap_or(true);
            if need_new {
                if let Some(mut old) = self.active_segment.take() {
                    if self.sync_on_write {
                        old.flush()?;
                    }
                    self.segments.push(old);
                }
                self.create_new_segment()?;
            }
            if let Some(seg) = self.active_segment.as_mut() {
                seg.append(frame)?;
                appended += 1;
                let offset = self.high_watermark;
                self.high_watermark += 1;
                let seg_idx = self.segments.len() as isize;
                let pos = seg.position;
                self.maybe_add_index_entry(offset, seg_idx, pos);
            }
        }
        if self.sync_on_write {
            if let Some(seg) = self.active_segment.as_mut() {
                seg.flush()?;
            }
        }
        Ok((base_offset, appended))
    }
    pub fn read(&mut self, offset: i64, max_records: isize) -> Result<Vec<Vec<u8>>, String> {
        if max_records <= 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        let base = self.get_base_offset();
        let mut current = base;
        let mut all: Vec<Box<LogSegmentMmap>> = Vec::new();
        if let Some(active) = self.active_segment.take() {
            all.push(active);
        }
        let mut segments = std::mem::take(&mut self.segments);
        segments.append(&mut all);
        for seg in segments.iter_mut() {
            let size = std::fs::metadata(&seg.path)
                .map(|m| m.len() as i64)
                .unwrap_or(0);
            let mut pos = 0i64;
            while pos + 12 <= size && out.len() < max_records as usize {
                let header = seg.read(pos, 12)?;
                if header.len() < 12 {
                    break;
                }
                let len = i32::from_be_bytes([header[8], header[9], header[10], header[11]]).max(0)
                    as i64;
                if pos + 12 + len > size {
                    break;
                }
                let frame = seg.read(pos, (12 + len) as isize)?;
                if current >= offset {
                    out.push(frame);
                }
                current += 1;
                pos += 12 + len;
            }
        }
        self.segments = segments;
        if let Some(active) = self.active_segment.take() {
            self.segments.push(active);
        }
        Ok(out)
    }
    pub fn find_position(&self, offset: i64) -> (isize, i64) {
        let mut seg_idx = 0isize;
        let mut pos = 0i64;
        for entry in &self.index.entries {
            if entry.offset <= offset {
                seg_idx = entry.segment_idx;
                pos = entry.position;
            } else {
                break;
            }
        }
        (seg_idx, pos)
    }
    pub fn maybe_add_index_entry(&mut self, offset: i64, segment_idx: isize, position: i64) {
        if self.index.entries.is_empty()
            || offset - self.index.last_indexed >= self.index.interval as i64
        {
            self.index.entries.push(OffsetIndexEntry {
                offset,
                segment_idx,
                position,
                timestamp_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0),
            });
            self.index.last_indexed = offset;
        }
    }
    pub fn get_base_offset(&self) -> i64 {
        self.base_offset
    }
    pub fn get_high_watermark(&self) -> i64 {
        self.high_watermark
    }
    pub fn flush(&mut self) -> Result<(), String> {
        if let Some(seg) = self.active_segment.as_mut() {
            seg.flush()?;
        }
        for seg in self.segments.iter_mut() {
            seg.flush()?;
        }
        Ok(())
    }
    pub fn close(&mut self) -> Result<(), String> {
        self.flush()?;
        if let Some(mut seg) = self.active_segment.take() {
            seg.close()?;
        }
        for seg in self.segments.iter_mut() {
            seg.close()?;
        }
        Ok(())
    }
    pub fn get_stats(&self) -> MmapPartitionStats {
        let total_bytes = self.segments.iter().map(|s| s.position).sum::<i64>()
            + self
                .active_segment
                .as_ref()
                .map(|s| s.position)
                .unwrap_or(0);
        MmapPartitionStats {
            segment_count: self.segments.len() as isize
                + if self.active_segment.is_some() { 1 } else { 0 },
            total_bytes,
            base_offset: self.base_offset,
            high_watermark: self.high_watermark,
            index_entries: self.index.entries.len() as isize,
        }
    }
}

pub struct MmapPartitionStore {
    pub topic_name: String,
    pub partition: isize,
    pub base_dir: String,
    pub segments: Vec<Box<LogSegmentMmap>>,
    pub active_segment: Option<Box<LogSegmentMmap>>,
    pub base_offset: i64,
    pub high_watermark: i64,
    pub segment_size: i64,
    pub sync_on_write: bool,
    pub index: MmapOffsetIndex,
}

pub struct MmapOffsetIndex {
    pub entries: Vec<OffsetIndexEntry>,
    pub interval: isize,
    pub last_indexed: i64,
}

pub struct OffsetIndexEntry {
    pub offset: i64,
    pub segment_idx: isize,
    pub position: i64,
    pub timestamp_ms: i64,
}

pub struct MmapPartitionConfig {
    pub topic_name: String,
    pub partition: isize,
    pub base_dir: String,
    pub segment_size: i64,
    pub sync_on_write: bool,
}

pub fn new_mmap_partition(config: MmapPartitionConfig) -> Result<Box<MmapPartitionStore>, String> {
    let mut store = MmapPartitionStore {
        topic_name: config.topic_name,
        partition: config.partition,
        base_dir: config.base_dir,
        segments: Vec::new(),
        active_segment: None,
        base_offset: 0,
        high_watermark: 0,
        segment_size: if config.segment_size > 0 {
            config.segment_size
        } else {
            1024 * 1024
        },
        sync_on_write: config.sync_on_write,
        index: MmapOffsetIndex {
            entries: Vec::new(),
            interval: 100,
            last_indexed: -1,
        },
    };
    store.load_existing_segments()?;
    Ok(Box::new(store))
}

pub fn encode_record_frame(data: Vec<u8>, timestamp_ms: i64) -> Vec<u8> {
    let mut buf = Vec::with_capacity(12 + data.len());
    buf.extend_from_slice(&timestamp_ms.to_be_bytes());
    buf.extend_from_slice(&(data.len() as i32).to_be_bytes());
    buf.extend_from_slice(&data);
    buf
}

pub struct MmapPartitionStats {
    pub segment_count: isize,
    pub total_bytes: i64,
    pub base_offset: i64,
    pub high_watermark: i64,
    pub index_entries: isize,
}
