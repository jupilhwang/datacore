// Memory adapter record operations.

use crate::domain::{AppendResult, FetchResult, PartitionInfo, Record};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_append(&mut self, record_count: isize) {
        self.metrics.append_count += 1;
        self.metrics.append_record_count += record_count as i64;
    }
    pub fn inc_append_bytes(&mut self, bytes: i64) {
        self.metrics.append_bytes += bytes;
    }
    pub fn inc_fetch(&mut self) {
        self.metrics.fetch_count += 1;
    }
    pub fn inc_fetch_records(&mut self, count: i64) {
        self.metrics.fetch_record_count += count;
    }
    pub fn append(
        &mut self,
        topic_name: String,
        partition: isize,
        records: Vec<Record>,
        _required_acks: i16,
    ) -> Result<AppendResult, String> {
        let count = records.len() as isize;
        let bytes: i64 = records
            .iter()
            .map(|r| (r.key.len() + r.value.len()) as i64)
            .sum();
        let result = {
            let Some(topic) = self.topics.get_mut(&topic_name) else {
                self.metrics.error_count += 1;
                return Err(format!("topic not found: {}", topic_name));
            };
            if topic.use_mmap {
                let Some(mp) = topic.mmap_partitions.get_mut(partition.max(0) as usize) else {
                    self.metrics.error_count += 1;
                    return Err(format!("partition out of range: {}", partition));
                };
                let mut frames = Vec::new();
                for r in records {
                    let data = encode_record_payload(r);
                    frames.push(crate::infra::storage::plugins::memory::encode_record_frame(
                        data,
                        now_ms(),
                    ));
                }
                let (base_offset, appended) = mp.append(frames)?;
                AppendResult {
                    base_offset,
                    log_append_time: 0,
                    log_start_offset: mp.get_base_offset(),
                    record_count: appended,
                }
            } else {
                let Some(part) = topic.partitions.get_mut(partition.max(0) as usize) else {
                    self.metrics.error_count += 1;
                    return Err(format!("partition out of range: {}", partition));
                };
                let base_offset = part.high_watermark;
                part.records.extend(records);
                part.high_watermark += count as i64;
                AppendResult {
                    base_offset,
                    log_append_time: 0,
                    log_start_offset: part.base_offset,
                    record_count: count,
                }
            }
        };
        self.inc_append(result.record_count);
        self.inc_append_bytes(bytes);
        Ok(result)
    }
    pub fn append_mmap(
        &mut self,
        topic: Box<crate::infra::storage::plugins::memory::TopicStore>,
        partition: isize,
        records: Vec<Record>,
    ) -> Result<AppendResult, String> {
        let topic_name = topic.metadata.name.clone();
        self.append(topic_name, partition, records, -1)
    }
    pub fn fetch(
        &mut self,
        topic_name: String,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<FetchResult, String> {
        let result = {
            let Some(topic) = self.topics.get_mut(&topic_name) else {
                self.metrics.error_count += 1;
                return Err(format!("topic not found: {}", topic_name));
            };
            if topic.use_mmap {
                let Some(mp) = topic.mmap_partitions.get_mut(partition.max(0) as usize) else {
                    self.metrics.error_count += 1;
                    return Err(format!("partition out of range: {}", partition));
                };
                let frames = mp.read(offset, 1000)?;
                let mut records = Vec::new();
                let mut total = 0isize;
                for frame in frames {
                    let payload = decode_record_frame(&frame);
                    let r = decode_record_payload(&payload);
                    let size = (r.key.len() + r.value.len()) as isize;
                    if max_bytes > 0 && !records.is_empty() && total + size > max_bytes {
                        break;
                    }
                    total += size;
                    records.push(r);
                }
                let hwm = mp.get_high_watermark();
                let base = mp.get_base_offset();
                FetchResult {
                    records,
                    first_offset: offset,
                    high_watermark: hwm,
                    last_stable_offset: hwm,
                    log_start_offset: base,
                }
            } else {
                let Some(part) = topic.partitions.get(partition.max(0) as usize) else {
                    self.metrics.error_count += 1;
                    return Err(format!("partition out of range: {}", partition));
                };
                let start_index = (offset - part.base_offset).max(0) as usize;
                let mut records = Vec::new();
                let mut total = 0isize;
                for r in part.records.iter().skip(start_index) {
                    let size = (r.key.len() + r.value.len()) as isize;
                    if max_bytes > 0 && !records.is_empty() && total + size > max_bytes {
                        break;
                    }
                    total += size;
                    records.push(r.clone());
                }
                FetchResult {
                    records,
                    first_offset: part.base_offset + start_index as i64,
                    high_watermark: part.high_watermark,
                    last_stable_offset: part.high_watermark,
                    log_start_offset: part.base_offset,
                }
            }
        };
        self.inc_fetch();
        self.inc_fetch_records(result.records.len() as i64);
        Ok(result)
    }
    pub fn fetch_mmap(
        &mut self,
        topic: Box<crate::infra::storage::plugins::memory::TopicStore>,
        partition: isize,
        offset: i64,
        max_bytes: isize,
    ) -> Result<FetchResult, String> {
        self.fetch(topic.metadata.name.clone(), partition, offset, max_bytes)
    }
    pub fn delete_records(
        &mut self,
        topic_name: String,
        partition: isize,
        before_offset: i64,
    ) -> Result<(), String> {
        let Some(t) = self.topics.get_mut(&topic_name) else {
            self.metrics.error_count += 1;
            return Err(format!("topic not found: {}", topic_name));
        };
        let Some(part) = t.partitions.get_mut(partition.max(0) as usize) else {
            self.metrics.error_count += 1;
            return Err(format!("partition out of range: {}", partition));
        };
        let remove_count =
            ((before_offset - part.base_offset).max(0) as usize).min(part.records.len());
        if remove_count > 0 {
            part.records.drain(0..remove_count);
            part.base_offset += remove_count as i64;
        }
        self.metrics.delete_records_count += 1;
        Ok(())
    }
    pub fn get_partition_info(
        &mut self,
        topic_name: String,
        partition: isize,
    ) -> Result<PartitionInfo, String> {
        let Some(t) = self.topics.get(&topic_name) else {
            self.metrics.error_count += 1;
            return Err(format!("topic not found: {}", topic_name));
        };
        if t.use_mmap {
            let Some(mp) = t.mmap_partitions.get(partition.max(0) as usize) else {
                return Err(format!("partition out of range: {}", partition));
            };
            let earliest = mp.get_base_offset();
            let latest = mp.get_high_watermark();
            return Ok(PartitionInfo {
                topic: topic_name,
                partition,
                earliest_offset: earliest,
                latest_offset: latest,
                high_watermark: latest,
            });
        }
        let Some(part) = t.partitions.get(partition.max(0) as usize) else {
            self.metrics.error_count += 1;
            return Err(format!("partition out of range: {}", partition));
        };
        Ok(PartitionInfo {
            topic: topic_name,
            partition,
            earliest_offset: part.base_offset,
            latest_offset: part.high_watermark,
            high_watermark: part.high_watermark,
        })
    }
}

fn encode_record_payload(r: Record) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&(r.key.len() as i32).to_be_bytes());
    buf.extend_from_slice(&r.key);
    buf.extend_from_slice(&(r.value.len() as i32).to_be_bytes());
    buf.extend_from_slice(&r.value);
    buf.extend_from_slice(&r.timestamp.to_be_bytes());
    buf.extend_from_slice(&(r.headers.len() as i32).to_be_bytes());
    for (k, v) in r.headers {
        buf.extend_from_slice(&(k.len() as i32).to_be_bytes());
        buf.extend_from_slice(k.as_bytes());
        buf.extend_from_slice(&(v.len() as i32).to_be_bytes());
        buf.extend_from_slice(&v);
    }
    buf
}

fn decode_record_payload(data: &[u8]) -> Record {
    let mut pos = 0usize;
    let read_i32 = |pos: &mut usize| -> i32 {
        if *pos + 4 > data.len() {
            return 0;
        }
        let v = i32::from_be_bytes([data[*pos], data[*pos + 1], data[*pos + 2], data[*pos + 3]]);
        *pos += 4;
        v
    };
    let klen = read_i32(&mut pos).max(0) as usize;
    let key = data[pos.min(data.len())..(pos + klen).min(data.len())].to_vec();
    pos += klen;
    let vlen = read_i32(&mut pos).max(0) as usize;
    let value = data[pos.min(data.len())..(pos + vlen).min(data.len())].to_vec();
    pos += vlen;
    let timestamp = if pos + 8 <= data.len() {
        let mut b = [0u8; 8];
        b.copy_from_slice(&data[pos..pos + 8]);
        pos += 8;
        i64::from_be_bytes(b)
    } else {
        0
    };
    let hcount = read_i32(&mut pos).max(0);
    let mut headers = std::collections::HashMap::new();
    for _ in 0..hcount {
        let hk = read_i32(&mut pos).max(0) as usize;
        let k = String::from_utf8_lossy(&data[pos.min(data.len())..(pos + hk).min(data.len())])
            .to_string();
        pos += hk;
        let hv = read_i32(&mut pos).max(0) as usize;
        let v = data[pos.min(data.len())..(pos + hv).min(data.len())].to_vec();
        pos += hv;
        headers.insert(k, v);
    }
    Record {
        key,
        value,
        headers,
        timestamp,
        compression_type: 0,
        is_control_record: false,
        control_type: crate::domain::ControlRecordType::none,
        producer_id: -1,
        producer_epoch: -1,
    }
}

fn decode_record_frame(data: &[u8]) -> Vec<u8> {
    if data.len() < 12 {
        return Vec::new();
    }
    let len = i32::from_be_bytes([data[8], data[9], data[10], data[11]]).max(0) as usize;
    let start = 12usize;
    let end = (start + len).min(data.len());
    data[start..end].to_vec()
}
