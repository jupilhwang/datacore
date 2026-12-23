// Partition index structures and cache helpers.

impl LogSegment {
    pub fn find_byte_range(&self, target_offset: i64, max_bytes: isize) -> (i64, i64) {
        let idx = binary_search_record_index(self.record_index.clone(), target_offset);
        let start = if idx >= 0 && (idx as usize) < self.record_index.len() {
            self.record_index[idx as usize].byte_position
        } else {
            0
        };
        let end = if max_bytes <= 0 {
            self.size_bytes
        } else {
            (start + max_bytes as i64).min(self.size_bytes)
        };
        (start, end)
    }
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    pub fn get_cached_index_if_valid(&mut self, key: String) -> (PartitionIndex, String, bool) {
        let now = now_ms_pi();
        let ttl = self.config.index_cache_ttl_ms as i64;
        let hit = self.cache.topic_index_cache.get(&key).and_then(|cached| {
            if ttl <= 0 || now - cached.cached_at <= ttl {
                Some((cached.index.clone(), cached.etag.clone()))
            } else {
                None
            }
        });
        if let Some((index, etag)) = hit {
            self.cache_hit_count_inc();
            return (index, etag, true);
        }
        self.cache_miss_count_inc();
        (PartitionIndex::empty("", 0), String::new(), false)
    }

    pub fn refresh_stale_cache(
        &mut self,
        key: String,
        stale_index: PartitionIndex,
        etag: String,
    ) -> PartitionIndex {
        let index = match self.get_object(key.clone(), 0, -1) {
            Ok((data, new_etag)) => {
                let merged = merge_s3_index_with_cache_pub(
                    stale_index.clone(),
                    decode_partition_index(&data),
                );
                let _ = new_etag;
                merged
            }
            Err(_) => stale_index,
        };
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index: index.clone(),
                etag,
                cached_at: now_ms_pi(),
            },
        );
        index
    }

    pub fn create_empty_partition_index(
        &mut self,
        key: String,
        topic: String,
        partition: isize,
    ) -> PartitionIndex {
        let index = PartitionIndex::empty(&topic, partition);
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index: index.clone(),
                etag: String::new(),
                cached_at: now_ms_pi(),
            },
        );
        index
    }

    pub fn merge_s3_index_with_cache(
        &mut self,
        key: String,
        s3_index: PartitionIndex,
        etag: String,
    ) -> PartitionIndex {
        let cached = self
            .cache
            .topic_index_cache
            .get(&key)
            .map(|c| c.index.clone());
        let merged = match cached {
            Some(c) => merge_s3_index_with_cache_pub(c, s3_index),
            None => s3_index,
        };
        self.cache.topic_index_cache.insert(
            key,
            CachedPartitionIndex {
                index: merged.clone(),
                etag,
                cached_at: now_ms_pi(),
            },
        );
        merged
    }

    pub fn get_partition_index(
        &mut self,
        topic: String,
        partition: isize,
    ) -> Result<PartitionIndex, String> {
        let key = self.partition_index_key(topic.clone(), partition);
        if let Some(cached) = self.cache.topic_index_cache.get(&key) {
            return Ok(cached.index.clone());
        }
        match self.get_object(key.clone(), 0, -1) {
            Ok((data, etag)) => {
                let index = decode_partition_index(&data);
                self.cache.topic_index_cache.insert(
                    key,
                    CachedPartitionIndex {
                        index: index.clone(),
                        etag,
                        cached_at: now_ms_pi(),
                    },
                );
                Ok(index)
            }
            Err(_) => Ok(PartitionIndex::empty(&topic, partition)),
        }
    }
}

fn now_ms_pi() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::infra::storage::plugins::s3::S3StorageAdapter {
    fn cache_hit_count_inc(&mut self) {
        self.metrics_collector.data.cache_hit_count += 1;
    }
    fn cache_miss_count_inc(&mut self) {
        self.metrics_collector.data.cache_miss_count += 1;
    }
}

impl PartitionIndex {
    pub fn empty(topic: &str, partition: isize) -> PartitionIndex {
        PartitionIndex {
            topic: topic.to_string(),
            partition,
            earliest_offset: 0,
            high_watermark: 0,
            log_segments: Vec::new(),
        }
    }
}

fn merge_s3_index_with_cache_pub(cached: PartitionIndex, s3: PartitionIndex) -> PartitionIndex {
    let mut out = s3;
    if out.topic.is_empty() {
        out.topic = cached.topic;
    }
    out.high_watermark = out.high_watermark.max(cached.high_watermark);
    let mut keys: Vec<String> = out.log_segments.iter().map(|s| s.key.clone()).collect();
    for seg in cached.log_segments {
        if !keys.contains(&seg.key) {
            keys.push(seg.key.clone());
            out.log_segments.push(seg);
        }
    }
    out.log_segments.sort_by_key(|s| s.start_offset);
    out
}

pub fn encode_partition_index(index: &PartitionIndex) -> Vec<u8> {
    let v = serde_json::json!({
        "topic": index.topic,
        "partition": index.partition,
        "earliest_offset": index.earliest_offset,
        "high_watermark": index.high_watermark,
        "log_segments": index.log_segments.iter().map(|s| serde_json::json!({
            "start_offset": s.start_offset,
            "end_offset": s.end_offset,
            "key": s.key,
            "size_bytes": s.size_bytes,
            "created_at": s.created_at,
            "record_index": s.record_index.iter().map(|r| serde_json::json!({"offset": r.offset, "byte_position": r.byte_position})).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
    });
    v.to_string().into_bytes()
}

pub fn decode_partition_index(data: &[u8]) -> PartitionIndex {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(data) else {
        return PartitionIndex::empty("", 0);
    };
    let segments = v
        .get("log_segments")
        .and_then(|x| x.as_array())
        .map(|a| {
            a.iter()
                .map(|s| LogSegment {
                    start_offset: s.get("start_offset").and_then(|x| x.as_i64()).unwrap_or(0),
                    end_offset: s.get("end_offset").and_then(|x| x.as_i64()).unwrap_or(0),
                    key: s
                        .get("key")
                        .and_then(|x| x.as_str())
                        .unwrap_or("")
                        .to_string(),
                    size_bytes: s.get("size_bytes").and_then(|x| x.as_i64()).unwrap_or(0),
                    created_at: s.get("created_at").and_then(|x| x.as_i64()).unwrap_or(0),
                    record_index: s
                        .get("record_index")
                        .and_then(|x| x.as_array())
                        .map(|a| {
                            a.iter()
                                .map(|r| RecordIndex {
                                    offset: r.get("offset").and_then(|x| x.as_i64()).unwrap_or(0),
                                    byte_position: r
                                        .get("byte_position")
                                        .and_then(|x| x.as_i64())
                                        .unwrap_or(0),
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                })
                .collect()
        })
        .unwrap_or_default();
    PartitionIndex {
        topic: v
            .get("topic")
            .and_then(|x| x.as_str())
            .unwrap_or("")
            .to_string(),
        partition: v.get("partition").and_then(|x| x.as_i64()).unwrap_or(0) as isize,
        earliest_offset: v
            .get("earliest_offset")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        high_watermark: v
            .get("high_watermark")
            .and_then(|x| x.as_i64())
            .unwrap_or(0),
        log_segments: segments,
    }
}

pub fn binary_search_record_index(index: Vec<RecordIndex>, target_offset: i64) -> isize {
    if index.is_empty() {
        return -1;
    }
    let mut lo = 0usize;
    let mut hi = index.len();
    while lo < hi {
        let mid = (lo + hi) / 2;
        if index[mid].offset <= target_offset {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo == 0 {
        0
    } else {
        (lo - 1) as isize
    }
}

pub fn build_merged_record_index(segments: Vec<LogSegment>) -> Vec<RecordIndex> {
    let mut out = Vec::new();
    for seg in segments {
        for r in seg.record_index {
            if !out.iter().any(|x: &RecordIndex| x.offset == r.offset) {
                out.push(r);
            }
        }
    }
    out.sort_by_key(|r| r.offset);
    out
}

#[derive(Clone, Debug)]
pub struct PartitionIndex {
    pub topic: String,
    pub partition: isize,
    pub earliest_offset: i64,
    pub high_watermark: i64,
    pub log_segments: Vec<LogSegment>,
}

#[derive(Clone, Debug)]
pub struct RecordIndex {
    pub offset: i64,
    pub byte_position: i64,
}

#[derive(Clone, Debug)]
pub struct LogSegment {
    pub start_offset: i64,
    pub end_offset: i64,
    pub key: String,
    pub size_bytes: i64,
    pub created_at: i64,
    pub record_index: Vec<RecordIndex>,
}

#[derive(Clone, Debug)]
pub struct CachedPartitionIndex {
    pub index: PartitionIndex,
    pub etag: String,
    pub cached_at: i64,
}
