// Replica buffer management.

use crate::domain::ReplicaBuffer;

impl crate::infra::replication::Manager {
    pub fn store_replica_buffer(&mut self, buffer: ReplicaBuffer) -> Result<(), String> {
        let size = buffer.records_data.len() as i64;
        if self.config.max_replica_buffer_size_bytes > 0
            && self.total_buffer_bytes + size > self.config.max_replica_buffer_size_bytes
        {
            self.record_stats_buffer_overflow();
            return Err("replica buffer size limit exceeded".to_string());
        }
        let key = format!("{}:{}", buffer.topic, buffer.partition);
        self.replica_buffers.entry(key).or_default().push(buffer);
        self.total_buffer_bytes += size;
        Ok(())
    }

    pub fn delete_replica_buffer(
        &mut self,
        topic: String,
        partition: i32,
        offset: i64,
    ) -> Result<(), String> {
        let key = format!("{}:{}", topic, partition);
        if let Some(list) = self.replica_buffers.get_mut(&key) {
            if let Some(pos) = list.iter().position(|b| b.offset == offset) {
                let removed = list.remove(pos);
                self.total_buffer_bytes =
                    (self.total_buffer_bytes - removed.records_data.len() as i64).max(0);
            }
            if list.is_empty() {
                self.replica_buffers.remove(&key);
            }
        }
        Ok(())
    }

    pub fn get_all_replica_buffers(&mut self) -> Result<Vec<ReplicaBuffer>, String> {
        let mut all: Vec<ReplicaBuffer> = self
            .replica_buffers
            .values()
            .flat_map(|v| v.iter().cloned())
            .collect();
        all.sort_by(|a, b| {
            a.topic
                .cmp(&b.topic)
                .then(a.partition.cmp(&b.partition))
                .then(a.offset.cmp(&b.offset))
        });
        Ok(all)
    }
}
