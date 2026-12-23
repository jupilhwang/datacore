// PostgreSQL offset storage operations.

use super::adapter::{offset_from_json, offset_to_json, pg_state};
use serde_json::json;

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn build_offset_commit_params(
        &self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Vec<String> {
        offsets
            .iter()
            .map(|o| {
                format!(
                    "{},{},{},{},{}",
                    group_id, o.topic, o.partition, o.offset, o.metadata
                )
            })
            .collect()
    }
    pub fn build_offset_upsert_query(&self, offset_count: isize) -> String {
        if offset_count <= 0 {
            return String::new();
        }
        let mut rows = Vec::new();
        let mut idx = 1;
        for _ in 0..offset_count {
            rows.push(format!(
                "(${}, ${}, ${}, ${}, ${})",
                idx,
                idx + 1,
                idx + 2,
                idx + 3,
                idx + 4
            ));
            idx += 5;
        }
        format!(
            "INSERT INTO consumer_offsets (group_id, topic, partition, offset, metadata) VALUES {} ON CONFLICT (group_id, topic, partition) DO UPDATE SET offset = EXCLUDED.offset, metadata = EXCLUDED.metadata",
            rows.join(", ")
        )
    }
    pub fn commit_offsets(
        &mut self,
        group_id: String,
        offsets: Vec<crate::domain::PartitionOffset>,
    ) -> Result<(), String> {
        {
            let state = pg_state(&mut self.pool);
            let groups = state.get_mut("offsets").unwrap().as_object_mut().unwrap();
            let existing = groups
                .get(&group_id)
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default();
            let mut merged: Vec<crate::domain::PartitionOffset> =
                existing.iter().filter_map(offset_from_json).collect();
            for o in offsets {
                if let Some(pos) = merged
                    .iter()
                    .position(|x| x.topic == o.topic && x.partition == o.partition)
                {
                    merged[pos] = o;
                } else {
                    merged.push(o);
                }
            }
            groups.insert(
                group_id,
                json!(merged.iter().map(offset_to_json).collect::<Vec<_>>()),
            );
        }
        self.metrics.offset_commit_count += 1;
        self.metrics.query_count += 1;
        Ok(())
    }
    pub fn fetch_offsets(
        &mut self,
        group_id: String,
        partitions: Vec<crate::domain::TopicPartition>,
    ) -> Result<Vec<crate::domain::OffsetFetchResult>, String> {
        let stored = {
            let state = pg_state(&mut self.pool);
            state
                .get("offsets")
                .and_then(|x| x.as_object())
                .and_then(|o| o.get(&group_id))
                .and_then(|v| v.as_array())
                .cloned()
                .unwrap_or_default()
        };
        let stored: Vec<crate::domain::PartitionOffset> =
            stored.iter().filter_map(offset_from_json).collect();
        self.metrics.offset_fetch_count += 1;
        self.metrics.query_count += 1;
        Ok(partitions
            .into_iter()
            .map(|p| {
                let found = stored
                    .iter()
                    .find(|o| o.topic == p.topic && o.partition == p.partition);
                crate::domain::OffsetFetchResult {
                    topic: p.topic,
                    partition: p.partition,
                    offset: found.map(|o| o.offset).unwrap_or(-1),
                    metadata: found.map(|o| o.metadata.clone()).unwrap_or_default(),
                    error_code: 0,
                }
            })
            .collect())
    }
}
