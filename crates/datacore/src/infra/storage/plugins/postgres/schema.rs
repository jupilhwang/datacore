// PostgreSQL schema initialization and topic cache loading.

use super::adapter::{pg_state, topic_from_json};

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn init_schema(&mut self) -> Result<(), String> {
        let _ = pg_state(&mut self.pool);
        self.initialized = true;
        Ok(())
    }
    pub fn load_topic_cache(&mut self) -> Result<(), String> {
        let topics: Vec<crate::domain::TopicMetadata> = {
            let state = pg_state(&mut self.pool);
            state
                .get("topics")
                .and_then(|x| x.as_object())
                .map(|o| o.values().filter_map(topic_from_json).collect())
                .unwrap_or_default()
        };
        self.topic_cache.clear();
        self.topic_id_idx.clear();
        for t in topics {
            let id_hex: String = t.topic_id.iter().map(|b| format!("{:02x}", b)).collect();
            self.topic_id_idx.insert(id_hex, t.name.clone());
            self.topic_cache.insert(t.name.clone(), t);
        }
        Ok(())
    }
}
