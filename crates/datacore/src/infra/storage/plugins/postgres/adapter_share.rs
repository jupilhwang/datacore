// PostgreSQL share partition state storage operations.

use super::adapter::{pg_state, share_state_from_json, share_state_to_json};

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn inc_share_save(&mut self) {
        self.metrics.share_save_count += 1;
        self.metrics.query_count += 1;
    }
    pub fn inc_share_load(&mut self) {
        self.metrics.share_load_count += 1;
        self.metrics.query_count += 1;
    }
    pub fn inc_share_delete(&mut self) {
        self.metrics.share_delete_count += 1;
    }
    pub fn save_share_partition_state(
        &mut self,
        state: crate::domain::SharePartitionState,
    ) -> Result<(), String> {
        let key = format!(
            "{}:{}:{}",
            state.group_id, state.topic_name, state.partition
        );
        {
            let st = pg_state(&mut self.pool);
            st.get_mut("share")
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(key, share_state_to_json(&state));
        }
        self.inc_share_save();
        Ok(())
    }
    pub fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<crate::domain::SharePartitionState> {
        let key = format!("{}:{}:{}", group_id, topic_name, partition);
        let found = {
            let st = pg_state(&mut self.pool);
            st.get("share")
                .and_then(|x| x.as_object())
                .and_then(|o| o.get(&key))
                .and_then(share_state_from_json)
        };
        self.inc_share_load();
        found
    }
    pub fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        let key = format!("{}:{}:{}", group_id, topic_name, partition);
        let removed = {
            let st = pg_state(&mut self.pool);
            st.get_mut("share")
                .and_then(|x| x.as_object_mut())
                .and_then(|o| o.remove(&key))
        };
        if removed.is_none() {
            return Err("share partition state not found".to_string());
        }
        self.inc_share_delete();
        Ok(())
    }
    pub fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<crate::domain::SharePartitionState> {
        let prefix = format!("{}:", group_id);
        let states = {
            let st = pg_state(&mut self.pool);
            st.get("share")
                .and_then(|x| x.as_object())
                .map(|o| {
                    o.iter()
                        .filter(|(k, _)| k.starts_with(&prefix))
                        .filter_map(|(_, v)| share_state_from_json(v))
                        .collect()
                })
                .unwrap_or_default()
        };
        self.inc_share_load();
        states
    }
    pub fn decode_share_partition_state_row(
        &self,
        row: serde_json::Value,
    ) -> Option<crate::domain::SharePartitionState> {
        share_state_from_json(&row)
    }
}
