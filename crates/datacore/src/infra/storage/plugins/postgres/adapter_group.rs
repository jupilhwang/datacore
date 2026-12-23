// PostgreSQL consumer group storage operations.

use super::adapter::{group_from_json, group_to_json, pg_state};

impl crate::infra::storage::plugins::postgres::PostgresStorageAdapter {
    pub fn save_group(&mut self, group: crate::domain::ConsumerGroup) -> Result<(), String> {
        {
            let state = pg_state(&mut self.pool);
            let groups = state.get_mut("groups").unwrap().as_object_mut().unwrap();
            groups.insert(group.group_id.clone(), group_to_json(&group));
        }
        self.metrics.group_save_count += 1;
        self.metrics.query_count += 1;
        Ok(())
    }
    pub fn load_group(&mut self, group_id: String) -> Result<crate::domain::ConsumerGroup, String> {
        let found = {
            let state = pg_state(&mut self.pool);
            state
                .get("groups")
                .and_then(|x| x.as_object())
                .and_then(|o| o.get(&group_id))
                .and_then(group_from_json)
        };
        self.metrics.group_load_count += 1;
        found.ok_or_else(|| "group not found".to_string())
    }
    pub fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        let removed = {
            let state = pg_state(&mut self.pool);
            state
                .get_mut("groups")
                .and_then(|x| x.as_object_mut())
                .and_then(|o| o.remove(&group_id))
        };
        if removed.is_none() {
            return Err("group not found".to_string());
        }
        self.metrics.group_delete_count += 1;
        Ok(())
    }
    pub fn list_groups(&mut self) -> Result<Vec<crate::domain::GroupInfo>, String> {
        let state = pg_state(&mut self.pool);
        let mut groups: Vec<crate::domain::GroupInfo> = state
            .get("groups")
            .and_then(|x| x.as_object())
            .map(|o| {
                o.values()
                    .filter_map(group_from_json)
                    .map(|g| crate::domain::GroupInfo {
                        group_id: g.group_id,
                        protocol_type: g.protocol_type,
                        state: g.state.str(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        groups.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(groups)
    }
}
