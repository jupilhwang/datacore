// Memory adapter group operations.

use crate::domain::{ConsumerGroup, GroupInfo};

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn inc_group_save(&mut self) {
        self.metrics.group_save_count += 1;
    }
    pub fn inc_group_load(&mut self) {
        self.metrics.group_load_count += 1;
    }
    pub fn inc_group_delete(&mut self) {
        self.metrics.group_delete_count += 1;
    }
    pub fn save_group(&mut self, group: ConsumerGroup) -> Result<(), String> {
        if group.group_id.is_empty() {
            self.metrics.error_count += 1;
            return Err("group_id is required".to_string());
        }
        self.groups.insert(group.group_id.clone(), group);
        self.inc_group_save();
        Ok(())
    }
    pub fn load_group(&mut self, group_id: String) -> Result<ConsumerGroup, String> {
        self.inc_group_load();
        self.groups
            .get(&group_id)
            .cloned()
            .ok_or_else(|| format!("group not found: {}", group_id))
    }
    pub fn delete_group(&mut self, group_id: String) -> Result<(), String> {
        if self.groups.remove(&group_id).is_none() {
            self.metrics.error_count += 1;
            return Err(format!("group not found: {}", group_id));
        }
        self.inc_group_delete();
        Ok(())
    }
    pub fn list_groups(&mut self) -> Result<Vec<GroupInfo>, String> {
        let mut list: Vec<GroupInfo> = self
            .groups
            .values()
            .map(|g| GroupInfo {
                group_id: g.group_id.clone(),
                protocol_type: g.protocol_type.clone(),
                state: g.state.str(),
            })
            .collect();
        list.sort_by(|a, b| a.group_id.cmp(&b.group_id));
        Ok(list)
    }
}
