// Memory adapter share partition state operations.

use crate::domain::SharePartitionState;

fn share_key(group_id: &str, topic: &str, partition: i32) -> String {
    format!("{}:{}:{}", group_id, topic, partition)
}

impl crate::infra::storage::plugins::memory::MemoryStorageAdapter {
    pub fn save_share_partition_state(&mut self, state: SharePartitionState) -> Result<(), String> {
        let key = share_key(&state.group_id, &state.topic_name, state.partition);
        let group = state.group_id.clone();
        self.share_partition_states.insert(key.clone(), state);
        let list = self.share_partition_by_group.entry(group).or_default();
        if !list.contains(&key) {
            list.push(key);
        }
        Ok(())
    }
    pub fn load_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Option<SharePartitionState> {
        self.share_partition_states
            .get(&share_key(&group_id, &topic_name, partition))
            .cloned()
    }
    pub fn delete_share_partition_state(
        &mut self,
        group_id: String,
        topic_name: String,
        partition: i32,
    ) -> Result<(), String> {
        let key = share_key(&group_id, &topic_name, partition);
        self.share_partition_states.remove(&key);
        if let Some(list) = self.share_partition_by_group.get_mut(&group_id) {
            list.retain(|k| k != &key);
        }
        Ok(())
    }
    pub fn load_all_share_partition_states(
        &mut self,
        group_id: String,
    ) -> Vec<SharePartitionState> {
        let keys = self
            .share_partition_by_group
            .get(&group_id)
            .cloned()
            .unwrap_or_default();
        keys.iter()
            .filter_map(|k| self.share_partition_states.get(k).cloned())
            .collect()
    }
}
