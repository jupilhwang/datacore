// Broker registry query methods.

use crate::domain::{BrokerInfo, BrokerStatus, ClusterMetadata, StorageCapability};

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl crate::service::cluster::BrokerRegistry {
    pub fn get_local_broker(&self) -> BrokerInfo {
        self.local_broker.clone()
    }

    pub fn get_broker(&mut self, broker_id: i32) -> Result<BrokerInfo, String> {
        if broker_id == self.local_broker.broker_id {
            return Ok(self.local_broker.clone());
        }
        if let Some(b) = self.brokers.get(&broker_id) {
            return Ok(b.clone());
        }
        if let Some(port) = self.registry_port.as_mut() {
            return port.get_broker(broker_id);
        }
        Err(format!("broker {} not found", broker_id))
    }

    pub fn list_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let mut list: Vec<BrokerInfo> = self.brokers.values().cloned().collect();
        if list.is_empty() {
            if let Some(port) = self.registry_port.as_mut() {
                list = port.list_brokers()?;
            }
        }
        if !list
            .iter()
            .any(|b| b.broker_id == self.local_broker.broker_id)
            && self.local_broker.status != BrokerStatus::dead
            && self.local_broker.status != BrokerStatus::starting
        {
            list.push(self.local_broker.clone());
        }
        list.sort_by_key(|b| b.broker_id);
        Ok(list)
    }

    pub fn list_active_brokers(&mut self) -> Result<Vec<BrokerInfo>, String> {
        if let Some(port) = self.registry_port.as_mut() {
            let mut list = port.list_active_brokers()?;
            list.sort_by_key(|b| b.broker_id);
            if !list
                .iter()
                .any(|b| b.broker_id == self.local_broker.broker_id)
                && self.local_broker.status == BrokerStatus::active
            {
                list.push(self.local_broker.clone());
                list.sort_by_key(|b| b.broker_id);
            }
            return Ok(list);
        }
        self.list_active_brokers_internal()
    }

    pub fn get_cluster_metadata(&mut self) -> Result<ClusterMetadata, String> {
        if let Some(port) = self.state_port.as_mut() {
            if let Ok(meta) = port.get_cluster_metadata() {
                if !meta.brokers.is_empty() || meta.controller_id >= 0 {
                    return Ok(meta);
                }
            }
        }
        let mut brokers = self.list_brokers()?;
        brokers.sort_by_key(|b| b.broker_id);
        let mut meta = crate::domain::new_cluster_metadata(self.config.cluster_id.clone());
        meta.brokers = brokers;
        meta.controller_id = self.local_broker.broker_id;
        meta.metadata_version = 1;
        meta.updated_at = now_ms();
        Ok(meta)
    }

    pub fn is_multi_broker_enabled(&self) -> bool {
        self.config.multi_broker_enabled
    }

    pub fn get_capability(&self) -> StorageCapability {
        self.capability.clone()
    }

    pub fn list_active_brokers_internal(&mut self) -> Result<Vec<BrokerInfo>, String> {
        let mut list: Vec<BrokerInfo> = self
            .brokers
            .values()
            .filter(|b| b.status == BrokerStatus::active)
            .cloned()
            .collect();
        if !list
            .iter()
            .any(|b| b.broker_id == self.local_broker.broker_id)
            && self.local_broker.status == BrokerStatus::active
        {
            list.push(self.local_broker.clone());
        }
        list.sort_by_key(|b| b.broker_id);
        Ok(list)
    }
}
