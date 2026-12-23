// @generated from src/service/port/cluster_port.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub trait BrokerRegistryPort {
    fn get_broker(&mut self, broker_id: i32) -> Result<crate::domain::BrokerInfo, String>
    where
        Self: Sized;
    fn list_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String>
    where
        Self: Sized;
    fn list_active_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String>
    where
        Self: Sized;
}

pub trait BrokerLifecyclePort {
    fn register_broker(
        &mut self,
        info: crate::domain::BrokerInfo,
    ) -> Result<crate::domain::BrokerInfo, String>
    where
        Self: Sized;
    fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String>
    where
        Self: Sized;
    fn update_broker_heartbeat(
        &mut self,
        heartbeat: crate::domain::BrokerHeartbeat,
    ) -> Result<(), String>
    where
        Self: Sized;
}

pub trait ClusterStatePort {
    fn get_cluster_metadata(&mut self) -> Result<crate::domain::ClusterMetadata, String>
    where
        Self: Sized;
    fn update_cluster_metadata(
        &mut self,
        metadata: crate::domain::ClusterMetadata,
    ) -> Result<(), String>
    where
        Self: Sized;
}

pub trait PartitionAssignmentPort {
    fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<crate::domain::PartitionAssignment, String>
    where
        Self: Sized;
    fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<crate::domain::PartitionAssignment>, String>
    where
        Self: Sized;
    fn update_partition_assignment(
        &mut self,
        assignment: crate::domain::PartitionAssignment,
    ) -> Result<(), String>
    where
        Self: Sized;
}

pub trait DistributedLockPort {
    fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String>
    where
        Self: Sized;
    fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String>
    where
        Self: Sized;
    fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String>
    where
        Self: Sized;
}

pub trait BrokerHealthPort {
    fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String>
    where
        Self: Sized;
    fn get_capability(&mut self) -> crate::domain::StorageCapability
    where
        Self: Sized;
}

pub trait ClusterMetadataPort:
    BrokerRegistryPort
    + BrokerLifecyclePort
    + ClusterStatePort
    + PartitionAssignmentPort
    + DistributedLockPort
    + BrokerHealthPort
{
}
