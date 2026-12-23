// Adapter delegating cluster metadata operations to a ClusterMetadataPort.

impl ClusterPortAdapter {
    pub fn get_broker(&mut self, broker_id: i32) -> Result<crate::domain::BrokerInfo, String> {
        self.inner.get_broker(broker_id)
    }
    pub fn list_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String> {
        self.inner.list_brokers()
    }
    pub fn list_active_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String> {
        self.inner.list_active_brokers()
    }
    pub fn register_broker(
        &mut self,
        info: crate::domain::BrokerInfo,
    ) -> Result<crate::domain::BrokerInfo, String> {
        self.inner.register_broker(info)
    }
    pub fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        self.inner.deregister_broker(broker_id)
    }
    pub fn update_broker_heartbeat(
        &mut self,
        heartbeat: crate::domain::BrokerHeartbeat,
    ) -> Result<(), String> {
        self.inner.update_broker_heartbeat(heartbeat)
    }
    pub fn get_cluster_metadata(&mut self) -> Result<crate::domain::ClusterMetadata, String> {
        self.inner.get_cluster_metadata()
    }
    pub fn update_cluster_metadata(
        &mut self,
        metadata: crate::domain::ClusterMetadata,
    ) -> Result<(), String> {
        self.inner.update_cluster_metadata(metadata)
    }
    pub fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<crate::domain::PartitionAssignment, String> {
        self.inner.get_partition_assignment(topic_name, partition)
    }
    pub fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<crate::domain::PartitionAssignment>, String> {
        self.inner.list_partition_assignments(topic_name)
    }
    pub fn update_partition_assignment(
        &mut self,
        assignment: crate::domain::PartitionAssignment,
    ) -> Result<(), String> {
        self.inner.update_partition_assignment(assignment)
    }
    pub fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        self.inner.try_acquire_lock(lock_name, holder_id, ttl_ms)
    }
    pub fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        self.inner.release_lock(lock_name, holder_id)
    }
    pub fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        self.inner.refresh_lock(lock_name, holder_id, ttl_ms)
    }
    pub fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        self.inner.mark_broker_dead(broker_id)
    }
    pub fn get_capability(&mut self) -> crate::domain::StorageCapability {
        self.inner.get_capability()
    }
}

pub struct ClusterPortAdapter {
    pub inner: Box<dyn crate::service::port::ClusterMetadataPort>,
}

pub fn new_cluster_port_adapter(
    cp: Box<dyn crate::service::port::ClusterMetadataPort>,
) -> Box<ClusterPortAdapter> {
    Box::new(ClusterPortAdapter { inner: cp })
}

impl crate::service::port::BrokerRegistryPort for ClusterPortAdapter {
    fn get_broker(&mut self, broker_id: i32) -> Result<crate::domain::BrokerInfo, String> {
        ClusterPortAdapter::get_broker(self, broker_id)
    }
    fn list_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String> {
        ClusterPortAdapter::list_brokers(self)
    }
    fn list_active_brokers(&mut self) -> Result<Vec<crate::domain::BrokerInfo>, String> {
        ClusterPortAdapter::list_active_brokers(self)
    }
}

impl crate::service::port::BrokerLifecyclePort for ClusterPortAdapter {
    fn register_broker(
        &mut self,
        info: crate::domain::BrokerInfo,
    ) -> Result<crate::domain::BrokerInfo, String> {
        ClusterPortAdapter::register_broker(self, info)
    }
    fn deregister_broker(&mut self, broker_id: i32) -> Result<(), String> {
        ClusterPortAdapter::deregister_broker(self, broker_id)
    }
    fn update_broker_heartbeat(
        &mut self,
        heartbeat: crate::domain::BrokerHeartbeat,
    ) -> Result<(), String> {
        ClusterPortAdapter::update_broker_heartbeat(self, heartbeat)
    }
}

impl crate::service::port::ClusterStatePort for ClusterPortAdapter {
    fn get_cluster_metadata(&mut self) -> Result<crate::domain::ClusterMetadata, String> {
        ClusterPortAdapter::get_cluster_metadata(self)
    }
    fn update_cluster_metadata(
        &mut self,
        metadata: crate::domain::ClusterMetadata,
    ) -> Result<(), String> {
        ClusterPortAdapter::update_cluster_metadata(self, metadata)
    }
}

impl crate::service::port::PartitionAssignmentPort for ClusterPortAdapter {
    fn get_partition_assignment(
        &mut self,
        topic_name: String,
        partition: i32,
    ) -> Result<crate::domain::PartitionAssignment, String> {
        ClusterPortAdapter::get_partition_assignment(self, topic_name, partition)
    }
    fn list_partition_assignments(
        &mut self,
        topic_name: String,
    ) -> Result<Vec<crate::domain::PartitionAssignment>, String> {
        ClusterPortAdapter::list_partition_assignments(self, topic_name)
    }
    fn update_partition_assignment(
        &mut self,
        assignment: crate::domain::PartitionAssignment,
    ) -> Result<(), String> {
        ClusterPortAdapter::update_partition_assignment(self, assignment)
    }
}

impl crate::service::port::DistributedLockPort for ClusterPortAdapter {
    fn try_acquire_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        ClusterPortAdapter::try_acquire_lock(self, lock_name, holder_id, ttl_ms)
    }
    fn release_lock(&mut self, lock_name: String, holder_id: String) -> Result<(), String> {
        ClusterPortAdapter::release_lock(self, lock_name, holder_id)
    }
    fn refresh_lock(
        &mut self,
        lock_name: String,
        holder_id: String,
        ttl_ms: i64,
    ) -> Result<bool, String> {
        ClusterPortAdapter::refresh_lock(self, lock_name, holder_id, ttl_ms)
    }
}

impl crate::service::port::BrokerHealthPort for ClusterPortAdapter {
    fn mark_broker_dead(&mut self, broker_id: i32) -> Result<(), String> {
        ClusterPortAdapter::mark_broker_dead(self, broker_id)
    }
    fn get_capability(&mut self) -> crate::domain::StorageCapability {
        ClusterPortAdapter::get_capability(self)
    }
}

impl crate::service::port::ClusterMetadataPort for ClusterPortAdapter {}
