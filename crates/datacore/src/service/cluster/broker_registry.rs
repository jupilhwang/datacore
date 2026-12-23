// @generated from src/service/cluster/broker_registry.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

impl BrokerRegistry {
    pub fn set_metrics_provider(&mut self, provider: MetricsProvider) {
        todo!()
    }
    pub fn set_logger(&mut self, logger: Box<dyn crate::service::port::LoggerPort>) {
        todo!()
    }
    pub fn set_partition_assigner(
        &mut self,
        assigner: Box<crate::service::cluster::PartitionAssigner>,
    ) {
        todo!()
    }
    pub fn set_on_broker_change(
        &mut self,
        callback: Box<dyn Fn(crate::service::cluster::BrokerChanges)>,
    ) {
        todo!()
    }
    pub fn register(&mut self) -> Result<crate::domain::BrokerInfo, String> {
        todo!()
    }
    pub fn deregister(&mut self) -> Result<(), String> {
        todo!()
    }
    pub fn on_broker_change(
        &mut self,
        changes: crate::service::cluster::BrokerChanges,
    ) -> Result<(), String> {
        todo!()
    }
}

pub type MetricsProvider = Box<dyn Fn() -> crate::domain::BrokerLoad>;

pub struct BrokerRegistry {
    pub config: crate::domain::ClusterConfig,
    pub local_broker: crate::domain::BrokerInfo,
    pub registry_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    pub lifecycle_port: Option<Box<dyn crate::service::port::BrokerLifecyclePort>>,
    pub state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
    pub health_port: Option<Box<dyn crate::service::port::BrokerHealthPort>>,
    pub brokers: std::collections::HashMap<i32, crate::domain::BrokerInfo>,
    pub lock: std::sync::RwLock<()>,
    pub running: bool,
    pub capability: crate::domain::StorageCapability,
    pub metrics_provider: Option<MetricsProvider>,
    pub prev_bytes_in: u64,
    pub prev_bytes_out: u64,
    pub prev_time: i64,
    pub partition_assigner: Option<Box<crate::service::cluster::PartitionAssigner>>,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
    pub on_broker_change_cb: Option<Box<dyn Fn(crate::service::cluster::BrokerChanges)>>,
}

pub struct BrokerRegistryConfig {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: String,
    pub cluster_id: String,
    pub version: String,
    pub heartbeat_interval_ms: i32,
    pub session_timeout_ms: i32,
}

pub fn new_broker_registry(
    config: BrokerRegistryConfig,
    capability: crate::domain::StorageCapability,
    registry_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    lifecycle_port: Option<Box<dyn crate::service::port::BrokerLifecyclePort>>,
    state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
    health_port: Option<Box<dyn crate::service::port::BrokerHealthPort>>,
) -> Box<BrokerRegistry> {
    todo!()
}
