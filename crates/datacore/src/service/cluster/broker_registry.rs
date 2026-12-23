// Broker registry lifecycle and change notifications.

use crate::domain::{BrokerEndpoint, BrokerInfo, BrokerStatus, ClusterConfig, StorageCapability};
use std::collections::HashMap;

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl BrokerRegistry {
    pub fn set_metrics_provider(&mut self, provider: MetricsProvider) {
        self.metrics_provider = Some(provider);
    }

    pub fn set_logger(&mut self, logger: Box<dyn crate::service::port::LoggerPort>) {
        self.logger = logger;
    }

    pub fn set_partition_assigner(
        &mut self,
        assigner: Box<crate::service::cluster::PartitionAssigner>,
    ) {
        self.partition_assigner = Some(assigner);
    }

    pub fn set_on_broker_change(
        &mut self,
        callback: Box<dyn Fn(crate::service::cluster::BrokerChanges)>,
    ) {
        self.on_broker_change_cb = Some(callback);
    }

    pub fn register(&mut self) -> Result<BrokerInfo, String> {
        let now = now_ms();
        self.local_broker.status = BrokerStatus::active;
        self.local_broker.registered_at = now;
        self.local_broker.last_heartbeat = now;
        let info = if let Some(lifecycle) = self.lifecycle_port.as_mut() {
            lifecycle.register_broker(self.local_broker.clone())?
        } else {
            self.local_broker.clone()
        };
        self.local_broker = info.clone();
        self.brokers.insert(info.broker_id, info.clone());
        self.on_broker_change(crate::service::cluster::BrokerChanges {
            reason: "register".to_string(),
            added: vec![info.clone()],
            removed: Vec::new(),
        })?;
        Ok(info)
    }

    pub fn deregister(&mut self) -> Result<(), String> {
        let id = self.local_broker.broker_id;
        let removed = self.brokers.remove(&id);
        if let Some(lifecycle) = self.lifecycle_port.as_mut() {
            lifecycle.deregister_broker(id)?;
        }
        self.local_broker.status = BrokerStatus::dead;
        self.on_broker_change(crate::service::cluster::BrokerChanges {
            reason: "deregister".to_string(),
            added: Vec::new(),
            removed: removed.into_iter().collect(),
        })
    }

    pub fn on_broker_change(
        &mut self,
        changes: crate::service::cluster::BrokerChanges,
    ) -> Result<(), String> {
        if let Some(cb) = self.on_broker_change_cb.as_ref() {
            cb(changes);
        }
        Ok(())
    }
}

pub type MetricsProvider = Box<dyn Fn() -> crate::domain::BrokerLoad>;

pub struct BrokerRegistry {
    pub config: ClusterConfig,
    pub local_broker: BrokerInfo,
    pub registry_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    pub lifecycle_port: Option<Box<dyn crate::service::port::BrokerLifecyclePort>>,
    pub state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
    pub health_port: Option<Box<dyn crate::service::port::BrokerHealthPort>>,
    pub brokers: HashMap<i32, BrokerInfo>,
    pub lock: std::sync::RwLock<()>,
    pub running: bool,
    pub capability: StorageCapability,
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
    capability: StorageCapability,
    registry_port: Option<Box<dyn crate::service::port::BrokerRegistryPort>>,
    lifecycle_port: Option<Box<dyn crate::service::port::BrokerLifecyclePort>>,
    state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
    health_port: Option<Box<dyn crate::service::port::BrokerHealthPort>>,
) -> Box<BrokerRegistry> {
    let now = now_ms();
    let local_broker = BrokerInfo {
        broker_id: config.broker_id,
        host: config.host.clone(),
        port: config.port,
        rack: config.rack,
        security_protocol: "PLAINTEXT".to_string(),
        endpoints: vec![BrokerEndpoint {
            name: "kafka".to_string(),
            host: config.host,
            port: config.port,
            security_protocol: "PLAINTEXT".to_string(),
        }],
        status: BrokerStatus::starting,
        registered_at: now,
        last_heartbeat: now,
        version: config.version,
        features: Vec::new(),
    };
    let multi_broker = capability.supports_multi_broker;
    let cluster_config = ClusterConfig {
        cluster_id: config.cluster_id,
        broker_heartbeat_interval_ms: config.heartbeat_interval_ms,
        broker_session_timeout_ms: config.session_timeout_ms,
        metadata_refresh_interval_ms: 1000,
        multi_broker_enabled: multi_broker,
    };
    Box::new(BrokerRegistry {
        config: cluster_config,
        local_broker,
        registry_port,
        lifecycle_port,
        state_port,
        health_port,
        brokers: HashMap::new(),
        lock: std::sync::RwLock::new(()),
        running: false,
        capability,
        metrics_provider: None,
        prev_bytes_in: 0,
        prev_bytes_out: 0,
        prev_time: now,
        partition_assigner: None,
        logger: crate::service::port::logger_port::new_noop_logger(),
        on_broker_change_cb: None,
    })
}
