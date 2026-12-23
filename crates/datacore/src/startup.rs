// Broker startup initialization helpers.

use crate::config::Config;
use crate::infra::observability::Logger;
use crate::infra::protocol::kafka::{BrokerStore, StoragePortBridge};
use crate::service::port::StoragePort;
use std::sync::Arc;

pub struct StorageResult {
    pub storage: Box<dyn StoragePort>,
    pub s3_adapter: Option<Box<crate::infra::storage::plugins::s3::S3StorageAdapter>>,
}

fn plugin_storage_config_json(conf: &Config) -> String {
    let data_dir = std::env::var("DATACORE_PLUGIN_DATA_DIR")
        .ok()
        .filter(|s| !s.is_empty());
    serde_json::json!({
        "engine": conf.storage.engine,
        "data_dir": data_dir,
        "broker_id": conf.broker.broker_id,
        "cluster_id": conf.broker.cluster_id,
        "s3": {
            "endpoint": conf.storage.s3.endpoint,
            "bucket": conf.storage.s3.bucket,
            "region": conf.storage.s3.region,
            "prefix": conf.storage.s3.prefix,
        },
        "postgres": {
            "host": conf.storage.postgres.host,
            "port": conf.storage.postgres.port,
            "database": conf.storage.postgres.database,
        }
    })
    .to_string()
}

pub fn resolve_plugin_spec(engine: &str) -> Result<String, String> {
    let lower = engine.to_lowercase();
    if lower == "plugin" {
        return std::env::var("DATACORE_PLUGIN_PATH")
            .ok()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                "storage.engine=plugin requires plugin:<path/name> or DATACORE_PLUGIN_PATH"
                    .to_string()
            });
    }
    if lower.starts_with("plugin:") {
        let spec = &engine["plugin:".len()..];
        if spec.is_empty() {
            return Err("plugin specification after 'plugin:' is empty".to_string());
        }
        return Ok(spec.to_string());
    }
    Err(format!("not a plugin engine: {}", engine))
}

pub fn init_storage(conf: Config, logger: Logger) -> Result<StorageResult, String> {
    let _ = &logger;
    let engine = conf.storage.engine.to_lowercase();
    if engine == "plugin" || engine.starts_with("plugin:") {
        let spec = resolve_plugin_spec(&conf.storage.engine)?;
        let manager = crate::infra::plugins::PluginManager::from_env();
        let config_json = plugin_storage_config_json(&conf);
        let storage = manager.create_storage(&spec, &config_json)?;
        return Ok(StorageResult {
            storage,
            s3_adapter: None,
        });
    }
    match engine.as_str() {
        "s3" => init_s3_storage(conf, logger),
        "postgres" | "postgresql" => {
            let pg = crate::infra::storage::plugins::postgres::PostgresConfig {
                host: conf.storage.postgres.host.clone(),
                port: conf.storage.postgres.port,
                user: conf.storage.postgres.user.clone(),
                password: conf.storage.postgres.password.clone(),
                database: conf.storage.postgres.database.clone(),
                pool_size: conf.storage.postgres.pool_size,
                sslmode: conf.storage.postgres.sslmode.clone(),
                cluster_id: conf.broker.cluster_id.clone(),
            };
            let adapter = crate::infra::storage::plugins::postgres::new_postgres_adapter(pg)?;
            Ok(StorageResult {
                storage: adapter,
                s3_adapter: None,
            })
        }
        _ => Ok(StorageResult {
            storage: crate::infra::storage::plugins::memory::new_memory_adapter(),
            s3_adapter: None,
        }),
    }
}

pub fn init_broker_store(conf: Config, logger: Logger) -> Result<Arc<dyn BrokerStore>, String> {
    let engine = conf.storage.engine.to_lowercase();
    if engine.is_empty() || engine == "memory" {
        return Ok(Arc::new(
            crate::infra::storage::plugins::memory::MemoryStore::new(),
        ));
    }
    let result = init_storage(conf, logger)?;
    Ok(Arc::new(StoragePortBridge::new(result.storage)))
}

pub fn init_s3_storage(conf: Config, logger: Logger) -> Result<StorageResult, String> {
    let _ = &logger;
    let storage = crate::infra::storage::plugins::s3::new_s3_adapter_from_storage_config(
        conf.storage.s3.clone(),
        conf.broker.broker_id as i32,
        conf.broker.cluster_id.clone(),
    )?;
    let adapter = crate::infra::storage::plugins::s3::new_s3_adapter_from_storage_config(
        conf.storage.s3.clone(),
        conf.broker.broker_id as i32,
        conf.broker.cluster_id.clone(),
    )?;
    Ok(StorageResult {
        storage,
        s3_adapter: Some(adapter),
    })
}

pub fn init_protocol_handler(
    conf: Config,
    storage: Box<dyn StoragePort>,
    compression_port: Box<dyn crate::service::port::CompressionPort>,
) -> crate::infra::protocol::kafka::Handler {
    crate::infra::protocol::kafka::handler_factory::new_handler(
        conf.broker.broker_id as i32,
        conf.broker.host.clone(),
        conf.broker.port as i32,
        conf.broker.cluster_id.clone(),
        storage,
        compression_port,
    )
}

pub struct ClusterRegistryResult {
    pub registry: Option<Box<crate::service::cluster::BrokerRegistry>>,
    pub cluster_port: Option<Box<dyn crate::service::port::ClusterMetadataPort>>,
}

pub fn init_cluster_registry(
    conf: Config,
    storage: Box<dyn StoragePort>,
    s3_adapter_ref: Option<Box<crate::infra::storage::plugins::s3::S3StorageAdapter>>,
    protocol_handler: crate::infra::protocol::kafka::Handler,
    logger: Logger,
) -> ClusterRegistryResult {
    let _ = (&storage, &s3_adapter_ref, &protocol_handler, &logger);
    let capability = crate::domain::StorageCapability {
        name: "memory".to_string(),
        supports_multi_broker: false,
        supports_transactions: true,
        supports_compaction: true,
        is_persistent: false,
        is_distributed: false,
    };
    let cfg = crate::service::cluster::BrokerRegistryConfig {
        broker_id: conf.broker.broker_id as i32,
        host: conf.broker.host.clone(),
        port: conf.broker.port as i32,
        rack: String::new(),
        cluster_id: conf.broker.cluster_id.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        heartbeat_interval_ms: 3000,
        session_timeout_ms: 45000,
    };
    let registry =
        crate::service::cluster::new_broker_registry(cfg, capability, None, None, None, None);
    ClusterRegistryResult {
        registry: Some(registry),
        cluster_port: None,
    }
}

pub fn init_grpc_server(
    conf: Config,
    storage: Box<dyn StoragePort>,
    logger: Logger,
) -> Option<Box<crate::interface::grpc::GrpcServer>> {
    let _ = &logger;
    if !conf.grpc.enabled {
        return None;
    }
    let mut grpc_config = crate::domain::default_grpc_config();
    grpc_config.port = conf.grpc.port;
    grpc_config.max_connections = conf.grpc.max_connections;
    grpc_config.max_message_size = conf.grpc.max_message_size;
    let server_config = crate::interface::grpc::GrpcServerConfig {
        host: conf.grpc.host.clone(),
        port: conf.grpc.port,
        broker_id: conf.broker.broker_id,
        cluster_id: conf.broker.cluster_id.clone(),
    };
    Some(crate::interface::grpc::new_grpc_server(
        server_config,
        storage,
        grpc_config,
    ))
}

pub fn init_writer_pool(config: crate::infra::performance::core::PoolConfig) {
    crate::infra::performance::core::writer_pool::init_global_writer_pool(config);
}

pub fn default_writer_pool_config() -> crate::infra::performance::core::PoolConfig {
    crate::infra::performance::core::PoolConfig {
        max_tiny: 64,
        max_small: 32,
        max_medium: 16,
        max_large: 8,
        max_huge: 4,
        prewarm_tiny: 8,
        prewarm_small: 4,
        prewarm_medium: 2,
        prewarm_large: 1,
    }
}
