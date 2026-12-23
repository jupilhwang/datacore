// @generated from src/infra/observability/metrics_types.v by scripts/v_to_rust_skeleton.py
// Rust skeleton port: signatures and types mirror the V source; logic is stubbed.

pub struct BrokerTopicMetrics {
    pub messages_in_per_sec: Box<crate::infra::observability::Metric>,
    pub bytes_in_per_sec: Box<crate::infra::observability::Metric>,
    pub bytes_out_per_sec: Box<crate::infra::observability::Metric>,
    pub bytes_rejected_per_sec: Box<crate::infra::observability::Metric>,
    pub total_produce_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub total_fetch_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub failed_produce_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub failed_fetch_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub invalid_magic_number_records_per_sec: Box<crate::infra::observability::Metric>,
    pub invalid_message_crc_records_per_sec: Box<crate::infra::observability::Metric>,
    pub invalid_offset_or_sequence_per_sec: Box<crate::infra::observability::Metric>,
}

pub struct RequestMetrics {
    pub requests_per_sec: Box<crate::infra::observability::Metric>,
    pub errors_per_sec: Box<crate::infra::observability::Metric>,
    pub request_bytes: Box<crate::infra::observability::Metric>,
    pub response_bytes: Box<crate::infra::observability::Metric>,
    pub total_time_ms: Box<crate::infra::observability::Metric>,
    pub request_queue_time_ms: Box<crate::infra::observability::Metric>,
    pub local_time_ms: Box<crate::infra::observability::Metric>,
    pub response_queue_time_ms: Box<crate::infra::observability::Metric>,
    pub response_send_time_ms: Box<crate::infra::observability::Metric>,
    pub request_queue_size: Box<crate::infra::observability::Metric>,
}

pub struct SocketServerMetrics {
    pub connections_total: Box<crate::infra::observability::Metric>,
    pub connections_active: Box<crate::infra::observability::Metric>,
    pub connections_creation_rate: Box<crate::infra::observability::Metric>,
    pub connections_close_rate: Box<crate::infra::observability::Metric>,
    pub connections_rejected: Box<crate::infra::observability::Metric>,
    pub network_processor_avg_idle_percent: Box<crate::infra::observability::Metric>,
    pub expired_connections_killed_count: Box<crate::infra::observability::Metric>,
    pub bytes_received_total: Box<crate::infra::observability::Metric>,
    pub bytes_sent_total: Box<crate::infra::observability::Metric>,
}

pub struct GroupCoordinatorMetrics {
    pub num_partitions_loading: Box<crate::infra::observability::Metric>,
    pub num_partitions_active: Box<crate::infra::observability::Metric>,
    pub num_partitions_failed: Box<crate::infra::observability::Metric>,
    pub partition_load_time_max: Box<crate::infra::observability::Metric>,
    pub partition_load_time_avg: Box<crate::infra::observability::Metric>,
    pub event_queue_size: Box<crate::infra::observability::Metric>,
    pub event_queue_time_ms: Box<crate::infra::observability::Metric>,
    pub event_processing_time_ms: Box<crate::infra::observability::Metric>,
    pub group_count_consumer: Box<crate::infra::observability::Metric>,
    pub group_count_classic: Box<crate::infra::observability::Metric>,
    pub consumer_group_count_empty: Box<crate::infra::observability::Metric>,
    pub consumer_group_count_assigning: Box<crate::infra::observability::Metric>,
    pub consumer_group_count_reconciling: Box<crate::infra::observability::Metric>,
    pub consumer_group_count_stable: Box<crate::infra::observability::Metric>,
    pub consumer_group_count_dead: Box<crate::infra::observability::Metric>,
    pub classic_group_count_preparing_rebalance: Box<crate::infra::observability::Metric>,
    pub classic_group_count_completing_rebalance: Box<crate::infra::observability::Metric>,
    pub classic_group_count_stable: Box<crate::infra::observability::Metric>,
    pub classic_group_count_dead: Box<crate::infra::observability::Metric>,
    pub classic_group_count_empty: Box<crate::infra::observability::Metric>,
    pub consumer_group_rebalance_rate: Box<crate::infra::observability::Metric>,
    pub consumer_group_rebalance_count: Box<crate::infra::observability::Metric>,
    pub classic_group_rebalance_rate: Box<crate::infra::observability::Metric>,
    pub classic_group_rebalance_count: Box<crate::infra::observability::Metric>,
    pub num_offsets: Box<crate::infra::observability::Metric>,
    pub offset_commit_rate: Box<crate::infra::observability::Metric>,
    pub offset_commit_count: Box<crate::infra::observability::Metric>,
    pub offset_expiration_rate: Box<crate::infra::observability::Metric>,
    pub offset_expiration_count: Box<crate::infra::observability::Metric>,
}

pub struct LogMetrics {
    pub log_start_offset: Box<crate::infra::observability::Metric>,
    pub log_end_offset: Box<crate::infra::observability::Metric>,
    pub size_bytes: Box<crate::infra::observability::Metric>,
    pub num_log_segments: Box<crate::infra::observability::Metric>,
    pub log_flush_rate_and_time_ms: Box<crate::infra::observability::Metric>,
    pub offline_log_directory_count: Box<crate::infra::observability::Metric>,
}

pub struct AuthenticationMetrics {
    pub successful_authentication_total: Box<crate::infra::observability::Metric>,
    pub successful_authentication_rate: Box<crate::infra::observability::Metric>,
    pub failed_authentication_total: Box<crate::infra::observability::Metric>,
    pub failed_authentication_rate: Box<crate::infra::observability::Metric>,
    pub successful_reauthentication_total: Box<crate::infra::observability::Metric>,
    pub failed_reauthentication_total: Box<crate::infra::observability::Metric>,
    pub reauthentication_latency_avg: Box<crate::infra::observability::Metric>,
    pub reauthentication_latency_max: Box<crate::infra::observability::Metric>,
}

pub struct StorageMetrics {
    pub storage_append_total: Box<crate::infra::observability::Metric>,
    pub storage_append_latency: Box<crate::infra::observability::Metric>,
    pub storage_fetch_total: Box<crate::infra::observability::Metric>,
    pub storage_fetch_latency: Box<crate::infra::observability::Metric>,
    pub storage_delete_total: Box<crate::infra::observability::Metric>,
    pub storage_bytes_total: Box<crate::infra::observability::Metric>,
    pub storage_records_total: Box<crate::infra::observability::Metric>,
    pub remote_fetch_bytes_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_fetch_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_fetch_errors_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_copy_bytes_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_copy_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_copy_errors_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_copy_lag_bytes: Box<crate::infra::observability::Metric>,
    pub remote_delete_requests_per_sec: Box<crate::infra::observability::Metric>,
    pub remote_delete_errors_per_sec: Box<crate::infra::observability::Metric>,
}

pub struct SchemaRegistryMetrics {
    pub schemas_total: Box<crate::infra::observability::Metric>,
    pub subjects_total: Box<crate::infra::observability::Metric>,
    pub schema_versions_total: Box<crate::infra::observability::Metric>,
    pub schema_compatibility_checks: Box<crate::infra::observability::Metric>,
    pub schema_validation_errors: Box<crate::infra::observability::Metric>,
}

pub struct ShareGroupMetrics {
    pub acquired: Box<crate::infra::observability::Metric>,
    pub acked: Box<crate::infra::observability::Metric>,
    pub released: Box<crate::infra::observability::Metric>,
    pub rejected: Box<crate::infra::observability::Metric>,
    pub active_sessions: Box<crate::infra::observability::Metric>,
}

pub struct GrpcGatewayMetrics {
    pub requests_total: Box<crate::infra::observability::Metric>,
    pub latency_seconds: Box<crate::infra::observability::Metric>,
    pub errors_total: Box<crate::infra::observability::Metric>,
    pub active_connections: Box<crate::infra::observability::Metric>,
}

pub struct PartitionDetailMetrics {
    pub log_size: Box<crate::infra::observability::Metric>,
    pub current_offset: Box<crate::infra::observability::Metric>,
    pub lag: Box<crate::infra::observability::Metric>,
}

pub struct ConsumerGroupDetailMetrics {
    pub members: Box<crate::infra::observability::Metric>,
    pub lag: Box<crate::infra::observability::Metric>,
}

pub struct DataCoreMetrics {
    pub messages_produced_total: Box<crate::infra::observability::Metric>,
    pub messages_consumed_total: Box<crate::infra::observability::Metric>,
    pub bytes_produced_total: Box<crate::infra::observability::Metric>,
    pub bytes_consumed_total: Box<crate::infra::observability::Metric>,
    pub active_connections: Box<crate::infra::observability::Metric>,
    pub request_latency_seconds: Box<crate::infra::observability::Metric>,
    pub topic_count: Box<crate::infra::observability::Metric>,
    pub partition_count: Box<crate::infra::observability::Metric>,
    pub consumer_group_count: Box<crate::infra::observability::Metric>,
    pub produce_requests_total: Box<crate::infra::observability::Metric>,
    pub fetch_requests_total: Box<crate::infra::observability::Metric>,
    pub metadata_requests_total: Box<crate::infra::observability::Metric>,
    pub errors_total: Box<crate::infra::observability::Metric>,
    pub broker_topic: BrokerTopicMetrics,
    pub request: RequestMetrics,
    pub socket_server: SocketServerMetrics,
    pub group_coordinator: GroupCoordinatorMetrics,
    pub log: LogMetrics,
    pub auth: AuthenticationMetrics,
    pub storage: StorageMetrics,
    pub schema_registry: SchemaRegistryMetrics,
    pub share_group: ShareGroupMetrics,
    pub grpc_gateway: GrpcGatewayMetrics,
    pub partition_detail: PartitionDetailMetrics,
    pub consumer_group_detail: ConsumerGroupDetailMetrics,
}
