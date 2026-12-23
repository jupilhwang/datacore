// DataCore metrics constructors and record helpers.

use crate::infra::observability::metrics::{Metric, MetricType};

use crate::infra::observability::metrics_types::*;

use std::sync::Mutex;

fn mk(name: &str, help: &str, metric_type: MetricType) -> Box<Metric> {
    Box::new(Metric {
        name: name.to_string(),
        help: help.to_string(),
        metric_type,
        labels: std::collections::HashMap::new(),
        value: 0.0,
        count: 0,
        sum: 0.0,
        buckets: if matches!(metric_type, MetricType::histogram) {
            [
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]
            .iter()
            .map(|&b| crate::infra::observability::metrics::Bucket {
                upper_bound: b,
                count: 0,
            })
            .collect()
        } else {
            Vec::new()
        },
        mu: Mutex::new(()),
    })
}

pub fn new_broker_topic_metrics() -> BrokerTopicMetrics {
    BrokerTopicMetrics {
        messages_in_per_sec: mk(
            "datacore_broker_topic_metrics_messages_in_per_sec",
            "messages_in_per_sec",
            MetricType::gauge,
        ),
        bytes_in_per_sec: mk(
            "datacore_broker_topic_metrics_bytes_in_per_sec",
            "bytes_in_per_sec",
            MetricType::histogram,
        ),
        bytes_out_per_sec: mk(
            "datacore_broker_topic_metrics_bytes_out_per_sec",
            "bytes_out_per_sec",
            MetricType::histogram,
        ),
        bytes_rejected_per_sec: mk(
            "datacore_broker_topic_metrics_bytes_rejected_per_sec",
            "bytes_rejected_per_sec",
            MetricType::histogram,
        ),
        total_produce_requests_per_sec: mk(
            "datacore_broker_topic_metrics_total_produce_requests_per_sec",
            "total_produce_requests_per_sec",
            MetricType::counter,
        ),
        total_fetch_requests_per_sec: mk(
            "datacore_broker_topic_metrics_total_fetch_requests_per_sec",
            "total_fetch_requests_per_sec",
            MetricType::counter,
        ),
        failed_produce_requests_per_sec: mk(
            "datacore_broker_topic_metrics_failed_produce_requests_per_sec",
            "failed_produce_requests_per_sec",
            MetricType::counter,
        ),
        failed_fetch_requests_per_sec: mk(
            "datacore_broker_topic_metrics_failed_fetch_requests_per_sec",
            "failed_fetch_requests_per_sec",
            MetricType::counter,
        ),
        invalid_magic_number_records_per_sec: mk(
            "datacore_broker_topic_metrics_invalid_magic_number_records_per_sec",
            "invalid_magic_number_records_per_sec",
            MetricType::gauge,
        ),
        invalid_message_crc_records_per_sec: mk(
            "datacore_broker_topic_metrics_invalid_message_crc_records_per_sec",
            "invalid_message_crc_records_per_sec",
            MetricType::gauge,
        ),
        invalid_offset_or_sequence_per_sec: mk(
            "datacore_broker_topic_metrics_invalid_offset_or_sequence_per_sec",
            "invalid_offset_or_sequence_per_sec",
            MetricType::gauge,
        ),
    }
}

pub fn new_request_metrics() -> RequestMetrics {
    RequestMetrics {
        requests_per_sec: mk(
            "datacore_request_metrics_requests_per_sec",
            "requests_per_sec",
            MetricType::counter,
        ),
        errors_per_sec: mk(
            "datacore_request_metrics_errors_per_sec",
            "errors_per_sec",
            MetricType::counter,
        ),
        request_bytes: mk(
            "datacore_request_metrics_request_bytes",
            "request_bytes",
            MetricType::histogram,
        ),
        response_bytes: mk(
            "datacore_request_metrics_response_bytes",
            "response_bytes",
            MetricType::histogram,
        ),
        total_time_ms: mk(
            "datacore_request_metrics_total_time_ms",
            "total_time_ms",
            MetricType::counter,
        ),
        request_queue_time_ms: mk(
            "datacore_request_metrics_request_queue_time_ms",
            "request_queue_time_ms",
            MetricType::histogram,
        ),
        local_time_ms: mk(
            "datacore_request_metrics_local_time_ms",
            "local_time_ms",
            MetricType::histogram,
        ),
        response_queue_time_ms: mk(
            "datacore_request_metrics_response_queue_time_ms",
            "response_queue_time_ms",
            MetricType::histogram,
        ),
        response_send_time_ms: mk(
            "datacore_request_metrics_response_send_time_ms",
            "response_send_time_ms",
            MetricType::histogram,
        ),
        request_queue_size: mk(
            "datacore_request_metrics_request_queue_size",
            "request_queue_size",
            MetricType::gauge,
        ),
    }
}

pub fn new_socket_server_metrics() -> SocketServerMetrics {
    SocketServerMetrics {
        connections_total: mk(
            "datacore_socket_server_metrics_connections_total",
            "connections_total",
            MetricType::counter,
        ),
        connections_active: mk(
            "datacore_socket_server_metrics_connections_active",
            "connections_active",
            MetricType::gauge,
        ),
        connections_creation_rate: mk(
            "datacore_socket_server_metrics_connections_creation_rate",
            "connections_creation_rate",
            MetricType::gauge,
        ),
        connections_close_rate: mk(
            "datacore_socket_server_metrics_connections_close_rate",
            "connections_close_rate",
            MetricType::gauge,
        ),
        connections_rejected: mk(
            "datacore_socket_server_metrics_connections_rejected",
            "connections_rejected",
            MetricType::gauge,
        ),
        network_processor_avg_idle_percent: mk(
            "datacore_socket_server_metrics_network_processor_avg_idle_percent",
            "network_processor_avg_idle_percent",
            MetricType::gauge,
        ),
        expired_connections_killed_count: mk(
            "datacore_socket_server_metrics_expired_connections_killed_count",
            "expired_connections_killed_count",
            MetricType::counter,
        ),
        bytes_received_total: mk(
            "datacore_socket_server_metrics_bytes_received_total",
            "bytes_received_total",
            MetricType::counter,
        ),
        bytes_sent_total: mk(
            "datacore_socket_server_metrics_bytes_sent_total",
            "bytes_sent_total",
            MetricType::counter,
        ),
    }
}

pub fn new_group_coordinator_metrics() -> GroupCoordinatorMetrics {
    GroupCoordinatorMetrics {
        num_partitions_loading: mk(
            "datacore_group_coordinator_metrics_num_partitions_loading",
            "num_partitions_loading",
            MetricType::gauge,
        ),
        num_partitions_active: mk(
            "datacore_group_coordinator_metrics_num_partitions_active",
            "num_partitions_active",
            MetricType::gauge,
        ),
        num_partitions_failed: mk(
            "datacore_group_coordinator_metrics_num_partitions_failed",
            "num_partitions_failed",
            MetricType::gauge,
        ),
        partition_load_time_max: mk(
            "datacore_group_coordinator_metrics_partition_load_time_max",
            "partition_load_time_max",
            MetricType::gauge,
        ),
        partition_load_time_avg: mk(
            "datacore_group_coordinator_metrics_partition_load_time_avg",
            "partition_load_time_avg",
            MetricType::gauge,
        ),
        event_queue_size: mk(
            "datacore_group_coordinator_metrics_event_queue_size",
            "event_queue_size",
            MetricType::gauge,
        ),
        event_queue_time_ms: mk(
            "datacore_group_coordinator_metrics_event_queue_time_ms",
            "event_queue_time_ms",
            MetricType::histogram,
        ),
        event_processing_time_ms: mk(
            "datacore_group_coordinator_metrics_event_processing_time_ms",
            "event_processing_time_ms",
            MetricType::histogram,
        ),
        group_count_consumer: mk(
            "datacore_group_coordinator_metrics_group_count_consumer",
            "group_count_consumer",
            MetricType::counter,
        ),
        group_count_classic: mk(
            "datacore_group_coordinator_metrics_group_count_classic",
            "group_count_classic",
            MetricType::counter,
        ),
        consumer_group_count_empty: mk(
            "datacore_group_coordinator_metrics_consumer_group_count_empty",
            "consumer_group_count_empty",
            MetricType::counter,
        ),
        consumer_group_count_assigning: mk(
            "datacore_group_coordinator_metrics_consumer_group_count_assigning",
            "consumer_group_count_assigning",
            MetricType::counter,
        ),
        consumer_group_count_reconciling: mk(
            "datacore_group_coordinator_metrics_consumer_group_count_reconciling",
            "consumer_group_count_reconciling",
            MetricType::counter,
        ),
        consumer_group_count_stable: mk(
            "datacore_group_coordinator_metrics_consumer_group_count_stable",
            "consumer_group_count_stable",
            MetricType::counter,
        ),
        consumer_group_count_dead: mk(
            "datacore_group_coordinator_metrics_consumer_group_count_dead",
            "consumer_group_count_dead",
            MetricType::counter,
        ),
        classic_group_count_preparing_rebalance: mk(
            "datacore_group_coordinator_metrics_classic_group_count_preparing_rebalance",
            "classic_group_count_preparing_rebalance",
            MetricType::counter,
        ),
        classic_group_count_completing_rebalance: mk(
            "datacore_group_coordinator_metrics_classic_group_count_completing_rebalance",
            "classic_group_count_completing_rebalance",
            MetricType::counter,
        ),
        classic_group_count_stable: mk(
            "datacore_group_coordinator_metrics_classic_group_count_stable",
            "classic_group_count_stable",
            MetricType::counter,
        ),
        classic_group_count_dead: mk(
            "datacore_group_coordinator_metrics_classic_group_count_dead",
            "classic_group_count_dead",
            MetricType::counter,
        ),
        classic_group_count_empty: mk(
            "datacore_group_coordinator_metrics_classic_group_count_empty",
            "classic_group_count_empty",
            MetricType::counter,
        ),
        consumer_group_rebalance_rate: mk(
            "datacore_group_coordinator_metrics_consumer_group_rebalance_rate",
            "consumer_group_rebalance_rate",
            MetricType::gauge,
        ),
        consumer_group_rebalance_count: mk(
            "datacore_group_coordinator_metrics_consumer_group_rebalance_count",
            "consumer_group_rebalance_count",
            MetricType::counter,
        ),
        classic_group_rebalance_rate: mk(
            "datacore_group_coordinator_metrics_classic_group_rebalance_rate",
            "classic_group_rebalance_rate",
            MetricType::gauge,
        ),
        classic_group_rebalance_count: mk(
            "datacore_group_coordinator_metrics_classic_group_rebalance_count",
            "classic_group_rebalance_count",
            MetricType::counter,
        ),
        num_offsets: mk(
            "datacore_group_coordinator_metrics_num_offsets",
            "num_offsets",
            MetricType::gauge,
        ),
        offset_commit_rate: mk(
            "datacore_group_coordinator_metrics_offset_commit_rate",
            "offset_commit_rate",
            MetricType::gauge,
        ),
        offset_commit_count: mk(
            "datacore_group_coordinator_metrics_offset_commit_count",
            "offset_commit_count",
            MetricType::counter,
        ),
        offset_expiration_rate: mk(
            "datacore_group_coordinator_metrics_offset_expiration_rate",
            "offset_expiration_rate",
            MetricType::gauge,
        ),
        offset_expiration_count: mk(
            "datacore_group_coordinator_metrics_offset_expiration_count",
            "offset_expiration_count",
            MetricType::counter,
        ),
    }
}

pub fn new_log_metrics() -> LogMetrics {
    LogMetrics {
        log_start_offset: mk(
            "datacore_log_metrics_log_start_offset",
            "log_start_offset",
            MetricType::gauge,
        ),
        log_end_offset: mk(
            "datacore_log_metrics_log_end_offset",
            "log_end_offset",
            MetricType::gauge,
        ),
        size_bytes: mk(
            "datacore_log_metrics_size_bytes",
            "size_bytes",
            MetricType::histogram,
        ),
        num_log_segments: mk(
            "datacore_log_metrics_num_log_segments",
            "num_log_segments",
            MetricType::gauge,
        ),
        log_flush_rate_and_time_ms: mk(
            "datacore_log_metrics_log_flush_rate_and_time_ms",
            "log_flush_rate_and_time_ms",
            MetricType::histogram,
        ),
        offline_log_directory_count: mk(
            "datacore_log_metrics_offline_log_directory_count",
            "offline_log_directory_count",
            MetricType::counter,
        ),
    }
}

pub fn new_auth_metrics() -> AuthenticationMetrics {
    AuthenticationMetrics {
        successful_authentication_total: mk(
            "datacore_authentication_metrics_successful_authentication_total",
            "successful_authentication_total",
            MetricType::counter,
        ),
        successful_authentication_rate: mk(
            "datacore_authentication_metrics_successful_authentication_rate",
            "successful_authentication_rate",
            MetricType::gauge,
        ),
        failed_authentication_total: mk(
            "datacore_authentication_metrics_failed_authentication_total",
            "failed_authentication_total",
            MetricType::counter,
        ),
        failed_authentication_rate: mk(
            "datacore_authentication_metrics_failed_authentication_rate",
            "failed_authentication_rate",
            MetricType::gauge,
        ),
        successful_reauthentication_total: mk(
            "datacore_authentication_metrics_successful_reauthentication_total",
            "successful_reauthentication_total",
            MetricType::counter,
        ),
        failed_reauthentication_total: mk(
            "datacore_authentication_metrics_failed_reauthentication_total",
            "failed_reauthentication_total",
            MetricType::counter,
        ),
        reauthentication_latency_avg: mk(
            "datacore_authentication_metrics_reauthentication_latency_avg",
            "reauthentication_latency_avg",
            MetricType::histogram,
        ),
        reauthentication_latency_max: mk(
            "datacore_authentication_metrics_reauthentication_latency_max",
            "reauthentication_latency_max",
            MetricType::histogram,
        ),
    }
}

pub fn new_storage_metrics() -> StorageMetrics {
    StorageMetrics {
        storage_append_total: mk(
            "datacore_storage_metrics_storage_append_total",
            "storage_append_total",
            MetricType::counter,
        ),
        storage_append_latency: mk(
            "datacore_storage_metrics_storage_append_latency",
            "storage_append_latency",
            MetricType::histogram,
        ),
        storage_fetch_total: mk(
            "datacore_storage_metrics_storage_fetch_total",
            "storage_fetch_total",
            MetricType::counter,
        ),
        storage_fetch_latency: mk(
            "datacore_storage_metrics_storage_fetch_latency",
            "storage_fetch_latency",
            MetricType::histogram,
        ),
        storage_delete_total: mk(
            "datacore_storage_metrics_storage_delete_total",
            "storage_delete_total",
            MetricType::counter,
        ),
        storage_bytes_total: mk(
            "datacore_storage_metrics_storage_bytes_total",
            "storage_bytes_total",
            MetricType::counter,
        ),
        storage_records_total: mk(
            "datacore_storage_metrics_storage_records_total",
            "storage_records_total",
            MetricType::counter,
        ),
        remote_fetch_bytes_per_sec: mk(
            "datacore_storage_metrics_remote_fetch_bytes_per_sec",
            "remote_fetch_bytes_per_sec",
            MetricType::histogram,
        ),
        remote_fetch_requests_per_sec: mk(
            "datacore_storage_metrics_remote_fetch_requests_per_sec",
            "remote_fetch_requests_per_sec",
            MetricType::counter,
        ),
        remote_fetch_errors_per_sec: mk(
            "datacore_storage_metrics_remote_fetch_errors_per_sec",
            "remote_fetch_errors_per_sec",
            MetricType::counter,
        ),
        remote_copy_bytes_per_sec: mk(
            "datacore_storage_metrics_remote_copy_bytes_per_sec",
            "remote_copy_bytes_per_sec",
            MetricType::histogram,
        ),
        remote_copy_requests_per_sec: mk(
            "datacore_storage_metrics_remote_copy_requests_per_sec",
            "remote_copy_requests_per_sec",
            MetricType::counter,
        ),
        remote_copy_errors_per_sec: mk(
            "datacore_storage_metrics_remote_copy_errors_per_sec",
            "remote_copy_errors_per_sec",
            MetricType::counter,
        ),
        remote_copy_lag_bytes: mk(
            "datacore_storage_metrics_remote_copy_lag_bytes",
            "remote_copy_lag_bytes",
            MetricType::histogram,
        ),
        remote_delete_requests_per_sec: mk(
            "datacore_storage_metrics_remote_delete_requests_per_sec",
            "remote_delete_requests_per_sec",
            MetricType::counter,
        ),
        remote_delete_errors_per_sec: mk(
            "datacore_storage_metrics_remote_delete_errors_per_sec",
            "remote_delete_errors_per_sec",
            MetricType::counter,
        ),
    }
}

pub fn new_schema_registry_metrics() -> SchemaRegistryMetrics {
    SchemaRegistryMetrics {
        schemas_total: mk(
            "datacore_schema_registry_metrics_schemas_total",
            "schemas_total",
            MetricType::counter,
        ),
        subjects_total: mk(
            "datacore_schema_registry_metrics_subjects_total",
            "subjects_total",
            MetricType::counter,
        ),
        schema_versions_total: mk(
            "datacore_schema_registry_metrics_schema_versions_total",
            "schema_versions_total",
            MetricType::counter,
        ),
        schema_compatibility_checks: mk(
            "datacore_schema_registry_metrics_schema_compatibility_checks",
            "schema_compatibility_checks",
            MetricType::gauge,
        ),
        schema_validation_errors: mk(
            "datacore_schema_registry_metrics_schema_validation_errors",
            "schema_validation_errors",
            MetricType::counter,
        ),
    }
}

pub fn new_share_group_metrics() -> ShareGroupMetrics {
    ShareGroupMetrics {
        acquired: mk(
            "datacore_share_group_metrics_acquired",
            "acquired",
            MetricType::gauge,
        ),
        acked: mk(
            "datacore_share_group_metrics_acked",
            "acked",
            MetricType::gauge,
        ),
        released: mk(
            "datacore_share_group_metrics_released",
            "released",
            MetricType::gauge,
        ),
        rejected: mk(
            "datacore_share_group_metrics_rejected",
            "rejected",
            MetricType::gauge,
        ),
        active_sessions: mk(
            "datacore_share_group_metrics_active_sessions",
            "active_sessions",
            MetricType::gauge,
        ),
    }
}

pub fn new_grpc_gateway_metrics() -> GrpcGatewayMetrics {
    GrpcGatewayMetrics {
        requests_total: mk(
            "datacore_grpc_gateway_metrics_requests_total",
            "requests_total",
            MetricType::counter,
        ),
        latency_seconds: mk(
            "datacore_grpc_gateway_metrics_latency_seconds",
            "latency_seconds",
            MetricType::histogram,
        ),
        errors_total: mk(
            "datacore_grpc_gateway_metrics_errors_total",
            "errors_total",
            MetricType::counter,
        ),
        active_connections: mk(
            "datacore_grpc_gateway_metrics_active_connections",
            "active_connections",
            MetricType::gauge,
        ),
    }
}

pub fn new_partition_detail_metrics() -> PartitionDetailMetrics {
    PartitionDetailMetrics {
        log_size: mk(
            "datacore_partition_detail_metrics_log_size",
            "log_size",
            MetricType::gauge,
        ),
        current_offset: mk(
            "datacore_partition_detail_metrics_current_offset",
            "current_offset",
            MetricType::gauge,
        ),
        lag: mk(
            "datacore_partition_detail_metrics_lag",
            "lag",
            MetricType::gauge,
        ),
    }
}

pub fn new_consumer_group_detail_metrics() -> ConsumerGroupDetailMetrics {
    ConsumerGroupDetailMetrics {
        members: mk(
            "datacore_consumer_group_detail_metrics_members",
            "members",
            MetricType::gauge,
        ),
        lag: mk(
            "datacore_consumer_group_detail_metrics_lag",
            "lag",
            MetricType::gauge,
        ),
    }
}

pub fn new_datacore_metrics() -> DataCoreMetrics {
    DataCoreMetrics {
        messages_produced_total: mk(
            "datacore_messages_produced_total",
            "messages_produced_total",
            MetricType::counter,
        ),
        messages_consumed_total: mk(
            "datacore_messages_consumed_total",
            "messages_consumed_total",
            MetricType::counter,
        ),
        bytes_produced_total: mk(
            "datacore_bytes_produced_total",
            "bytes_produced_total",
            MetricType::counter,
        ),
        bytes_consumed_total: mk(
            "datacore_bytes_consumed_total",
            "bytes_consumed_total",
            MetricType::counter,
        ),
        active_connections: mk(
            "datacore_active_connections",
            "active_connections",
            MetricType::gauge,
        ),
        request_latency_seconds: mk(
            "datacore_request_latency_seconds",
            "request_latency_seconds",
            MetricType::histogram,
        ),
        topic_count: mk("datacore_topic_count", "topic_count", MetricType::counter),
        partition_count: mk(
            "datacore_partition_count",
            "partition_count",
            MetricType::counter,
        ),
        consumer_group_count: mk(
            "datacore_consumer_group_count",
            "consumer_group_count",
            MetricType::counter,
        ),
        produce_requests_total: mk(
            "datacore_produce_requests_total",
            "produce_requests_total",
            MetricType::counter,
        ),
        fetch_requests_total: mk(
            "datacore_fetch_requests_total",
            "fetch_requests_total",
            MetricType::counter,
        ),
        metadata_requests_total: mk(
            "datacore_metadata_requests_total",
            "metadata_requests_total",
            MetricType::counter,
        ),
        errors_total: mk("datacore_errors_total", "errors_total", MetricType::counter),
        broker_topic: new_broker_topic_metrics(),
        request: new_request_metrics(),
        socket_server: new_socket_server_metrics(),
        group_coordinator: new_group_coordinator_metrics(),
        log: new_log_metrics(),
        auth: new_auth_metrics(),
        storage: new_storage_metrics(),
        schema_registry: new_schema_registry_metrics(),
        share_group: new_share_group_metrics(),
        grpc_gateway: new_grpc_gateway_metrics(),
        partition_detail: new_partition_detail_metrics(),
        consumer_group_detail: new_consumer_group_detail_metrics(),
    }
}

impl crate::infra::observability::metrics_types::DataCoreMetrics {
    pub fn record_produce(
        &mut self,
        _topic: String,
        bytes: i64,
        records: isize,
        success: bool,
        latency_ms: f64,
    ) {
        self.messages_produced_total.inc_by(records as f64);
        self.bytes_produced_total.inc_by(bytes as f64);
        self.produce_requests_total.inc();
        self.broker_topic.messages_in_per_sec.set(records as f64);
        self.broker_topic.bytes_in_per_sec.set(bytes as f64);
        self.broker_topic.total_produce_requests_per_sec.inc();
        if !success {
            self.errors_total.inc();
            self.broker_topic.failed_produce_requests_per_sec.inc();
        }
        self.request.total_time_ms.observe(latency_ms);
        self.request.local_time_ms.observe(latency_ms);
    }
    pub fn record_fetch(
        &mut self,
        _topic: String,
        bytes: i64,
        records: isize,
        success: bool,
        latency_ms: f64,
    ) {
        self.messages_consumed_total.inc_by(records as f64);
        self.bytes_consumed_total.inc_by(bytes as f64);
        self.fetch_requests_total.inc();
        self.broker_topic.bytes_out_per_sec.set(bytes as f64);
        self.broker_topic.total_fetch_requests_per_sec.inc();
        if !success {
            self.errors_total.inc();
            self.broker_topic.failed_fetch_requests_per_sec.inc();
        }
        self.request.total_time_ms.observe(latency_ms);
    }
    pub fn record_connection_open(&mut self) {
        self.active_connections.inc();
        self.socket_server.connections_active.inc();
        self.socket_server.connections_total.inc();
        self.socket_server.connections_creation_rate.inc();
    }
    pub fn record_connection_close(&mut self) {
        self.active_connections.dec();
        self.socket_server.connections_active.dec();
        self.socket_server.connections_close_rate.inc();
    }
    pub fn record_connection_rejected(&mut self) {
        self.socket_server.connections_rejected.inc();
    }
    pub fn record_auth_success(&mut self) {
        self.auth.successful_authentication_total.inc();
        self.auth.successful_authentication_rate.inc();
    }
    pub fn record_auth_failure(&mut self) {
        self.auth.failed_authentication_total.inc();
        self.auth.failed_authentication_rate.inc();
    }
    pub fn record_group_state(&mut self, protocol: String, state: String, delta: isize) {
        let d = delta as f64;
        if protocol == "consumer" {
            match state.as_str() {
                "empty" => self.group_coordinator.consumer_group_count_empty.inc_by(d),
                "assigning" => self
                    .group_coordinator
                    .consumer_group_count_assigning
                    .inc_by(d),
                "reconciling" => self
                    .group_coordinator
                    .consumer_group_count_reconciling
                    .inc_by(d),
                "stable" => self.group_coordinator.consumer_group_count_stable.inc_by(d),
                "dead" => self.group_coordinator.consumer_group_count_dead.inc_by(d),
                _ => {}
            }
        } else {
            match state.as_str() {
                "preparing_rebalance" => self
                    .group_coordinator
                    .classic_group_count_preparing_rebalance
                    .inc_by(d),
                "completing_rebalance" => self
                    .group_coordinator
                    .classic_group_count_completing_rebalance
                    .inc_by(d),
                "stable" => self.group_coordinator.classic_group_count_stable.inc_by(d),
                "dead" => self.group_coordinator.classic_group_count_dead.inc_by(d),
                "empty" => self.group_coordinator.classic_group_count_empty.inc_by(d),
                _ => {}
            }
        }
    }
    pub fn record_offset_commit(&mut self) {
        self.group_coordinator.offset_commit_count.inc();
        self.group_coordinator.offset_commit_rate.inc();
    }
    pub fn record_storage_append(&mut self, _bytes: i64, latency_seconds: f64) {
        self.storage.storage_append_total.inc();
        self.storage.storage_append_latency.observe(latency_seconds);
    }
    pub fn record_storage_fetch(&mut self, _bytes: i64, latency_seconds: f64) {
        self.storage.storage_fetch_total.inc();
        self.storage.storage_fetch_latency.observe(latency_seconds);
    }
    pub fn record_request_timing(
        &mut self,
        queue_time_ms: f64,
        local_time_ms: f64,
        response_queue_time_ms: f64,
        send_time_ms: f64,
    ) {
        self.request.request_queue_time_ms.observe(queue_time_ms);
        self.request.local_time_ms.observe(local_time_ms);
        self.request
            .response_queue_time_ms
            .observe(response_queue_time_ms);
        self.request.response_send_time_ms.observe(send_time_ms);
        self.request
            .total_time_ms
            .observe(queue_time_ms + local_time_ms + response_queue_time_ms + send_time_ms);
    }
    pub fn update_gauges(
        &mut self,
        topics: isize,
        partitions: isize,
        groups: isize,
        storage_bytes: i64,
    ) {
        self.topic_count.set(topics as f64);
        self.partition_count.set(partitions as f64);
        self.consumer_group_count.set(groups as f64);
        self.storage.storage_bytes_total.set(storage_bytes as f64);
    }
    pub fn record_share_group_acquire(&mut self, count: isize) {
        self.share_group.acquired.inc_by(count as f64);
    }
    pub fn record_share_group_ack(&mut self, count: isize) {
        self.share_group.acked.inc_by(count as f64);
    }
    pub fn record_share_group_release(&mut self, count: isize) {
        self.share_group.released.inc_by(count as f64);
    }
    pub fn record_share_group_reject(&mut self, count: isize) {
        self.share_group.rejected.inc_by(count as f64);
    }
    pub fn update_share_group_sessions(&mut self, count: isize) {
        self.share_group.active_sessions.set(count as f64);
    }
    pub fn record_grpc_request(&mut self, success: bool, latency_seconds: f64) {
        self.grpc_gateway.requests_total.inc();
        self.grpc_gateway.latency_seconds.observe(latency_seconds);
        if !success {
            self.grpc_gateway.errors_total.inc();
        }
    }
    pub fn update_grpc_connections(&mut self, count: isize) {
        self.grpc_gateway.active_connections.set(count as f64);
    }
    pub fn update_partition_metrics(&mut self, log_size: i64, current_offset: i64, lag: i64) {
        self.partition_detail.log_size.set(log_size as f64);
        self.partition_detail
            .current_offset
            .set(current_offset as f64);
        self.partition_detail.lag.set(lag as f64);
    }
    pub fn update_consumer_group_metrics(&mut self, members: isize, lag: i64) {
        self.consumer_group_detail.members.set(members as f64);
        self.consumer_group_detail.lag.set(lag as f64);
    }
}
