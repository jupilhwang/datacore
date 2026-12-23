// S3 storage adapter with ETag-based concurrency control
module s3

import domain
import config as app_config
import service.port
import time
import crypto.md5
import sync
import sync.stdatomic

// NOTE: S3 client functions in s3_client.v; index types in partition_index.v;
// buffer types in buffer_manager.v; compaction in compaction.v
// NOTE: Topic CRUD in adapter_topic.v; record ops in adapter_record.v;
// consumer group/offset ops in adapter_group.v

// Configuration Constants

const max_topic_name_length = 255
const max_partition_count = 10000
const topic_cache_ttl = 3 * time.minute
const group_cache_ttl = 30 * time.second
const iceberg_cache_ttl = 5 * time.minute
const iceberg_cache_max_entries = 100
const record_overhead_bytes = 30
const fetch_size_multiplier = 2
const fetch_offset_estimate_divisor = 100
const max_offset_commit_buffer = 100
const max_offset_commit_concurrent = 50
const max_fetch_concurrent = 16

/// s3_capability defines the storage capabilities of the S3 adapter.
pub const s3_capability = domain.StorageCapability{
	name:                  's3'
	supports_multi_broker: true
	supports_transactions: true
	supports_compaction:   true
	is_persistent:         true
	is_distributed:        true
}

/// S3Config holds the S3 storage configuration.
pub struct S3Config {
pub mut:
	bucket_name    string = 'datacore-storage'
	region         string = 'us-east-1'
	endpoint       string
	access_key     string
	secret_key     string
	prefix         string = 'datacore/'
	max_retries    int    = 3
	retry_delay_ms int    = 100
	use_path_style bool   = true
	timezone       string = 'UTC'
	// Batch settings
	batch_timeout_ms int
	batch_max_bytes  i64
	// Flush threshold settings: skip flush when buffer < min_flush_bytes
	min_flush_bytes      int = 65536
	max_flush_skip_count int = 80
	// Compaction settings
	compaction_interval_ms int
	target_segment_bytes   i64
	index_cache_ttl_ms     int
	// Broker settings
	broker_id  i32
	cluster_id string = 'datacore-cluster'
	// Offset batch settings
	offset_batch_enabled         bool = true
	offset_flush_interval_ms     int  = 100
	offset_flush_threshold_count int  = 50
	// Index batch settings: accumulate N segments before writing index to S3
	index_batch_size        int = 5
	index_flush_interval_ms int = 500
	// Sync linger: batch acks=1/-1 produce requests within a short window
	// 0 = disabled (immediate per-request write); >0 = linger window in ms
	sync_linger_ms int
	// Server-side copy: use S3 Multipart Copy for compaction to avoid data transfer
	use_server_side_copy bool = true
}

/// S3CacheManager groups local cache maps and their associated locks.
struct S3CacheManager {
mut:
	topic_cache            map[string]CachedTopic
	topic_id_cache         map[string]string
	topic_id_reverse_cache map[string]string
	group_cache            map[string]CachedGroup
	offset_cache           map[string]map[string]i64
	topic_index_cache      map[string]CachedPartitionIndex
	topic_lock             sync.RwMutex
	group_lock             sync.RwMutex
	offset_lock            sync.RwMutex
}

/// S3MetricsCollector groups metrics data and its protective mutex.
struct S3MetricsCollector {
mut:
	data S3Metrics
	mu   sync.Mutex
}

/// S3OffsetBatcher groups offset batch buffers and their lock.
struct S3OffsetBatcher {
mut:
	buffers     map[string]OffsetGroupBuffer
	buffer_lock sync.Mutex
}

/// S3IcebergManager groups Iceberg writers, lock, and runtime config.
struct S3IcebergManager {
mut:
	writers map[string]&IcebergWriter
	mu      sync.RwMutex
	config  IcebergConfig
}

/// S3SyncLinger groups sync linger buffers and their lock.
struct S3SyncLinger {
mut:
	buffers map[string]SyncLingerBuffer
	mu      sync.Mutex
}

/// S3StorageAdapter implements the StoragePort for S3 storage.
@[heap]
pub struct S3StorageAdapter {
pub mut:
	config S3Config
mut:
	// Composed sub-structs
	cache             S3CacheManager
	metrics_collector S3MetricsCollector
	offset_batcher    S3OffsetBatcher
	iceberg           S3IcebergManager
	sync_linger       S3SyncLinger
	// Write buffering
	topic_partition_buffers map[string]TopicPartitionBuffer
	buffer_lock             sync.RwMutex
	index_update_lock       sync.Mutex
	is_flushing_flag        i64
	flush_skip_counts       map[string]int
	// Index batching
	pending_index_updates map[string][]LogSegment
	index_flush_counter   map[string]int
	index_flush_lock      sync.Mutex
	last_index_flush_at   i64
	// Worker lifecycle
	is_running_flag              i64
	worker_start_mu              sync.Mutex
	worker_wg                    sync.WaitGroup
	min_segment_count_to_compact int = 5
	// Partition append
	partition_append_locks map[string]&sync.Mutex
	partition_append_mu    sync.Mutex
	// SigV4 signing
	signing_key_cache CachedSigningKey
	signing_key_lock  sync.Mutex
}

/// CachedTopic holds cached topic information.
struct CachedTopic {
	meta      domain.TopicMetadata
	etag      string
	cached_at time.Time
}

/// CachedGroup holds cached group information.
struct CachedGroup {
	group     domain.ConsumerGroup
	etag      string
	cached_at time.Time
}

/// S3Metrics tracks metrics for S3 storage operations.
struct S3Metrics {
mut:
	// Flush metrics
	flush_count         i64
	flush_success_count i64
	flush_error_count   i64
	flush_total_ms      i64
	// Compaction metrics
	compaction_count         i64
	compaction_success_count i64
	compaction_error_count   i64
	compaction_total_ms      i64
	compaction_bytes_merged  i64
	// S3 API metrics
	s3_get_count    i64
	s3_put_count    i64
	s3_delete_count i64
	s3_list_count   i64
	s3_error_count  i64
	// Cache metrics
	cache_hit_count  i64
	cache_miss_count i64
	// Offset commit metrics
	offset_commit_count         i64
	offset_commit_success_count i64
	offset_commit_error_count   i64
	// Offset flush metrics
	offset_flush_count         i64
	offset_flush_success_count i64
	offset_flush_error_count   i64
	// Sync append metrics (acks != 0)
	sync_append_count         i64
	sync_append_success_count i64
	sync_append_error_count   i64
	sync_append_total_ms      i64
}

/// reset_metrics resets all metrics to zero.
fn (mut m S3Metrics) reset() {
	m.flush_count = 0
	m.flush_success_count = 0
	m.flush_error_count = 0
	m.flush_total_ms = 0
	m.compaction_count = 0
	m.compaction_success_count = 0
	m.compaction_error_count = 0
	m.compaction_total_ms = 0
	m.compaction_bytes_merged = 0
	m.s3_get_count = 0
	m.s3_put_count = 0
	m.s3_delete_count = 0
	m.s3_list_count = 0
	m.s3_error_count = 0
	m.cache_hit_count = 0
	m.cache_miss_count = 0
	m.offset_commit_count = 0
	m.offset_commit_success_count = 0
	m.offset_commit_error_count = 0
	m.sync_append_count = 0
	m.sync_append_success_count = 0
	m.sync_append_error_count = 0
	m.sync_append_total_ms = 0
}

/// get_summary returns a string summary of the metrics.
fn (m &S3Metrics) get_summary() string {
	flush_success_rate := if m.flush_count > 0 {
		f64(m.flush_success_count) / f64(m.flush_count) * 100.0
	} else {
		0.0
	}
	compaction_success_rate := if m.compaction_count > 0 {
		f64(m.compaction_success_count) / f64(m.compaction_count) * 100.0
	} else {
		0.0
	}
	cache_hit_rate := if m.cache_hit_count + m.cache_miss_count > 0 {
		f64(m.cache_hit_count) / f64(m.cache_hit_count + m.cache_miss_count) * 100.0
	} else {
		0.0
	}
	offset_commit_success_rate := if m.offset_commit_count > 0 {
		f64(m.offset_commit_success_count) / f64(m.offset_commit_count) * 100.0
	} else {
		0.0
	}
	sync_append_success_rate := if m.sync_append_count > 0 {
		f64(m.sync_append_success_count) / f64(m.sync_append_count) * 100.0
	} else {
		0.0
	}

	return '[S3 Metrics]
  Flush: ${m.flush_count} total, ${m.flush_success_count} success (${flush_success_rate:.1f}%), ${m.flush_total_ms}ms
  Compaction: ${m.compaction_count} total, ${m.compaction_success_count} success (${compaction_success_rate:.1f}%), ${m.compaction_bytes_merged} bytes merged, ${m.compaction_total_ms}ms
  S3 API: GET=${m.s3_get_count}, PUT=${m.s3_put_count}, DELETE=${m.s3_delete_count}, LIST=${m.s3_list_count}, errors=${m.s3_error_count}
  Cache: ${m.cache_hit_count} hits, ${m.cache_miss_count} misses (${cache_hit_rate:.1f}% hit rate)
  Offset Commit: ${m.offset_commit_count} total, ${m.offset_commit_success_count} success (${offset_commit_success_rate:.1f}%)
  Sync Append: ${m.sync_append_count} total, ${m.sync_append_success_count} success (${sync_append_success_rate:.1f}%), ${m.sync_append_total_ms}ms'
}

// Note: CachedPartitionIndex is defined in partition_index.v.

// S3 object key structure:
// {prefix}/topics/{topic_name}/metadata.json
// {prefix}/topics/{topic_name}/partitions/{partition}/log-{start_offset}-{end_offset}.bin
// {prefix}/topics/{topic_name}/partitions/{partition}/index.json
// {prefix}/groups/{group_id}/state.json
// {prefix}/offsets/{group_id}/{topic}:{partition}.json

/// new_s3_adapter creates a new S3 storage adapter.
fn new_s3_adapter(config S3Config) !&S3StorageAdapter {
	return &S3StorageAdapter{
		config:                  config
		cache:                   S3CacheManager{
			topic_cache:            map[string]CachedTopic{}
			topic_id_reverse_cache: map[string]string{}
			group_cache:            map[string]CachedGroup{}
			offset_cache:           map[string]map[string]i64{}
			topic_index_cache:      map[string]CachedPartitionIndex{}
		}
		offset_batcher:          S3OffsetBatcher{
			buffers: map[string]OffsetGroupBuffer{}
		}
		iceberg:                 S3IcebergManager{
			writers: map[string]&IcebergWriter{}
		}
		sync_linger:             S3SyncLinger{
			buffers: map[string]SyncLingerBuffer{}
		}
		topic_partition_buffers: map[string]TopicPartitionBuffer{}
		flush_skip_counts:       map[string]int{}
		pending_index_updates:   map[string][]LogSegment{}
		index_flush_counter:     map[string]int{}
	}
}

/// from_storage_config creates an S3Config from the application-level S3StorageConfig.
/// Centralizes the mapping to reduce drift risk between the two config structs.
/// Fields not present in S3StorageConfig (max_retries, retry_delay_ms, use_path_style,
/// broker_id) retain their S3Config defaults and must be set separately if needed.
fn from_storage_config(cfg app_config.S3StorageConfig) S3Config {
	return S3Config{
		bucket_name:                  cfg.bucket
		region:                       cfg.region
		endpoint:                     cfg.endpoint
		access_key:                   cfg.access_key
		secret_key:                   cfg.secret_key
		prefix:                       cfg.prefix
		timezone:                     cfg.timezone
		batch_timeout_ms:             cfg.batch_timeout_ms
		batch_max_bytes:              cfg.batch_max_bytes
		min_flush_bytes:              cfg.min_flush_bytes
		max_flush_skip_count:         cfg.max_flush_skip_count
		compaction_interval_ms:       cfg.compaction_interval_ms
		target_segment_bytes:         cfg.target_segment_bytes
		index_cache_ttl_ms:           cfg.index_cache_ttl_ms
		offset_batch_enabled:         cfg.offset_batch_enabled
		offset_flush_interval_ms:     cfg.offset_flush_interval_ms
		offset_flush_threshold_count: cfg.offset_flush_threshold_count
		index_batch_size:             cfg.index_batch_size
		index_flush_interval_ms:      cfg.index_flush_interval_ms
		sync_linger_ms:               cfg.sync_linger_ms
		use_server_side_copy:         cfg.use_server_side_copy
	}
}

/// new_s3_adapter_from_storage_config creates a new S3 storage adapter
/// from the application-level S3StorageConfig. Uses from_storage_config
/// to centralize the field mapping. broker_id and cluster_id are passed
/// separately because they originate from BrokerConfig, not S3StorageConfig.
pub fn new_s3_adapter_from_storage_config(s3_cfg app_config.S3StorageConfig, broker_id i32, cluster_id string) !&S3StorageAdapter {
	mut s3_config := from_storage_config(s3_cfg)
	s3_config.broker_id = broker_id
	s3_config.cluster_id = cluster_id
	return new_s3_adapter(s3_config)
}

/// set_iceberg_config sets the Iceberg runtime configuration.
/// Called from startup to inject config-package fields into the adapter.
pub fn (mut a S3StorageAdapter) set_iceberg_config(config IcebergConfig) {
	a.iceberg.config = config
}

/// health_check checks the storage health status.
pub fn (mut a S3StorageAdapter) health_check() !port.HealthStatus {
	// Attempt to list a small number of objects
	_ := a.list_objects(a.config.prefix) or { return .unhealthy }
	return .healthy
}

/// get_storage_capability returns storage capability information.
pub fn (a &S3StorageAdapter) get_storage_capability() domain.StorageCapability {
	return s3_capability
}

/// get_cluster_metadata_port returns the cluster metadata interface.
/// S3 supports multi-broker mode.
pub fn (mut a S3StorageAdapter) get_cluster_metadata_port() ?&port.ClusterMetadataPort {
	// Pass original adapter directly to use config copy + original pointer
	return new_s3_cluster_metadata_adapter(&a)
}

/// topic_metadata_key returns the S3 key for topic metadata.
fn (a &S3StorageAdapter) topic_metadata_key(name string) string {
	return '${a.config.prefix}topics/${name}/metadata.json'
}

/// partition_index_key returns the S3 key for a partition index.
fn (a &S3StorageAdapter) partition_index_key(topic string, partition int) string {
	return '${a.config.prefix}topics/${topic}/partitions/${partition}/index.json'
}

/// log_segment_key returns the S3 key for a log segment.
fn (a &S3StorageAdapter) log_segment_key(topic string, partition int, start i64, end i64) string {
	return '${a.config.prefix}topics/${topic}/partitions/${partition}/log-${start:016}-${end:016}.bin'
}

/// group_key returns the S3 key for a consumer group.
fn (a &S3StorageAdapter) group_key(group_id string) string {
	return '${a.config.prefix}groups/${group_id}/state.json'
}

/// offset_key returns the S3 key for an offset.
fn (a &S3StorageAdapter) offset_key(group_id string, topic string, partition int) string {
	return '${a.config.prefix}offsets/${group_id}/${topic}:${partition}.json'
}

/// share_partition_key returns the S3 key for a share partition state.
fn (a &S3StorageAdapter) share_partition_key(group_id string, topic string, partition int) string {
	return '${a.config.prefix}share-partitions/${group_id}/${topic}:${partition}.json'
}

// Moved to s3_client.v.

// Note: PartitionIndex, LogSegment, get_partition_index have been moved to partition_index.v.

// Note: StoredRecord and TopicPartitionBuffer are defined in s3_record_codec.v and buffer_manager.v.

// Note: async_flush_partition, flush_worker, flush_buffer_to_s3 have been moved to buffer_manager.v.

/// start_workers starts flush, compaction, and sync linger workers.
/// Also loads the persistent topic_id index on cold start.
pub fn (mut a S3StorageAdapter) start_workers() {
	// Mutex guard eliminates TOCTOU between load and store.
	// Workers use atomic load on is_running_flag in their hot loop.
	a.worker_start_mu.lock()
	defer {
		a.worker_start_mu.unlock()
	}
	if stdatomic.load_i64(&a.is_running_flag) == 1 {
		return
	}
	stdatomic.store_i64(&a.is_running_flag, 1)

	// Populate topic_id reverse cache from persistent S3 index
	a.populate_cache_from_topic_id_index()

	mut worker_count := 2
	if a.config.sync_linger_ms > 0 {
		worker_count = 3
	}
	a.worker_wg.add(worker_count)

	go a.flush_worker()
	go a.compaction_worker()
	if a.config.sync_linger_ms > 0 {
		go a.sync_linger_worker()
	}
}

/// stop_workers signals all background workers to stop.
/// Workers drain pending buffers before exiting (graceful shutdown).
/// Blocks until all workers have completed via WaitGroup.
fn (mut a S3StorageAdapter) stop_workers() {
	stdatomic.store_i64(&a.is_running_flag, 0)
	a.worker_wg.wait()
}

/// get_metrics returns the current metrics snapshot.
fn (mut a S3StorageAdapter) get_metrics() S3Metrics {
	a.metrics_collector.mu.@lock()
	defer {
		a.metrics_collector.mu.unlock()
	}
	return a.metrics_collector.data
}

/// get_metrics_summary returns the metrics summary string.
fn (mut a S3StorageAdapter) get_metrics_summary() string {
	a.metrics_collector.mu.@lock()
	defer {
		a.metrics_collector.mu.unlock()
	}
	return a.metrics_collector.data.get_summary()
}

/// reset_metrics resets all metrics to zero.
fn (mut a S3StorageAdapter) reset_metrics() {
	a.metrics_collector.mu.@lock()
	defer {
		a.metrics_collector.mu.unlock()
	}
	a.metrics_collector.data.reset()
}

// Note: compaction_worker, compact_all_partitions, compact_partition, merge_segments have been moved to compaction.v.

// Note: encode_stored_records and decode_stored_records have been moved to s3_record_codec.v.

/// generate_topic_id generates a topic_id from the topic name.
fn generate_topic_id(name string) []u8 {
	hash := md5.sum(name.bytes())
	return hash[0..16]
}

/// record_cache_hit increments the cache hit counter.
fn (mut a S3StorageAdapter) record_cache_hit() {
	stdatomic.add_i64(&a.metrics_collector.data.cache_hit_count, 1)
}

/// record_cache_miss increments the cache miss and S3 GET counters.
fn (mut a S3StorageAdapter) record_cache_miss() {
	stdatomic.add_i64(&a.metrics_collector.data.cache_miss_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.s3_get_count, 1)
}

/// record_sync_append_error increments the sync append error and S3 error counters.
fn (mut a S3StorageAdapter) record_sync_append_error() {
	stdatomic.add_i64(&a.metrics_collector.data.sync_append_error_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.s3_error_count, 1)
}

/// record_sync_append_put increments the S3 PUT and sync append counters.
fn (mut a S3StorageAdapter) record_sync_append_put() {
	stdatomic.add_i64(&a.metrics_collector.data.s3_put_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.sync_append_count, 1)
}

/// record_sync_append_index_error increments only the sync append error counter.
fn (mut a S3StorageAdapter) record_sync_append_index_error() {
	stdatomic.add_i64(&a.metrics_collector.data.sync_append_error_count, 1)
}

/// record_sync_append_success increments the success counter and accumulates elapsed time.
// NOTE: stdatomic.add_i64 delta parameter is int (i32), not i64.
// Individual elapsed_ms values are typically small (< 2^31 ms = ~24 days per call),
// so truncation of a single sample is acceptable. The i64 accumulator field
// (sync_append_total_ms) handles the cumulative sum without overflow.
fn (mut a S3StorageAdapter) record_sync_append_success(elapsed_ms i64) {
	stdatomic.add_i64(&a.metrics_collector.data.sync_append_success_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.sync_append_total_ms, int(elapsed_ms))
}

/// record_flush_start increments the flush count.
fn (mut a S3StorageAdapter) record_flush_start() {
	stdatomic.add_i64(&a.metrics_collector.data.flush_count, 1)
}

/// record_flush_error increments the flush error count.
fn (mut a S3StorageAdapter) record_flush_error() {
	stdatomic.add_i64(&a.metrics_collector.data.flush_error_count, 1)
}

/// record_flush_s3_error increments both flush error and S3 error counts.
fn (mut a S3StorageAdapter) record_flush_s3_error() {
	stdatomic.add_i64(&a.metrics_collector.data.flush_error_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.s3_error_count, 1)
}

/// record_flush_put increments the S3 PUT count for flush operations.
fn (mut a S3StorageAdapter) record_flush_put() {
	stdatomic.add_i64(&a.metrics_collector.data.s3_put_count, 1)
}

/// record_flush_success records flush success metrics.
fn (mut a S3StorageAdapter) record_flush_success(start_time time.Time) {
	elapsed_ms := time.since(start_time).milliseconds()
	stdatomic.add_i64(&a.metrics_collector.data.flush_success_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.flush_total_ms, int(elapsed_ms))
}

/// record_compaction_start increments the compaction count.
fn (mut a S3StorageAdapter) record_compaction_start() {
	stdatomic.add_i64(&a.metrics_collector.data.compaction_count, 1)
}

/// record_compaction_error increments the compaction error count.
fn (mut a S3StorageAdapter) record_compaction_error() {
	stdatomic.add_i64(&a.metrics_collector.data.compaction_error_count, 1)
}

/// record_compaction_success records compaction success metrics.
fn (mut a S3StorageAdapter) record_compaction_success(start_time time.Time, total_size i64) {
	elapsed_ms := time.since(start_time).milliseconds()
	stdatomic.add_i64(&a.metrics_collector.data.compaction_success_count, 1)
	stdatomic.add_i64(&a.metrics_collector.data.compaction_total_ms, int(elapsed_ms))
	stdatomic.add_i64(&a.metrics_collector.data.compaction_bytes_merged, int(total_size))
}

/// record_s3_error increments the S3 error count.
fn (mut a S3StorageAdapter) record_s3_error() {
	stdatomic.add_i64(&a.metrics_collector.data.s3_error_count, 1)
}

/// build_object_url constructs the full S3 URL for a given object key.
fn (a &S3StorageAdapter) build_object_url(key string) string {
	endpoint := a.get_endpoint()
	if a.config.use_path_style {
		return '${endpoint}/${a.config.bucket_name}/${key}'
	}
	return '${endpoint}/${key}'
}
