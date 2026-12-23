use {
	std::{
		collections::{BTreeMap, BTreeSet},
		net::Ipv4Addr,
		path::PathBuf,
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_uri::Uri,
};

mod validate;

pub use tangram_sandbox::ip::Range as IpRange;

#[derive(Clone, derive_more::Debug)]
pub struct Config {
	pub access: tg::server::Access,

	pub advanced: Advanced,

	pub archive: Option<Archive>,

	pub authentication: Authentication,

	pub authorization: Authorization,

	pub billing: Option<Billing>,

	pub cache: Cache,

	pub checkin: Checkin,

	pub checkout: Checkout,

	pub checkouts: bool,

	pub control: Control,

	pub database: Database,

	pub directory: Option<PathBuf>,

	pub http: Http,

	pub index: Index,

	pub indexer: Indexer,

	pub instance: Option<String>,

	pub manager: Option<tg::server::Manager>,

	pub messenger: Messenger,

	pub object: Object,

	pub pagination: Pagination,

	pub primary_region: Option<String>,

	pub process: Process,

	pub progress: Progress,

	pub read: Read,

	pub region: Option<String>,

	pub region_client: Client,

	#[debug(skip)]
	pub region_secret: Option<String>,

	pub regions: Option<Vec<Region>>,

	pub remote_cache: RemoteCache,

	pub remote_client: Client,

	pub remotes: Option<BTreeMap<String, Remote>>,

	pub roles: BTreeSet<Role>,

	pub runner: Runner,

	pub scheduler: Scheduler,

	pub sandbox: Sandbox,

	pub secrets: Secrets,

	pub sync: Sync,

	pub usage: Usage,

	pub verification: Verification,

	pub version: Option<String>,

	pub vfs: Option<Vfs>,

	pub watch: Option<Watch>,

	pub write: Write,
}

#[derive(Clone, Debug)]
pub enum Archive {
	S3(S3Archive),
}

#[derive(Clone, derive_more::Debug)]
pub struct S3Archive {
	pub access_key: String,

	pub bucket: String,

	pub connect_timeout: Duration,

	pub endpoint: Uri,

	pub express: bool,

	pub path_style: bool,

	pub pool: ArchivePool,

	pub reconnect: Reconnect,

	pub region: String,

	pub request_timeout: Duration,

	pub retry: Retry,

	#[debug(skip)]
	pub secret_key: String,

	pub session_refresh_buffer: Duration,
}

#[derive(Clone, Copy, Debug)]
pub struct ArchivePool {
	pub max: usize,
	pub min: usize,
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug)]
pub enum CapacityThreshold {
	Bytes(CapacityThresholdDirection<u64>),

	Ratio(CapacityThresholdDirection<f64>),
}

#[derive(Clone, Debug)]
pub enum CapacityThresholdDirection<T> {
	Above(CapacityThresholdAbove<T>),

	Below(CapacityThresholdBelow<T>),
}

#[derive(Clone, Debug)]
pub struct CapacityThresholdAbove<T> {
	pub start_above: T,
	pub stop_at: T,
}

#[derive(Clone, Debug)]
pub struct CapacityThresholdBelow<T> {
	pub start_below: T,
	pub stop_at: T,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Role {
	Api,

	Indexer,

	Runner,

	Scheduler,
}

#[derive(Clone, Debug)]
pub struct Advanced {
	pub checkpoints: bool,
	pub clock: Option<Clock>,
	pub disable_version_check: bool,
	pub internal_error_locations: bool,
	pub multi_server: bool,
	pub preserve_temp_directories: bool,
	pub version_check_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct Clock {
	pub start: jiff::Timestamp,
}

#[derive(Clone, Debug, Default)]
pub struct Authentication {
	pub anonymous_ownership: Option<bool>,
	pub cache: AuthenticationCache,
	pub root: RootAuthentication,
	pub tokens: TokenStrings,
	pub users: Option<UserAuthentication>,
}

#[derive(Clone, Debug)]
pub struct AuthenticationCache {
	pub capacity: u64,
	pub time_to_live: Duration,
}

#[derive(Clone, Default, PartialEq, derive_more::Debug)]
pub struct RootAuthentication {
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TokenStrings {
	pub secrets: AuthenticationSecrets,
	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct UserAuthentication {
	pub interval: Duration,
	pub providers: AuthenticationProviders,
	pub time_to_live: Duration,
	pub web_url: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct AuthenticationProviders {
	pub github: Option<Github>,
	pub insecure: Option<Insecure>,
}

#[derive(Clone, Debug, Default)]
pub struct Insecure {}

#[derive(Clone, derive_more::Debug)]
pub struct Github {
	pub auth_url: String,

	pub client_id: String,

	#[debug(skip)]
	pub client_secret: String,

	pub redirect_url: String,

	pub token_url: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Authorization {
	pub cache: AuthorizationCache,
	pub objects: bool,
	pub processes: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AuthorizationCache {
	pub batch_size: usize,
	pub batch_timeout: Duration,
	pub capacity: u64,
	pub channel_capacity: usize,
	pub named_time_to_live: Duration,
	pub time_to_live: Duration,
}

/// The keys that encrypt secret values at rest. The first key encrypts new values, and every key decrypts.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Secrets {
	pub keys: Vec<SecretKey>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SecretKey {
	pub algorithm: SecretAlgorithm,
	pub id: String,
	pub path: PathBuf,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SecretAlgorithm {
	#[default]
	Aes256Gcm,
}

#[derive(Clone, Debug)]
pub struct Billing {
	pub stripe: tangram_billing_stripe::Config,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Verification {
	pub permissions: VerificationPermissions,
	pub write_retry: Retry,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VerificationPermissions {
	pub delay: Duration,
	pub final_: PermissionSearches,
	pub initial: PermissionSearches,
	pub max_ancestors: usize,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PermissionSearches {
	pub ancestor: PermissionSearch,
	pub descendant: PermissionSearch,
	pub subtree: PermissionSubtree,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PermissionSearch {
	pub max_depth: usize,
	pub max_edges: usize,
	pub max_nodes: usize,
	pub page_size: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PermissionSubtree {
	pub max_depth: usize,
	pub max_objects: usize,
	pub max_processes: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AuthenticationSecrets {
	pub previous_secrets: Vec<PreviousAuthenticationSecret>,
	pub secret: Option<AuthenticationSecret>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct AuthenticationSecret {
	pub algorithm: tg::authentication::Algorithm,
	pub id: u64,
	pub path: Option<PathBuf>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PreviousAuthenticationSecret {
	pub algorithm: tg::authentication::Algorithm,
	pub id: u64,
	pub path: PathBuf,
}

#[derive(Clone, Debug, Default)]
pub struct Checkin {
	pub blob: CheckinBlob,

	pub checkout: CheckinCheckout,

	/// How a checkin with checkout pointers copies a file to a temp.
	pub copy: CheckinCopy,

	/// Which bytes a checkin with checkout pointers hashes.
	pub hash: CheckinHash,

	pub solve: CheckinSolve,
}

#[derive(Clone, Debug)]
pub struct CheckinBlob {
	pub concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct CheckinCheckout {
	pub batch_size: usize,
	pub concurrency: usize,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CheckinCopy {
	/// Reflink the file to the temp, falling back to a byte copy where the filesystem cannot reflink, and then hash the temp.
	#[default]
	Reflink,

	/// Read the file, writing the temp while hashing the bytes that are read.
	Stream,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum CheckinHash {
	/// Copy every file to a temp first and hash the copy.
	Copy,

	/// Hash each file in place, and copy only the files that are not checked out yet to a temp, whose hash must match the hash of the file.
	#[default]
	Source,
}

#[derive(Clone, Debug)]
pub struct CheckinSolve {
	pub prefetch_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct Checkout {
	pub time_to_touch: Duration,
}

#[derive(Clone, Debug)]
pub struct Control {
	/// The retry for get process and get sandbox control requests.
	pub get_retry: Retry,

	/// The maximum time to wait for a live process or sandbox read response.
	pub read_timeout: Duration,

	/// The number of replies that a holder of processes or sandboxes remembers, so that it answers a duplicate request without acting on it again.
	pub reply_capacity: usize,

	/// How long a holder of processes or sandboxes remembers a reply after it was last used.
	pub reply_time_to_live: Duration,

	/// The retry for process, sandbox, and runner control requests.
	pub request_retry: Retry,

	/// The maximum time to wait for a process, sandbox, or runner control response.
	pub request_timeout: Duration,

	/// The ttl of unacknowledged messages in a control stream inbox.
	pub stream_inbox_time_to_live: Duration,

	/// The retry for resending unacknowledged control stream messages.
	pub stream_retry: Retry,
}

#[derive(Clone, Debug)]
pub enum Database {
	Postgres(PostgresDatabase),

	Sqlite(SqliteDatabase),

	Turso(TursoDatabase),
}

#[derive(Clone, Debug)]
pub struct DatabaseIndexQueue {
	pub batch_size: usize,
	pub wakeup_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct PostgresDatabase {
	pub index_queue: DatabaseIndexQueue,
	pub read: PostgresDatabaseConnection,
	pub retry: Retry,
	pub write: PostgresDatabaseConnection,
}

#[derive(Clone, Debug)]
pub struct PostgresDatabaseConnection {
	pub pool: DatabasePool,
	pub url: Uri,
}

#[derive(Clone, Debug, Default)]
pub struct DatabasePool {
	pub max: Option<usize>,
	pub min: Option<usize>,
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct SqliteDatabase {
	pub index_queue: DatabaseIndexQueue,
	pub path: PathBuf,
	pub pool: DatabasePool,
	pub retry: Retry,
}

#[derive(Clone, Debug)]
pub struct TursoDatabase {
	pub busy_timeout: Duration,
	pub index_queue: DatabaseIndexQueue,
	pub path: PathBuf,
	pub pool: DatabasePool,
	pub retry: Retry,
}

#[derive(Clone, Debug)]
pub struct Http {
	pub coalescing_target_size: usize,
	pub http2: tangram_http::http2::Config,
	pub idle_timeout: Duration,
	pub listeners: Vec<HttpListener>,
	pub max_arg_length: u64,
	pub request_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct HttpListener {
	pub tls: Option<HttpTls>,
	pub url: Uri,
}

#[derive(Clone, Debug)]
pub struct HttpTls {
	pub certificate: PathBuf,
	pub key: PathBuf,
}

#[derive(Clone, Debug, derive_more::IsVariant)]
pub enum Index {
	Fdb(FdbIndex),

	Lmdb(LmdbIndex),
}

#[derive(Clone, Debug)]
pub struct FdbIndexVerification {
	pub concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct FdbIndexRead {
	/// The maximum number of requests that a read task reads in one transaction.
	pub batch_size: usize,

	/// The number of read tasks, each of which reads the requests that wait in one transaction at a time.
	pub concurrency: usize,

	/// The maximum number of requests that wait for a read task.
	pub queue_size: usize,
}

#[derive(Clone, Debug)]
pub struct FdbIndexWrite {
	/// The number of write tasks, each of which applies the writes that wait in one transaction at a time.
	pub concurrency: usize,

	/// The maximum estimated bytes of the writes that wait for a write task.
	pub queue_size: usize,

	/// The estimated bytes of the keys and values that a transaction sets, at which a write task stops taking writes.
	pub transaction_size: usize,
}

#[derive(Clone, Debug)]
pub struct FdbIndex {
	pub cleaning_partition_total: u64,

	pub cluster: PathBuf,

	pub instance: Option<String>,

	pub permissions_partition_total: u64,

	/// The maximum size in bytes of each fragment of stored process data.
	pub process_data_fragment_size: usize,

	pub read: FdbIndexRead,

	pub storage_and_metadata_partition_total: u64,

	pub storage_relation_batch_size: usize,

	/// The maximum size in bytes of a transaction, including its keys, values, cleared ranges, and conflict ranges, or the FDB default of 10,000,000 when none is set.
	pub transaction_size_limit: Option<usize>,

	pub usage_aggregation_partition_total: u64,

	pub usage_propagation_partition_total: u64,

	pub verification: FdbIndexVerification,

	pub write: FdbIndexWrite,
}

#[derive(Clone, Debug)]
pub struct LmdbIndex {
	pub map_size: usize,

	pub max_readers: u32,

	pub path: PathBuf,

	pub posix_sem_prefix: Option<String>,

	/// The maximum size in bytes of each fragment of stored process data.
	pub process_data_fragment_size: usize,

	pub read_channel_capacity: usize,

	pub read_request_batch_size: usize,

	pub read_transaction_concurrency: usize,

	/// The estimated bytes of the keys and values that a transaction sets, at which the writer task stops taking writes.
	pub transaction_size: usize,

	pub usage_aggregation_partition_total: u64,

	pub write_channel_capacity: usize,
}

#[derive(Clone, Debug)]
pub struct Indexer {
	pub archive_queue: IndexerArchiveQueue,
	pub billing_cleanup: IndexerBillingCleanup,
	pub cache: IndexerCache,
	pub capture: IndexerCapture,
	pub cleaning: IndexerCleaning,
	pub database_index_queue: IndexerDatabaseIndexQueue,
	pub enqueue: IndexerEnqueue,
	pub id: Option<tg::indexer::Id>,
	pub index_queue: IndexerIndexQueue,
	pub log_cache: IndexerLogCache,
	pub object_cache: IndexerObjectCache,
	pub request: IndexerRequest,
	pub retry: Retry,
	pub updates: IndexerUpdates,
}

#[derive(Clone, Debug)]
pub struct IndexerArchiveQueue {
	/// The maximum number of archive writes to hold in memory for the archive write task. A request's archive writes beyond it are written to the cache's archive queue, from which the write task reads them.
	pub capacity: usize,

	/// The capacity of the channel of requests to the archive queue task.
	pub channel_capacity: usize,

	/// The maximum number of concurrent archive queue item writes to the cache.
	pub concurrency: usize,

	/// Whether every archive write is written to the cache's archive queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts.
	pub durable: bool,

	/// The maximum number of archive queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks.
	pub read_batch_size: u64,

	/// The number of archive queue sequences to reserve in the index at once when the queue is durable.
	pub sequence_reservation_size: u64,

	/// The maximum number of archive queue sequences whose writes the write task applies concurrently.
	pub write_concurrency: usize,

	/// The retry options of the archive write task's wait for an object put to reach the cache.
	pub write_retry: Retry,
}

#[derive(Clone, Debug)]
pub struct IndexerIndexQueue {
	/// The maximum number of index writes to hold in memory for the index write task. A request's index writes beyond it are written to the cache's index queue, from which the write task reads them.
	pub capacity: usize,

	/// The capacity of the channel of requests to the index queue task.
	pub channel_capacity: usize,

	/// The maximum number of concurrent index queue item writes to the cache.
	pub concurrency: usize,

	/// Whether every index write is written to the cache's index queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts.
	pub durable: bool,

	/// The maximum number of index queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks.
	pub read_batch_size: u64,

	/// The number of index queue sequences to reserve in the index at once when the queue is durable.
	pub sequence_reservation_size: u64,

	/// The maximum number of index queue sequences whose writes the write task applies concurrently.
	pub write_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct IndexerBillingCleanup {
	pub poll_interval: Duration,
	pub webhook_time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerEnqueue {
	/// The maximum number of encoded bytes of archive writes and index writes in each indexer request.
	pub request_size: usize,

	pub retry: Retry,
}

#[derive(Clone, Debug)]
pub struct IndexerCache {
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerCapture {
	pub batch_size: usize,
	pub concurrency: usize,
	pub delegation_time_to_live: Duration,
	pub enabled: bool,
	pub poll_interval: Duration,
	pub retry_delay: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerCleaning {
	pub batch_size: usize,
	pub capacity: Option<CapacityThreshold>,
	pub concurrency: usize,
	pub enabled: bool,
	pub partitions: IndexerPartitions,
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct IndexerDatabaseIndexQueue {
	pub enabled: bool,
}

#[derive(Clone, Debug)]
pub struct IndexerPartitions {
	pub end: u64,
	pub start: u64,
}

#[derive(Clone, Debug)]
pub struct IndexerRequest {
	pub channel_capacity: usize,

	/// The maximum number of concurrent message publications.
	pub concurrency: usize,

	pub poll_interval: Duration,

	pub response_time_to_live: Duration,

	pub retry: Retry,

	pub timeout: Duration,

	pub wait_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct IndexerLogCache {
	pub batch_size: usize,
	pub concurrency: usize,
	pub enabled: bool,
	pub partitions: IndexerPartitions,
	pub poll_interval: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct IndexerObjectCache {
	pub partitions: IndexerPartitions,
}

#[derive(Clone, Debug)]
pub struct IndexerUpdates {
	pub max_process_depth: usize,

	pub permissions: IndexerUpdate,

	pub poll_interval: Duration,

	pub storage_and_metadata: IndexerUpdate,

	/// The usage aggregation, whose partitions are usage partitions.
	pub usage_aggregation: IndexerUpdate,

	pub usage_propagation: IndexerUpdate,
}

#[derive(Clone, Debug)]
pub struct IndexerUpdate {
	pub batch_size: usize,
	pub concurrency: usize,
	pub partitions: IndexerPartitions,
}

#[derive(Clone, Debug)]
pub enum Messenger {
	Memory(MemoryMessenger),

	Nats(NatsMessenger),
}

#[derive(Clone, Debug)]
pub struct MemoryMessenger {
	pub subscription_capacity: usize,
}

#[derive(Clone, derive_more::Debug)]
pub struct NatsMessenger {
	pub credentials: Option<PathBuf>,

	#[debug(skip)]
	pub password: Option<String>,

	pub url: Uri,

	pub username: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Object {
	pub cache: Option<ObjectCache>,
	pub permission_time_to_live: Duration,
	pub permission_time_to_touch: Duration,
	pub put: ObjectPut,
	pub put_timeout: Duration,
	pub queue_checkpoint_interval: Duration,
	pub time_to_live: Duration,
	pub time_to_touch: Duration,
}

#[derive(Clone, Debug)]
pub struct ObjectPut {
	/// Whether this server, when it puts an object, writes it to the cache concurrently with enqueueing its index and archive writes, instead of before. Its object writes then say that the object may not be in the cache yet, so that the indexer waits for it.
	pub concurrent: bool,

	/// The retry for an indexer's wait for the cache put of an object write that does not say that its object is in the cache, before it discards the index write.
	pub concurrent_cache_retry: Retry,
}

#[derive(Clone, Debug)]
pub struct ObjectCache {
	pub batch_size: usize,
	pub capacity: CapacityThreshold,
	pub partition_total: u64,
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub enum Cache {
	Fjall(FjallCache),

	Lmdb(LmdbCache),

	Memory(MemoryCache),

	Rocksdb(RocksdbCache),

	Scylla(ScyllaCache),
}

#[derive(Clone, Debug)]
pub struct FjallCache {
	pub path: PathBuf,
	pub read_batch_size: usize,
	pub read_channel_capacity: usize,
	pub read_concurrency: usize,
	pub write_batch_size: usize,
	pub write_channel_capacity: usize,
}

#[derive(Clone, Debug)]
pub struct LmdbCache {
	pub map_size: usize,
	pub max_readers: u32,
	pub path: PathBuf,
	pub posix_sem_prefix: Option<String>,
	pub read_batch_size: usize,
	pub read_channel_capacity: usize,
	pub read_concurrency: usize,
	pub write_batch_size: usize,
	pub write_channel_capacity: usize,
}

#[derive(Clone, Debug, Default)]
pub struct MemoryCache {}

#[derive(Clone, Debug)]
pub struct RocksdbCache {
	pub path: PathBuf,
	pub read_batch_size: usize,
	pub read_channel_capacity: usize,
	pub read_concurrency: usize,
	pub write_batch_size: usize,
	pub write_channel_capacity: usize,
}

#[derive(Clone, derive_more::Debug)]
pub struct ScyllaCache {
	pub addr: String,

	pub capacity: Option<ScyllaCacheCapacity>,

	pub connections: Option<usize>,

	pub get_by_positions_batch_size: usize,

	pub keepalive: bool,

	pub keyspace: String,

	pub object_concurrency: usize,

	pub partition_offset: u64,

	#[debug(skip)]
	pub password: Option<String>,

	pub speculative_execution: Option<ScyllaCacheSpeculativeExecution>,

	pub username: Option<String>,
}

#[derive(Clone, Debug)]
pub enum ScyllaCacheCapacity {
	Prometheus(ScyllaCachePrometheusCapacity),
}

#[derive(Clone, Debug)]
pub struct ScyllaCachePrometheusCapacity {
	pub available_query: String,
	pub time_to_live: Duration,
	pub total_query: String,
	pub url: Uri,
}

#[derive(Clone, Debug)]
pub enum ScyllaCacheSpeculativeExecution {
	Percentile(ScyllaCachePercentileSpeculativeExecution),

	Simple(ScyllaCacheSimpleSpeculativeExecution),
}

#[derive(Clone, Debug)]
pub struct ScyllaCachePercentileSpeculativeExecution {
	pub max_retry_count: usize,
	pub percentile: f64,
}

#[derive(Clone, Debug)]
pub struct ScyllaCacheSimpleSpeculativeExecution {
	pub max_retry_count: usize,
	pub retry_interval: u64,
}

#[derive(Clone, Debug)]
pub struct Pagination {
	pub default_limit: u64,
	pub max_limit: u64,
}

#[derive(Clone, Debug)]
pub struct Process {
	pub attach: ProcessAttach,
	pub children_wakeup_interval: Duration,
	pub control: tg::process::control::Config,
	pub control_channel_capacity: usize,
	pub control_service: tangram_messenger::service::Options,
	pub default_children_page_size: u64,
	pub default_log_read_size: u64,
	pub id_proof_window: Duration,
	pub local_control_channel_capacity: usize,
	pub log_cache_partition_total: u64,
	pub log_time_to_live: Duration,
	pub permission_time_to_live: Duration,
	pub permission_time_to_touch: Duration,
	pub push_retry: Retry,
	pub spawn: Spawn,
	pub status_wakeup_interval: Duration,
	pub stdio_log_batch: ProcessStdioLogBatch,
	pub stdio_open_retry: Retry,
	pub stdio_open_timeout: Duration,
	pub stdio_relay: tangram_messenger::relay::Options,
	pub stdio_relay_retry: Retry,
	pub stdio_retire_timeout: Duration,
	pub stdio_wakeup_interval: Duration,
	pub sync_channel_capacity: usize,
	pub time_to_live: Duration,
	pub time_to_touch: Duration,
}

#[derive(Clone, Debug)]
pub struct ProcessAttach {
	pub high_priority_channel_capacity: usize,
	pub low_priority_channel_capacity: usize,
	pub max_operations: usize,
	pub max_pending_messages: usize,
	pub max_unacknowledged_responses: usize,
	pub service: tangram_messenger::service::Options,
	pub spawn_channel_capacity: usize,
}

#[derive(Clone, Debug)]
pub struct ProcessStdioLogBatch {
	pub channel_capacity: usize,
	pub max_chunks: usize,
	pub max_size: usize,
}

#[derive(Clone, Debug)]
pub struct Spawn {
	pub authorization_batch_size: usize,
	pub create_delay: Duration,
	pub host: Option<String>,
}

#[derive(Clone, Debug)]
pub struct Progress {
	pub channel_capacity: usize,
	pub interval: Duration,
}

#[derive(Clone, Debug)]
pub struct Read {
	pub default_size: u64,
	pub index_batch_size: usize,
}

#[derive(Clone, Debug)]
pub struct Region {
	pub name: String,
	pub reconnect: Option<Reconnect>,
	pub retry: Option<Retry>,
	pub url: Uri,
}

#[derive(Clone, Debug)]
pub struct Reconnect {
	pub backoff: Duration,
	pub jitter: Duration,
	pub max_delay: Duration,
	pub max_retries: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Retry {
	pub backoff: Duration,
	pub jitter: Duration,
	pub max_delay: Duration,
	pub max_retries: u64,
}

#[derive(Clone, derive_more::Debug)]
pub struct Remote {
	#[debug(skip)]
	pub token: Option<String>,

	pub trusted: bool,

	pub url: Uri,
}

/// The configuration of the clients that a server creates for its remotes or its regions.
#[derive(Clone, Debug)]
pub struct Client {
	pub pool: tangram_pool::Options,
}

#[derive(Clone, Debug)]
pub struct RemoteCache {
	pub time_to_live: Duration,
}

#[derive(Clone, derive_more::Debug)]
pub struct Runner {
	pub backend: RunnerBackend,

	pub control_channel_capacity: usize,

	/// Whether to pin each sandbox with a CPU maximum to that many hardware threads.
	pub cpu_affinity: bool,

	pub cpus: Option<u64>,

	pub heartbeat_interval: Duration,

	pub id: Option<tg::runner::Id>,

	pub javascript: JavaScript,

	pub log_buffer_size: usize,

	pub log_channel_capacity: usize,

	pub memory: Option<u64>,

	pub memory_sampling_interval: Duration,

	/// The maximum overcommit factor for each resource.
	pub overcommit: tg::runner::Overcommit,

	pub process_control_channel_capacity: usize,

	pub process_state_time_to_live: Duration,

	pub progress_channel_capacity: usize,

	pub progress_log_delay: Duration,

	pub progress_log_interval: Duration,

	pub progress_update_interval: Duration,

	/// The maximum number of object pushes that the runner runs concurrently. Unlimited by default.
	pub push_concurrency: Option<usize>,

	pub remote: Option<String>,

	pub resources: RunnerResources,

	pub restart_delay: Duration,

	pub sandbox_channel_capacity: usize,

	/// The number of warm sandboxes that the runner keeps ready to claim, which defaults to its number of hardware threads.
	pub sandbox_pool_size: Option<usize>,

	pub sandbox_state_time_to_live: Duration,

	/// The number of sandboxes that the runner runs at once, which defaults to its number of hardware threads.
	pub sandboxes: Option<u64>,

	pub scheduler_time_to_live: Duration,

	pub stdio_buffer_chunks: usize,

	pub stdio_buffer_size: usize,

	pub stdio_drain_timeout: Duration,

	pub stdio_drained_time_to_live: Duration,

	/// The interval at which the runner reports its stopped sandboxes and destroys its expired stopped sandboxes.
	pub stopped_sandbox_interval: Duration,

	/// The number of stopped sandboxes that each of the runner's reports covers.
	pub stopped_sandbox_report_batch_size: usize,

	pub storage: Option<u64>,

	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Debug)]
pub enum RunnerBackend {
	Builtin(BuiltinBackend),
	Bubblewrap(BubblewrapBackend),
	CloudHypervisor(CloudHypervisorBackend),
	Gvisor(GvisorBackend),
	Seatbelt,
}

#[derive(Clone, Debug, Default)]
pub struct BuiltinBackend {
	pub harden: bool,
	pub ids: Ids,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,
	pub storage_limits: bool,
}

#[derive(Clone, Debug)]
pub struct BubblewrapBackend {
	pub harden: bool,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub path: PathBuf,
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,
	pub storage_limits: bool,
}

#[derive(Clone, Debug)]
pub struct GvisorBackend {
	pub harden: bool,
	pub max_filesystem_inodes: Option<u64>,
	pub max_filesystem_size: Option<u64>,
	pub max_open_files: Option<u64>,
	pub path: PathBuf,
	pub platform: tangram_sandbox::Platform,
	pub storage_limits: bool,
}

#[derive(Clone, Debug, Default)]
pub struct RunnerResources {
	pub filesystem_project_ids: FilesystemProjectIds,
	pub max_duration: Option<Duration>,
	pub max_pids: Option<u64>,
}

/// The identities that a builtin runner maps into its sandboxes.
#[derive(Clone, Debug, Default)]
pub enum Ids {
	/// Map the first subordinate ranges of `/etc/subuid` and `/etc/subgid` when the runner starts, of the `tangram` entry in the mapped layout for a runner that runs as root and of the runner's user in the rootless layout otherwise, or map only the runner's identities if the host cannot map them.
	#[default]
	Detect,

	/// Map the ranges in the mapped layout, which shows the runner's files to the workload through ID-mapped mounts.
	Mapped(IdMaps),

	/// Map the ranges in the rootless layout, which maps the workload's root to the runner's identities.
	Rootless(IdMaps),

	/// Map only the runner's identities.
	Single,
}

#[derive(Clone, Debug)]
pub struct IdMaps {
	pub gid: IdMap,
	pub uid: IdMap,
}

#[derive(Clone, Debug)]
pub struct IdMap {
	pub count: u32,
	pub helper: PathBuf,
	pub host: u32,
}

#[derive(Clone, Copy, Debug)]
pub struct FilesystemProjectIds {
	pub count: u32,
	pub start: u32,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct JavaScript {
	pub engine: JavaScriptEngine,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum JavaScriptEngine {
	#[default]
	Auto,

	QuickJs,

	V8,
}

#[derive(Clone, Debug)]
pub struct Scheduler {
	pub cache: SchedulerCache,

	/// The CPU bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub default_cpu: tg::sandbox::Cpu,

	/// The memory bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub default_memory: tg::sandbox::Resource<u64>,

	/// The storage bounds for a sandbox that omits them, where an omitted maximum means no limit.
	pub default_storage: tg::sandbox::Resource<u64>,

	/// Whether a restarted scheduler recovers its accepted requests from the index, or ends what its previous run left.
	pub durable: bool,

	/// The hosts of the sandboxes that the scheduler accepts, which a scheduler declines for any other host.
	pub hosts: BTreeSet<String>,

	/// The scheduler's ID, which stays the same when the scheduler restarts.
	pub id: Option<tg::scheduler::Id>,

	pub max_offer_failures: usize,

	pub max_offers: usize,

	pub max_offers_per_runner: usize,

	/// The retry for sending the offer of a boot to a runner again until the runner answers.
	pub offer_retry: Retry,

	/// How long the scheduler waits for a runner to answer the offer of a boot before it sends the offer again.
	pub offer_timeout: Duration,

	/// How long a server that enqueues sandboxes remembers a sandbox owner's ancestors, where zero reads them for every sandbox.
	pub owner_ancestors_time_to_live: Duration,

	/// The queue length at which the scheduler stops admitting sandboxes without a parent. Child sandboxes are admitted even when the queue is full.
	pub queue_capacity: usize,

	pub request: SchedulerRequest,

	pub restart_delay: Duration,

	pub runner_time_to_live: Duration,

	/// How long a request that no runner could fit stays queued before it fails, where zero rejects the request and `None` waits indefinitely.
	pub unplaceable_timeout: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct SchedulerCache {
	pub poll_interval: Duration,
}

#[derive(Clone, Debug)]
pub struct SchedulerRequest {
	pub channel_capacity: usize,

	/// The maximum number of concurrent message publications.
	pub concurrency: usize,

	pub response_time_to_live: Duration,

	pub retry: Retry,

	pub timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct Sandbox {
	pub build_attempts: usize,

	pub cgroup_cleanup_interval: Duration,

	pub cgroup_cleanup_timeout: Duration,

	/// The time that a sandbox has to spawn, connect, and send its namespaces when it starts.
	pub connect_timeout: Duration,

	pub control_channel_capacity: usize,

	pub control_service: tangram_messenger::service::Options,

	pub default_processes_page_size: u64,

	pub http2: tangram_http::http2::Config,

	pub id_proof_window: Duration,

	pub network: SandboxNetwork,

	pub nice: u8,

	pub permission_time_to_live: Duration,

	pub permission_time_to_touch: Duration,

	pub process_permission_time_to_live: Duration,

	pub process_permission_time_to_touch: Duration,

	pub processes_wakeup_interval: Duration,

	pub request_timeout: Duration,

	pub shutdown_timeout: Duration,

	pub status_wakeup_interval: Duration,

	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct CloudHypervisorBackend {
	pub cloud_hypervisor_path: Option<PathBuf>,
	pub dax: Option<Dax>,
	pub kernel_path: PathBuf,
	pub listener_port: u32,
	pub max_cpu: u64,
	pub max_memory: u64,
	pub network_interface_timeout: Duration,
	pub ready_timeout: Duration,
	pub serial_connect_interval: Duration,
	pub serial_connect_timeout: Duration,
	pub snapshot: Option<PathBuf>,
	pub snapshot_cpu: u64,
	pub snapshot_memory: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct Dax {
	pub window_size: usize,
}

#[derive(Clone, Debug)]
pub struct SandboxNetwork {
	pub dns: Vec<Ipv4Addr>,
	pub firewall: SandboxNetworkFirewall,
	pub ip_ranges: Vec<IpRange>,
	pub startup_timeout: Duration,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum SandboxNetworkFirewall {
	Iptables,

	#[default]
	Nft,
}

#[derive(Clone, Debug)]
pub struct Sync {
	pub channel_capacity: usize,
	pub get: SyncGet,
	pub max_frame_size: u64,
	pub message_channel_capacity: usize,
	pub metadata_poll_interval: Duration,
	pub permission_time_to_live: Duration,
	pub permission_time_to_touch: Duration,
	pub progress_interval: Duration,
	pub push_channel_capacity: usize,
	pub put: SyncPut,
	pub retry: Retry,
	pub service: tangram_messenger::service::Options,
}

#[derive(Clone, Debug)]
pub struct SyncGet {
	pub channel_capacity: usize,
	pub checkout: SyncGetCheckout,
	pub checkout_pointers: bool,
	pub database: SyncGetDatabase,
	pub index: SyncGetIndex,
	pub queue: SyncGetQueue,
	pub store: SyncGetStore,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncGetCheckout {
	pub batch_size: usize,
	pub channel_capacity: usize,
	pub max_read_handles: usize,
	pub max_write_handles: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct SyncGetDatabase {
	pub batch_size: usize,
}

#[derive(Clone, Debug)]
pub struct SyncGetIndex {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncGetQueue {
	pub checkout_batch_size: usize,
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncGetStore {
	pub fjall: SyncGetStoreObject,
	pub lmdb: SyncGetStoreObject,
	pub memory: SyncGetStoreObject,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
	pub rocksdb: SyncGetStoreObject,
	pub scylla: SyncGetStoreObject,
}

#[derive(Clone, Debug, Default)]
pub struct SyncGetStoreObject {
	pub object_concurrency: usize,
	pub object_max_batch: usize,
	pub object_max_bytes: u64,
}

#[derive(Clone, Debug)]
pub struct SyncPut {
	pub channel_capacity: usize,
	pub index: SyncPutIndex,
	pub queue: SyncPutQueue,
	pub resolve: SyncPutResolve,
	pub store: SyncPutStore,
}

#[derive(Clone, Debug)]
pub struct SyncPutIndex {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncPutQueue {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Debug)]
pub struct SyncPutResolve {
	pub batch_size: usize,
	pub batch_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct SyncPutStore {
	pub object_batch_size: usize,
	pub object_batch_timeout: Duration,
	pub object_concurrency: usize,
	pub process_batch_size: usize,
	pub process_batch_timeout: Duration,
	pub process_concurrency: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct Usage {
	pub day_time_to_live: Duration,
	pub delta_time_to_live: Duration,
	pub enabled: bool,
	pub hour_time_to_live: Duration,
	pub month_time_to_live: Duration,
	pub week_time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct Vfs {
	/// The macOS app group identifier.
	pub app_group_identifier: Option<String>,

	pub directory_snapshot_cache_capacity: usize,

	pub directory_snapshot_read_entry_limit: usize,

	pub fuse: VfsFuse,

	pub io: VfsIo,

	pub kind: VfsKind,

	pub nfs: VfsNfs,

	pub passthrough: VfsPassthrough,

	pub sqpoll: bool,
}

#[derive(Clone, Debug)]
pub struct VfsFuse {
	pub io_uring_completion_batch_size: usize,
	pub io_uring_max_retired_slots_per_worker: usize,
	pub io_uring_max_slots_per_queue: usize,
	pub io_uring_max_worker_count: usize,
	pub io_uring_payload_memory_budget: usize,
	pub io_uring_startup_timeout: Duration,
	pub max_write: usize,
	pub mount_ready_timeout: Duration,
	pub read_write_async_concurrency: usize,
	pub read_write_async_queue_depth: usize,
	pub read_write_max_reader_count: usize,
	pub sqpoll_entries: u32,
	pub sqpoll_idle: Duration,
}

#[derive(Clone, Debug)]
pub struct VfsNfs {
	pub host: String,
	pub lease_reaper_interval: Duration,
	pub lease_time: Duration,
	pub max_array_length: usize,
	pub max_compound_operations: usize,
	pub max_connections: usize,
	pub max_global_in_flight_requests: usize,
	pub max_in_flight_requests_per_connection: usize,
	pub max_name_length: usize,
	pub max_pending_responses: usize,
	pub max_read_size: u32,
	pub max_record_size: usize,
	pub port: u16,
	pub readdir_concurrency: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum VfsKind {
	#[default]
	Auto,

	Fskit,

	Fuse,

	Nfs,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum VfsIo {
	#[default]
	Auto,

	IoUring,

	ReadWrite,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum VfsPassthrough {
	#[default]
	Auto,

	Disabled,

	Required,
}

#[derive(Clone, Debug)]
pub struct Watch {
	pub barrier: WatchBarrier,
	pub channel_capacity: usize,
	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub enum WatchBarrier {
	Scan,

	Sentinel(WatchBarrierSentinel),
}

#[derive(Clone, Debug)]
pub struct WatchBarrierSentinel {
	pub settle: Duration,
}

#[derive(Clone, Debug)]
pub struct Write {
	pub checkout_pointers: bool,
}

#[must_use]
pub fn verification_search_config(config: &PermissionSearches) -> tangram_index::verify::Config {
	let ancestor = tangram_index::verify::SearchConfig {
		max_depth: config.ancestor.max_depth,
		max_edges: config.ancestor.max_edges,
		max_nodes: config.ancestor.max_nodes,
		page_size: config.ancestor.page_size,
	};
	let descendant = tangram_index::verify::SearchConfig {
		max_depth: config.descendant.max_depth,
		max_edges: config.descendant.max_edges,
		max_nodes: config.descendant.max_nodes,
		page_size: config.descendant.page_size,
	};
	let subtree = tangram_index::verify::SubtreeConfig {
		max_depth: config.subtree.max_depth,
		max_objects: config.subtree.max_objects,
		max_processes: config.subtree.max_processes,
	};
	tangram_index::verify::Config {
		permissions: tangram_index::verify::PermissionsConfig {
			ancestor,
			descendant,
			subtree,
		},
	}
}

impl RunnerBackend {
	#[must_use]
	pub fn harden(&self) -> bool {
		match self {
			Self::Builtin(config) => config.harden,
			Self::Bubblewrap(config) => config.harden,
			Self::CloudHypervisor(_) | Self::Seatbelt => false,
			Self::Gvisor(config) => config.harden,
		}
	}

	#[must_use]
	pub fn storage_limits(&self) -> bool {
		let enabled = match self {
			Self::Builtin(config) => config.storage_limits,
			Self::Bubblewrap(config) => config.storage_limits,
			Self::CloudHypervisor(_) | Self::Seatbelt => false,
			Self::Gvisor(config) => config.storage_limits,
		};
		enabled || self.harden()
	}

	#[must_use]
	pub fn resources(&self, common: &RunnerResources) -> tangram_sandbox::Resources {
		// Resolve the backend resources.
		let mut resources = match self {
			Self::Builtin(config) => tangram_sandbox::Resources {
				ids: self.ids(),
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				seccomp: config.seccomp.or(config
					.harden
					.then_some(tangram_sandbox::SeccompPolicy::Default)),
				..Default::default()
			},
			Self::Bubblewrap(config) => tangram_sandbox::Resources {
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				seccomp: config.seccomp.or(config
					.harden
					.then_some(tangram_sandbox::SeccompPolicy::Default)),
				..Default::default()
			},
			Self::CloudHypervisor(_) | Self::Seatbelt => tangram_sandbox::Resources::default(),
			Self::Gvisor(config) => tangram_sandbox::Resources {
				max_filesystem_inodes: config.max_filesystem_inodes,
				max_filesystem_size: config.max_filesystem_size,
				max_open_files: config.max_open_files,
				..Default::default()
			},
		};

		// Apply the common resource settings.
		let harden = self.harden();
		resources.cgroup_readonly = harden;
		resources.max_duration = common
			.max_duration
			.or(harden.then_some(Duration::from_hours(1)));
		resources.max_pids = common.max_pids.or(harden.then_some(1024));

		// Apply the hardened resource defaults.
		if harden {
			resources.max_filesystem_inodes.get_or_insert(262_144);
			resources.max_open_files.get_or_insert(4096);
		}

		resources
	}

	/// Get the identities that the backend maps into its sandboxes, which are only the runner's identities until a runner that detects its subordinate ranges starts.
	#[must_use]
	pub fn ids(&self) -> tangram_sandbox::Ids {
		match self {
			Self::Builtin(config) => match &config.ids {
				Ids::Detect | Ids::Single => tangram_sandbox::Ids::Single,
				Ids::Mapped(maps) => tangram_sandbox::Ids::Mapped(maps.into()),
				Ids::Rootless(maps) => tangram_sandbox::Ids::Rootless(maps.into()),
			},
			Self::Bubblewrap(_) | Self::CloudHypervisor(_) | Self::Gvisor(_) | Self::Seatbelt => {
				tangram_sandbox::Ids::Single
			},
		}
	}
}

impl FilesystemProjectIds {
	pub(crate) fn validate(self) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container filesystem project ID count must be greater than zero"
			));
		}
		if self.start == 0 {
			return Err(tg::error!(
				"the container filesystem project ID start must be greater than zero"
			));
		}
		let end = self.start.checked_add(self.count).ok_or_else(|| {
			tg::error!("the container filesystem project ID range exceeds the valid range")
		})?;

		// Keep the project IDs within the range that the filesystems support.
		if end > i32::MAX.cast_unsigned() + 1 {
			return Err(tg::error!(
				"the container filesystem project ID range exceeds the valid range"
			));
		}

		Ok(())
	}
}

impl IdMap {
	/// Validate a range of the mapped layout, which maps the sandbox identities below its count, including the workload's identity, to the range.
	pub fn validate_mapped(&self, id: u32, kind: &str) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container {kind} map count must be greater than zero"
			));
		}
		if id >= self.count {
			return Err(tg::error!(
				count = %self.count,
				id = %id,
				"the container {kind} map does not contain the runner identity"
			));
		}
		self.validate_range(id, kind)?;
		self.validate_helper(kind)?;
		Ok(())
	}

	/// Validate a range of the rootless layout, which maps the runner's host identity at the workload's identity and the other sandbox identities to the range.
	pub fn validate_rootless(&self, id: u32, kind: &str) -> tg::Result<()> {
		if self.count == 0 {
			return Err(tg::error!(
				"the container {kind} map count must be greater than zero"
			));
		}
		if self.count == u32::MAX {
			return Err(tg::error!(
				"the container {kind} map exceeds the sandbox identity range"
			));
		}
		self.validate_range(id, kind)?;
		self.validate_helper(kind)?;
		Ok(())
	}

	fn validate_range(&self, id: u32, kind: &str) -> tg::Result<()> {
		let end = self.host.checked_add(self.count).ok_or_else(|| {
			tg::error!("the container {kind} map exceeds the host identity range")
		})?;
		if self.host <= id && id < end {
			return Err(tg::error!(
				"the container {kind} map must not contain the runner host identity"
			));
		}
		Ok(())
	}

	fn validate_helper(&self, kind: &str) -> tg::Result<()> {
		if !self.helper.is_absolute() {
			return Err(tg::error!(
				"the container {kind} map helper path must be absolute"
			));
		}

		// SAFETY: This function has no preconditions.
		if unsafe { libc::geteuid() } == 0 {
			return Ok(());
		}
		let metadata = std::fs::metadata(&self.helper).map_err(|error| {
			tg::error!(
				error = %error,
				path = %self.helper.display(),
				"failed to access the container {kind} map helper"
			)
		})?;
		if !metadata.is_file() {
			return Err(tg::error!(
				path = %self.helper.display(),
				"the container {kind} map helper must be a file"
			));
		}
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt as _;
			if metadata.permissions().mode() & 0o111 == 0 {
				return Err(tg::error!(
					path = %self.helper.display(),
					"the container {kind} map helper must be executable"
				));
			}
		}

		Ok(())
	}
}

impl Config {
	/// The margin before the creation of the oldest unfinished process within which a clean keeps every item, which is the largest of the object, process, and checkout times to touch, because a put or a touch of an item within its time to touch writes nothing.
	#[must_use]
	pub fn clean_time_to_touch(&self) -> Duration {
		self.object
			.time_to_touch
			.max(self.process.time_to_touch)
			.max(self.checkout.time_to_touch)
	}

	#[must_use]
	pub fn primary_region(&self) -> Option<&str> {
		self.primary_region.as_deref()
	}

	#[must_use]
	pub fn with_directory(directory: PathBuf) -> Self {
		Self {
			directory: Some(directory),
			..Default::default()
		}
	}
}

impl Authentication {
	#[must_use]
	pub fn anonymous_ownership(&self) -> bool {
		self.anonymous_ownership.unwrap_or(self.users.is_none())
	}
}

impl CapacityThreshold {
	#[must_use]
	pub fn should_start(&self, available: u64, total: u64) -> bool {
		if total == 0 {
			return true;
		}
		match self {
			Self::Bytes(threshold) => {
				let used = total.saturating_sub(available);
				threshold.should_start(available, used)
			},
			Self::Ratio(threshold) => {
				let used = total.saturating_sub(available);
				let available = capacity_ratio(available, total);
				let used = capacity_ratio(used, total);
				threshold.should_start(available, used)
			},
		}
	}

	#[must_use]
	pub fn should_stop(&self, available: u64, total: u64) -> bool {
		if total == 0 {
			return false;
		}
		match self {
			Self::Bytes(threshold) => {
				let used = total.saturating_sub(available);
				threshold.should_stop(available, used)
			},
			Self::Ratio(threshold) => {
				let used = total.saturating_sub(available);
				let available = capacity_ratio(available, total);
				let used = capacity_ratio(used, total);
				threshold.should_stop(available, used)
			},
		}
	}
}

impl<T> CapacityThresholdDirection<T>
where
	T: Copy + PartialOrd,
{
	fn should_start(&self, free: T, used: T) -> bool {
		match self {
			Self::Above(threshold) => used > threshold.start_above,
			Self::Below(threshold) => free < threshold.start_below,
		}
	}

	fn should_stop(&self, free: T, used: T) -> bool {
		match self {
			Self::Above(threshold) => used <= threshold.stop_at,
			Self::Below(threshold) => free >= threshold.stop_at,
		}
	}
}

impl Database {
	#[must_use]
	pub fn index_queue(&self) -> &DatabaseIndexQueue {
		match self {
			Self::Postgres(config) => &config.index_queue,
			Self::Sqlite(config) => &config.index_queue,
			Self::Turso(config) => &config.index_queue,
		}
	}
}

impl LmdbCache {
	/// Returns the configured POSIX semaphore prefix or the app group default.
	#[must_use]
	pub fn resolved_posix_sem_prefix(&self) -> Option<String> {
		self.posix_sem_prefix.clone().or_else(|| {
			std::env::var("TANGRAM_MACOS_APP_GROUP_IDENTIFIER")
				.ok()
				.filter(|value| !value.is_empty())
				.map(|identifier| format!("{identifier}/lmdb"))
		})
	}
}

impl Scheduler {
	/// Get the default bounds for a sandbox's resources.
	#[must_use]
	pub fn default_capacity(&self) -> tg::runner::Capacity {
		tg::runner::Capacity {
			cpu: self.default_cpu,
			memory: self.default_memory,
			sandboxes: 1,
			storage: self.default_storage,
		}
	}
}

impl Usage {
	pub fn validate(&self) -> tg::Result<()> {
		// Retain each input kind for at least one complete parent period.
		if self.delta_time_to_live < Duration::from_hours(1) {
			return Err(tg::error!("the usage delta ttl must be at least one hour"));
		}
		if self.hour_time_to_live < Duration::from_hours(24) {
			return Err(tg::error!("the usage hour ttl must be at least 24 hours"));
		}

		// Retain each hour total for as long as a late delta can recompute an hour of its day, because recomputing the day reads every hour total of the day.
		if self.hour_time_to_live < self.delta_time_to_live + Duration::from_hours(23) {
			return Err(tg::error!(
				"the usage hour ttl must be at least 23 hours longer than the usage delta ttl"
			));
		}
		if self.day_time_to_live < Duration::from_hours(31 * 24) {
			return Err(tg::error!("the usage day ttl must be at least 31 days"));
		}

		Ok(())
	}
}

impl Vfs {
	/// Resolves the macOS app group socket path.
	#[must_use]
	pub fn resolved_app_group_socket(&self) -> Option<PathBuf> {
		if let Some(path) = std::env::var_os("TANGRAM_MACOS_APP_GROUP_SOCKET") {
			return Some(PathBuf::from(path));
		}
		let identifier = self.app_group_identifier.as_ref()?;
		let socket = std::env::home_dir()?
			.join("Library/Group Containers")
			.join(identifier)
			.join("socket");
		Some(socket)
	}
}

impl Default for AuthenticationCache {
	fn default() -> Self {
		Self {
			capacity: 10_000,
			time_to_live: Duration::from_secs(60),
		}
	}
}

impl Default for TokenStrings {
	fn default() -> Self {
		Self {
			secrets: AuthenticationSecrets::default(),
			time_to_live: default_token_string_time_to_live(),
		}
	}
}

impl Authorization {
	#[must_use]
	pub fn requires_permission(&self, permission: tg::authorization::Permission) -> bool {
		match permission {
			tg::authorization::Permission::Object(_) => self.objects,
			tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node
				| tg::authorization::permission::process::Permission::Subtree,
			) => self.processes,
			tg::authorization::Permission::Process(_) if permission.is_read_like() => {
				self.processes || self.objects
			},
			_ => true,
		}
	}
}

impl Default for Authorization {
	fn default() -> Self {
		Self {
			cache: AuthorizationCache::default(),
			objects: true,
			processes: true,
		}
	}
}

impl Default for AuthorizationCache {
	fn default() -> Self {
		Self {
			batch_size: 16,
			batch_timeout: Duration::ZERO,
			capacity: 100_000,
			channel_capacity: 4096,
			named_time_to_live: Duration::from_secs(60),
			time_to_live: Duration::from_hours(1),
		}
	}
}

impl Default for Verification {
	fn default() -> Self {
		Self {
			permissions: VerificationPermissions::default(),
			write_retry: tangram_futures::retry::Options::default().into(),
		}
	}
}

impl Default for VerificationPermissions {
	fn default() -> Self {
		Self {
			delay: Duration::from_millis(10),
			final_: PermissionSearches::default(),
			initial: permission_initial_default(),
			max_ancestors: 64,
		}
	}
}

impl Default for AuthenticationSecrets {
	fn default() -> Self {
		Self {
			previous_secrets: Vec::new(),
			secret: Some(AuthenticationSecret::default()),
		}
	}
}

impl Default for AuthenticationSecret {
	fn default() -> Self {
		Self {
			algorithm: tg::authentication::Algorithm::Blake3,
			id: 0,
			path: None,
		}
	}
}

impl Default for FilesystemProjectIds {
	fn default() -> Self {
		Self {
			count: i32::MAX.cast_unsigned(),
			start: 1,
		}
	}
}

impl Default for RunnerBackend {
	fn default() -> Self {
		if cfg!(target_os = "macos") {
			Self::Seatbelt
		} else {
			Self::Builtin(BuiltinBackend::default())
		}
	}
}

impl From<&IdMaps> for tangram_sandbox::IdMaps {
	fn from(value: &IdMaps) -> Self {
		Self {
			gid: (&value.gid).into(),
			uid: (&value.uid).into(),
		}
	}
}

impl From<&tangram_sandbox::IdMaps> for IdMaps {
	fn from(value: &tangram_sandbox::IdMaps) -> Self {
		Self {
			gid: (&value.gid).into(),
			uid: (&value.uid).into(),
		}
	}
}

impl From<&IdMap> for tangram_sandbox::IdMap {
	fn from(value: &IdMap) -> Self {
		Self {
			count: value.count,
			helper: value.helper.clone(),
			host: value.host,
		}
	}
}

impl From<&tangram_sandbox::IdMap> for IdMap {
	fn from(value: &tangram_sandbox::IdMap) -> Self {
		Self {
			count: value.count,
			helper: value.helper.clone(),
			host: value.host,
		}
	}
}

impl Default for Config {
	fn default() -> Self {
		Self {
			access: tg::server::Access::User,
			advanced: Advanced::default(),
			archive: None,
			authentication: Authentication::default(),
			authorization: Authorization::default(),
			billing: None,
			cache: Cache::default(),
			checkin: Checkin::default(),
			checkout: Checkout::default(),
			checkouts: true,
			control: Control::default(),
			database: Database::default(),
			directory: None,
			http: Http::default(),
			index: Index::default(),
			indexer: Indexer::default(),
			instance: None,
			manager: None,
			messenger: Messenger::default(),
			object: Object::default(),
			pagination: Pagination::default(),
			primary_region: None,
			process: Process::default(),
			progress: Progress::default(),
			read: Read::default(),
			region: None,
			region_client: Client::default(),
			region_secret: None,
			regions: None,
			remote_cache: RemoteCache::default(),
			remote_client: Client::default(),
			remotes: None,
			roles: default_roles(),
			runner: Runner::default(),
			sandbox: Sandbox::default(),
			scheduler: Scheduler::default(),
			secrets: Secrets::default(),
			sync: Sync::default(),
			usage: Usage::default(),
			verification: Verification::default(),
			version: None,
			vfs: None,
			watch: Some(Watch::default()),
			write: Write::default(),
		}
	}
}

impl Default for S3Archive {
	fn default() -> Self {
		Self {
			access_key: String::new(),
			bucket: String::new(),
			connect_timeout: Duration::from_secs(1),
			endpoint: "https://s3.amazonaws.com".parse().unwrap(),
			express: false,
			path_style: false,
			pool: ArchivePool::default(),
			reconnect: Reconnect::default(),
			region: String::new(),
			request_timeout: Duration::from_mins(1),
			retry: archive_retry_default(),
			secret_key: String::new(),
			session_refresh_buffer: Duration::from_mins(1),
		}
	}
}

impl Default for ArchivePool {
	fn default() -> Self {
		Self {
			max: 64,
			min: 8,
			time_to_live: Some(Duration::from_mins(5)),
		}
	}
}

impl Default for Advanced {
	fn default() -> Self {
		Self {
			checkpoints: false,
			clock: None,
			disable_version_check: false,
			internal_error_locations: false,
			multi_server: false,
			preserve_temp_directories: false,
			version_check_interval: Duration::from_hours(1),
		}
	}
}

impl Default for UserAuthentication {
	fn default() -> Self {
		Self {
			interval: default_login_interval(),
			providers: AuthenticationProviders::default(),
			time_to_live: default_login_time_to_live(),
			web_url: None,
		}
	}
}

impl Default for CheckinBlob {
	fn default() -> Self {
		Self { concurrency: 8 }
	}
}

impl Default for CheckinCheckout {
	fn default() -> Self {
		Self {
			batch_size: 128,
			concurrency: 8,
		}
	}
}

impl Default for CheckinSolve {
	fn default() -> Self {
		Self {
			prefetch_concurrency: 16,
		}
	}
}

impl Default for Checkout {
	fn default() -> Self {
		Self {
			time_to_touch: default_time_to_touch(),
		}
	}
}

impl Default for Client {
	fn default() -> Self {
		Self {
			pool: tg::Arg::default().pool,
		}
	}
}

impl Default for Control {
	fn default() -> Self {
		let get_retry = tangram_futures::retry::Options {
			max_retries: u64::MAX,
			..tangram_futures::retry::Options::default()
		};
		let request_retry = tangram_futures::retry::Options::default();
		let stream_retry = tangram_futures::retry::Options {
			backoff: Duration::from_secs(1),
			jitter: Duration::ZERO,
			max_delay: Duration::from_secs(1),
			max_retries: u64::MAX,
		};
		Self {
			get_retry: get_retry.into(),
			read_timeout: Duration::from_secs(1),
			reply_capacity: 65_536,
			reply_time_to_live: Duration::from_mins(10),
			request_retry: request_retry.into(),
			request_timeout: Duration::from_secs(10),
			stream_inbox_time_to_live: Duration::from_mins(1),
			stream_retry: stream_retry.into(),
		}
	}
}

impl Default for Database {
	fn default() -> Self {
		Self::Sqlite(SqliteDatabase::default())
	}
}

impl Default for DatabaseIndexQueue {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			wakeup_interval: Duration::from_mins(1),
		}
	}
}

impl Default for PostgresDatabase {
	fn default() -> Self {
		let connection = PostgresDatabaseConnection::default();
		Self {
			index_queue: DatabaseIndexQueue::default(),
			read: connection.clone(),
			retry: database_retry_default(),
			write: connection,
		}
	}
}

impl Default for PostgresDatabaseConnection {
	fn default() -> Self {
		Self {
			pool: DatabasePool::default(),
			url: "postgres://localhost:5432".parse().unwrap(),
		}
	}
}

impl Default for SqliteDatabase {
	fn default() -> Self {
		Self {
			index_queue: DatabaseIndexQueue::default(),
			path: PathBuf::from("database.sqlite3"),
			pool: DatabasePool::default(),
			retry: database_retry_default(),
		}
	}
}

impl Default for TursoDatabase {
	fn default() -> Self {
		Self {
			busy_timeout: Duration::from_secs(5),
			index_queue: DatabaseIndexQueue::default(),
			path: PathBuf::from("database.sqlite3"),
			pool: DatabasePool::default(),
			retry: database_retry_default(),
		}
	}
}

impl Default for Http {
	fn default() -> Self {
		Self {
			coalescing_target_size: tangram_http::body::coalesce::DEFAULT_COALESCING_TARGET_SIZE,
			http2: tangram_http::http2::Config::default(),
			idle_timeout: Duration::from_secs(30),
			listeners: Vec::new(),
			max_arg_length: tangram_http::body::arg::MaxLength::default().0,
			request_timeout: Duration::from_mins(1),
		}
	}
}

impl Default for Index {
	fn default() -> Self {
		Self::Lmdb(LmdbIndex::default())
	}
}

impl Default for PermissionSearch {
	fn default() -> Self {
		Self {
			max_depth: 256,
			max_edges: 1024,
			max_nodes: 1024,
			page_size: 64,
		}
	}
}

impl Default for PermissionSubtree {
	fn default() -> Self {
		Self {
			max_depth: 256,
			max_objects: 1024,
			max_processes: 1024,
		}
	}
}

impl Default for FdbIndexVerification {
	fn default() -> Self {
		Self { concurrency: 64 }
	}
}

impl Default for FdbIndexRead {
	fn default() -> Self {
		Self {
			batch_size: 64,
			concurrency: 64,
			queue_size: 256,
		}
	}
}

impl Default for FdbIndexWrite {
	fn default() -> Self {
		Self {
			concurrency: 16,
			queue_size: 64 * 1024 * 1024,
			transaction_size: 1024 * 1024,
		}
	}
}

impl Default for FdbIndex {
	fn default() -> Self {
		Self {
			cleaning_partition_total: 1,
			cluster: PathBuf::from("/etc/foundationdb/fdb.cluster"),
			instance: None,
			permissions_partition_total: 1,
			process_data_fragment_size: 10_000,
			read: FdbIndexRead::default(),
			storage_and_metadata_partition_total: 1,
			storage_relation_batch_size: 1024,
			transaction_size_limit: None,
			usage_aggregation_partition_total: 1,
			usage_propagation_partition_total: 1,
			verification: FdbIndexVerification::default(),
			write: FdbIndexWrite::default(),
		}
	}
}

impl Default for LmdbIndex {
	fn default() -> Self {
		Self {
			map_size: 1_099_511_627_776,
			max_readers: 1_000,
			path: PathBuf::from("index.lmdb"),
			posix_sem_prefix: None,
			process_data_fragment_size: 10_000,
			read_channel_capacity: 256,
			read_request_batch_size: 64,
			read_transaction_concurrency: 4,
			transaction_size: 1024 * 1024,
			usage_aggregation_partition_total: 1,
			write_channel_capacity: 256,
		}
	}
}

impl Default for Indexer {
	fn default() -> Self {
		let retry = tangram_futures::retry::Options {
			backoff: Duration::from_secs(1),
			jitter: Duration::ZERO,
			max_delay: Duration::from_secs(1),
			max_retries: u64::MAX,
		};
		Self {
			archive_queue: IndexerArchiveQueue::default(),
			billing_cleanup: IndexerBillingCleanup::default(),
			cache: IndexerCache::default(),
			capture: IndexerCapture::default(),
			cleaning: IndexerCleaning::default(),
			database_index_queue: IndexerDatabaseIndexQueue::default(),
			enqueue: IndexerEnqueue::default(),
			id: None,
			index_queue: IndexerIndexQueue::default(),
			log_cache: IndexerLogCache::default(),
			object_cache: IndexerObjectCache::default(),
			request: IndexerRequest::default(),
			retry: retry.into(),
			updates: IndexerUpdates::default(),
		}
	}
}

impl Default for IndexerArchiveQueue {
	fn default() -> Self {
		Self {
			capacity: 65_536,
			channel_capacity: 1024,
			concurrency: 64,
			durable: false,
			read_batch_size: 1024,
			sequence_reservation_size: 1024,
			write_concurrency: 64,
			write_retry: queue_retry_default(),
		}
	}
}

impl Default for IndexerIndexQueue {
	fn default() -> Self {
		Self {
			capacity: 65_536,
			channel_capacity: 1024,
			concurrency: 64,
			durable: false,
			read_batch_size: 1024,
			sequence_reservation_size: 1024,
			write_concurrency: 64,
		}
	}
}

impl Default for IndexerBillingCleanup {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_hours(1),
			webhook_time_to_live: Duration::from_hours(35 * 24),
		}
	}
}

impl Default for IndexerEnqueue {
	fn default() -> Self {
		Self {
			request_size: 768 * 1024,
			retry: message_retry_default(),
		}
	}
}

impl Default for IndexerCache {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerCapture {
	fn default() -> Self {
		Self {
			batch_size: 16,
			concurrency: 4,
			delegation_time_to_live: Duration::from_hours(168),
			enabled: true,
			poll_interval: Duration::from_secs(1),
			retry_delay: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerCleaning {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			capacity: None,
			concurrency: 1,
			enabled: true,
			partitions: IndexerPartitions::default(),
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for IndexerDatabaseIndexQueue {
	fn default() -> Self {
		Self { enabled: true }
	}
}

impl Default for IndexerPartitions {
	fn default() -> Self {
		Self { end: 1, start: 0 }
	}
}

impl Default for IndexerRequest {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			concurrency: 64,
			poll_interval: Duration::from_millis(10),
			response_time_to_live: Duration::from_mins(1),
			retry: message_retry_default(),
			timeout: Duration::from_secs(1),
			wait_concurrency: 1024,
		}
	}
}

impl Default for IndexerLogCache {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			concurrency: 1,
			enabled: true,
			partitions: IndexerPartitions::default(),
			poll_interval: Duration::from_mins(1),
		}
	}
}

impl Default for IndexerUpdates {
	fn default() -> Self {
		Self {
			max_process_depth: 1024,
			permissions: IndexerUpdate::default(),
			poll_interval: Duration::from_millis(100),
			storage_and_metadata: IndexerUpdate::default(),
			usage_aggregation: IndexerUpdate::default(),
			usage_propagation: IndexerUpdate::default(),
		}
	}
}

impl Default for IndexerUpdate {
	fn default() -> Self {
		Self {
			batch_size: 1024,
			concurrency: 1,
			partitions: IndexerPartitions::default(),
		}
	}
}

impl Default for Messenger {
	fn default() -> Self {
		Self::Memory(MemoryMessenger::default())
	}
}

impl Default for MemoryMessenger {
	fn default() -> Self {
		Self {
			subscription_capacity: 65_536,
		}
	}
}

impl Default for NatsMessenger {
	fn default() -> Self {
		let url = "nats://localhost:4222".parse().unwrap();
		Self {
			credentials: None,
			password: None,
			url,
			username: None,
		}
	}
}

impl Default for Object {
	fn default() -> Self {
		Self {
			cache: None,
			permission_time_to_live: default_object_permission_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			put: ObjectPut::default(),
			put_timeout: default_object_put_timeout(),
			queue_checkpoint_interval: Duration::from_secs(1),
			time_to_live: default_time_to_live(),
			time_to_touch: default_time_to_touch(),
		}
	}
}

impl Default for ObjectPut {
	fn default() -> Self {
		Self {
			concurrent: false,
			concurrent_cache_retry: queue_retry_default(),
		}
	}
}

impl Default for ObjectCache {
	fn default() -> Self {
		let capacity =
			CapacityThreshold::Ratio(CapacityThresholdDirection::Below(CapacityThresholdBelow {
				start_below: 0.3,
				stop_at: 0.4,
			}));
		Self {
			batch_size: 1024,
			capacity,
			partition_total: 1,
			poll_interval: Duration::from_secs(10),
		}
	}
}

impl Default for Cache {
	fn default() -> Self {
		Self::Lmdb(LmdbCache::default())
	}
}

impl Default for FjallCache {
	fn default() -> Self {
		Self {
			path: PathBuf::from("cache.fjall"),
			read_batch_size: 64,
			read_channel_capacity: 256,
			read_concurrency: 4,
			write_batch_size: 8_000,
			write_channel_capacity: 256,
		}
	}
}

impl Default for LmdbCache {
	fn default() -> Self {
		Self {
			map_size: 1_099_511_627_776,
			max_readers: 1_000,
			path: PathBuf::from("cache.lmdb"),
			posix_sem_prefix: None,
			read_batch_size: 64,
			read_channel_capacity: 256,
			read_concurrency: 4,
			write_batch_size: 8_000,
			write_channel_capacity: 256,
		}
	}
}

impl Default for RocksdbCache {
	fn default() -> Self {
		Self {
			path: PathBuf::from("cache.rocksdb"),
			read_batch_size: 64,
			read_channel_capacity: 256,
			read_concurrency: 4,
			write_batch_size: 8_000,
			write_channel_capacity: 256,
		}
	}
}

impl Default for ScyllaCache {
	fn default() -> Self {
		Self {
			addr: String::new(),
			capacity: None,
			connections: None,
			get_by_positions_batch_size: 128,
			keepalive: true,
			keyspace: String::new(),
			object_concurrency: 64,
			partition_offset: 0,
			password: None,
			speculative_execution: None,
			username: None,
		}
	}
}

impl Default for ScyllaCachePrometheusCapacity {
	fn default() -> Self {
		Self {
			available_query: String::new(),
			time_to_live: Duration::from_secs(1),
			total_query: String::new(),
			url: "http://localhost:9090".parse().unwrap(),
		}
	}
}

impl Default for Process {
	fn default() -> Self {
		Self {
			attach: ProcessAttach::default(),
			children_wakeup_interval: Duration::from_mins(1),
			control: tg::process::control::Config::default(),
			control_channel_capacity: 512,
			control_service: service_default(),
			default_children_page_size: 256,
			default_log_read_size: 4096,
			id_proof_window: Duration::from_mins(2),
			local_control_channel_capacity: 256,
			log_cache_partition_total: 1,
			log_time_to_live: Duration::from_hours(1),
			permission_time_to_live: default_process_permission_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			push_retry: Retry {
				max_retries: 600,
				..sync_retry_default()
			},
			spawn: Spawn::default(),
			status_wakeup_interval: Duration::from_mins(1),
			stdio_log_batch: ProcessStdioLogBatch::default(),
			stdio_open_retry: Retry {
				backoff: Duration::from_millis(10),
				jitter: Duration::from_millis(10),
				max_delay: Duration::from_secs(1),
				max_retries: u64::MAX,
			},
			stdio_open_timeout: Duration::from_secs(10),
			stdio_relay: tangram_messenger::relay::Options {
				ack_delay: Duration::from_millis(100),
				ack_threshold: 1024 * 1024,
				message_overhead: 512,
				retry: tangram_futures::retry::Options {
					backoff: Duration::from_millis(250),
					jitter: Duration::from_millis(50),
					max_delay: Duration::from_secs(1),
					max_retries: 10,
				},
				window: 2 * 1024 * 1024,
			},
			stdio_relay_retry: Retry {
				backoff: Duration::from_millis(100),
				jitter: Duration::from_millis(100),
				max_delay: Duration::from_secs(1),
				max_retries: 8,
			},
			stdio_retire_timeout: Duration::from_secs(10),
			stdio_wakeup_interval: Duration::from_mins(1),
			sync_channel_capacity: 1024,
			time_to_live: default_time_to_live(),
			time_to_touch: default_time_to_touch(),
		}
	}
}

impl Default for Pagination {
	fn default() -> Self {
		Self {
			default_limit: 100,
			max_limit: 1000,
		}
	}
}

impl Default for ProcessAttach {
	fn default() -> Self {
		Self {
			high_priority_channel_capacity: 64,
			low_priority_channel_capacity: 16,
			max_operations: 64,
			max_pending_messages: 64,
			max_unacknowledged_responses: 196,
			service: service_default(),
			spawn_channel_capacity: 64,
		}
	}
}

impl Default for ProcessStdioLogBatch {
	fn default() -> Self {
		Self {
			channel_capacity: 128,
			max_chunks: 64,
			max_size: 32 * 1024,
		}
	}
}

impl Default for Spawn {
	fn default() -> Self {
		Self {
			authorization_batch_size: 16,
			create_delay: Duration::from_millis(10),
			host: None,
		}
	}
}

impl Default for Progress {
	fn default() -> Self {
		Self {
			channel_capacity: tg::progress::DEFAULT_CHANNEL_CAPACITY,
			interval: Duration::from_millis(100),
		}
	}
}

impl Default for Read {
	fn default() -> Self {
		Self {
			default_size: 65_536,
			index_batch_size: 128,
		}
	}
}

impl Default for Reconnect {
	fn default() -> Self {
		let options = tangram_futures::retry::Options::default();
		Self {
			backoff: options.backoff,
			jitter: options.jitter,
			max_delay: options.max_delay,
			max_retries: options.max_retries,
		}
	}
}

impl Default for RemoteCache {
	fn default() -> Self {
		Self {
			time_to_live: Duration::from_mins(5),
		}
	}
}

impl Default for Runner {
	fn default() -> Self {
		Self {
			backend: RunnerBackend::default(),
			control_channel_capacity: 256,
			cpu_affinity: true,
			cpus: None,
			heartbeat_interval: Duration::from_secs(1),
			id: None,
			javascript: JavaScript::default(),
			log_buffer_size: 16 * 1024 * 1024,
			log_channel_capacity: 256,
			memory: None,
			memory_sampling_interval: Duration::from_secs(1),
			overcommit: tg::runner::Overcommit::default(),
			process_control_channel_capacity: 256,
			process_state_time_to_live: Duration::from_mins(1),
			progress_channel_capacity: 16,
			progress_log_delay: Duration::from_secs(2),
			progress_log_interval: Duration::from_secs(1),
			progress_update_interval: Duration::from_millis(100),
			push_concurrency: None,
			remote: None,
			resources: RunnerResources::default(),
			restart_delay: Duration::from_secs(1),
			sandbox_channel_capacity: 256,
			sandbox_pool_size: None,
			sandbox_state_time_to_live: Duration::from_mins(1),
			sandboxes: None,
			scheduler_time_to_live: Duration::from_secs(10),
			stdio_buffer_chunks: 16 * 1024,
			stdio_buffer_size: 8 * 1024 * 1024,
			stdio_drain_timeout: Duration::from_secs(1),
			stdio_drained_time_to_live: Duration::from_secs(10),
			stopped_sandbox_interval: Duration::from_mins(1),
			stopped_sandbox_report_batch_size: 256,
			storage: None,
			token: None,
		}
	}
}

impl Default for Scheduler {
	fn default() -> Self {
		Self {
			cache: SchedulerCache::default(),
			default_cpu: tg::sandbox::Cpu::default(),
			default_memory: tg::sandbox::Resource::default(),
			default_storage: tg::sandbox::Resource::default(),
			durable: false,
			hosts: BTreeSet::from([tg::host::current().to_owned()]),
			id: None,
			max_offer_failures: default_scheduler_max_offer_failures(),
			max_offers: default_scheduler_max_offers(),
			max_offers_per_runner: default_scheduler_max_offers_per_runner(),
			offer_retry: message_retry_default(),
			offer_timeout: Duration::from_secs(10),
			owner_ancestors_time_to_live: Duration::from_mins(1),
			queue_capacity: default_scheduler_queue_capacity(),
			request: SchedulerRequest::default(),
			restart_delay: Duration::from_secs(1),
			runner_time_to_live: Duration::from_secs(10),
			unplaceable_timeout: Some(Duration::from_secs(10)),
		}
	}
}

impl Default for SchedulerCache {
	fn default() -> Self {
		Self {
			poll_interval: Duration::from_secs(1),
		}
	}
}

impl Default for SchedulerRequest {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			concurrency: 64,
			response_time_to_live: Duration::from_mins(1),
			retry: message_retry_default(),
			timeout: Duration::from_secs(10),
		}
	}
}

impl Default for Sandbox {
	fn default() -> Self {
		Self {
			build_attempts: 3,
			cgroup_cleanup_interval: Duration::from_millis(10),
			cgroup_cleanup_timeout: Duration::from_secs(5),
			connect_timeout: Duration::from_secs(30),
			control_channel_capacity: 256,
			control_service: service_default(),
			default_processes_page_size: 256,
			http2: tangram_http::http2::Config::default(),
			id_proof_window: Duration::from_mins(2),
			network: SandboxNetwork::default(),
			nice: 5,
			permission_time_to_live: default_sandbox_permission_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			process_permission_time_to_live: default_process_permission_time_to_live(),
			process_permission_time_to_touch: default_time_to_touch(),
			processes_wakeup_interval: Duration::from_mins(1),
			request_timeout: Duration::from_mins(1),
			shutdown_timeout: Duration::from_secs(5),
			status_wakeup_interval: Duration::from_mins(1),
			time_to_live: default_time_to_live(),
		}
	}
}

impl Default for CloudHypervisorBackend {
	fn default() -> Self {
		Self {
			cloud_hypervisor_path: None,
			dax: Some(Dax::default()),
			kernel_path: PathBuf::new(),
			listener_port: 8476,
			max_cpu: 8,
			max_memory: 8 * 1024 * 1024 * 1024,
			network_interface_timeout: Duration::from_secs(5),
			ready_timeout: Duration::from_mins(1),
			serial_connect_interval: Duration::from_millis(10),
			serial_connect_timeout: Duration::from_secs(10),
			snapshot: None,
			snapshot_cpu: 1,
			snapshot_memory: 512 * 1024 * 1024,
		}
	}
}

impl Default for Dax {
	fn default() -> Self {
		Self {
			window_size: 8 * 1024 * 1024 * 1024,
		}
	}
}

impl Default for SandboxNetwork {
	fn default() -> Self {
		Self {
			dns: default_dns(),
			firewall: SandboxNetworkFirewall::default(),
			ip_ranges: default_ip_ranges(),
			startup_timeout: Duration::from_secs(5),
		}
	}
}

impl Default for Sync {
	fn default() -> Self {
		Self {
			channel_capacity: 4096,
			get: SyncGet::default(),
			max_frame_size: tg::sync::Config::default().max_frame_size,
			message_channel_capacity: 256,
			metadata_poll_interval: Duration::from_secs(1),
			permission_time_to_live: default_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			progress_interval: Duration::from_millis(100),
			push_channel_capacity: 1024,
			put: SyncPut::default(),
			retry: sync_retry_default(),
			service: service_default(),
		}
	}
}

impl Default for SyncGet {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			checkout: SyncGetCheckout::default(),
			checkout_pointers: true,
			database: SyncGetDatabase::default(),
			index: SyncGetIndex::default(),
			queue: SyncGetQueue::default(),
			store: SyncGetStore::default(),
		}
	}
}

impl Default for SyncGetCheckout {
	fn default() -> Self {
		Self {
			batch_size: 64,
			channel_capacity: 64,
			max_read_handles: 32,
			max_write_handles: 32,
		}
	}
}

impl Default for SyncGetDatabase {
	fn default() -> Self {
		Self { batch_size: 128 }
	}
}

impl Default for SyncGetIndex {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncGetQueue {
	fn default() -> Self {
		Self {
			checkout_batch_size: 64,
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncGetStore {
	fn default() -> Self {
		Self {
			fjall: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			lmdb: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			memory: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1,
				object_max_bytes: u64::MAX,
			},
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
			rocksdb: SyncGetStoreObject {
				object_concurrency: 1,
				object_max_batch: 1_000,
				object_max_bytes: 1_000_000,
			},
			scylla: SyncGetStoreObject {
				object_concurrency: 64,
				object_max_batch: 1_000,
				object_max_bytes: 65_536,
			},
		}
	}
}

impl Default for SyncPut {
	fn default() -> Self {
		Self {
			channel_capacity: 256,
			index: SyncPutIndex::default(),
			queue: SyncPutQueue::default(),
			resolve: SyncPutResolve::default(),
			store: SyncPutStore::default(),
		}
	}
}

impl Default for SyncPutIndex {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncPutQueue {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for SyncPutResolve {
	fn default() -> Self {
		Self {
			batch_size: 16,
			batch_timeout: Duration::ZERO,
		}
	}
}

impl Default for SyncPutStore {
	fn default() -> Self {
		Self {
			object_batch_size: 16,
			object_batch_timeout: Duration::ZERO,
			object_concurrency: 8,
			process_batch_size: 16,
			process_batch_timeout: Duration::ZERO,
			process_concurrency: 8,
		}
	}
}

impl Default for Usage {
	fn default() -> Self {
		Self {
			day_time_to_live: Duration::from_hours(45 * 24),
			delta_time_to_live: Duration::from_hours(2),
			enabled: false,
			hour_time_to_live: Duration::from_hours(36),
			month_time_to_live: Duration::from_hours(365 * 24),
			week_time_to_live: Duration::from_hours(6 * 7 * 24),
		}
	}
}

impl Default for Vfs {
	fn default() -> Self {
		Self {
			app_group_identifier: None,
			directory_snapshot_cache_capacity: 64 * 1024 * 1024,
			directory_snapshot_read_entry_limit: 65_536,
			fuse: VfsFuse::default(),
			io: VfsIo::Auto,
			kind: VfsKind::Auto,
			nfs: VfsNfs::default(),
			passthrough: VfsPassthrough::Auto,
			sqpoll: true,
		}
	}
}

impl Default for VfsFuse {
	fn default() -> Self {
		Self {
			io_uring_completion_batch_size: 64,
			io_uring_max_retired_slots_per_worker: 8,
			io_uring_max_slots_per_queue: 4,
			io_uring_max_worker_count: 8,
			io_uring_payload_memory_budget: 256 * 1024 * 1024,
			io_uring_startup_timeout: Duration::from_secs(5),
			max_write: 1024 * 1024,
			mount_ready_timeout: Duration::from_secs(5),
			read_write_async_concurrency: 64,
			read_write_async_queue_depth: 64,
			read_write_max_reader_count: 8,
			sqpoll_entries: 256,
			sqpoll_idle: Duration::from_secs(2),
		}
	}
}

impl Default for VfsNfs {
	fn default() -> Self {
		let host = if cfg!(target_os = "macos") {
			"Tangram"
		} else {
			"localhost"
		};
		Self {
			host: host.to_owned(),
			lease_reaper_interval: Duration::from_secs(15),
			lease_time: Duration::from_mins(1),
			max_array_length: 65_536,
			max_compound_operations: 128,
			max_connections: 64,
			max_global_in_flight_requests: 64,
			max_in_flight_requests_per_connection: 8,
			max_name_length: 512,
			max_pending_responses: 1,
			max_read_size: 2 * 1024 * 1024,
			max_record_size: 4 * 1024 * 1024,
			port: 0,
			readdir_concurrency: 16,
		}
	}
}

impl Default for Watch {
	fn default() -> Self {
		Self {
			barrier: WatchBarrier::Scan,
			channel_capacity: 1024,
			time_to_live: Duration::from_hours(1),
		}
	}
}

impl Default for WatchBarrierSentinel {
	fn default() -> Self {
		Self {
			settle: Duration::from_millis(50),
		}
	}
}

impl Default for Write {
	fn default() -> Self {
		Self {
			checkout_pointers: true,
		}
	}
}

impl From<tangram_futures::retry::Options> for Retry {
	fn from(value: tangram_futures::retry::Options) -> Self {
		Self {
			backoff: value.backoff,
			jitter: value.jitter,
			max_delay: value.max_delay,
			max_retries: value.max_retries,
		}
	}
}

impl From<Retry> for tangram_futures::retry::Options {
	fn from(value: Retry) -> Self {
		Self {
			backoff: value.backoff,
			jitter: value.jitter,
			max_delay: value.max_delay,
			max_retries: value.max_retries,
		}
	}
}

fn default_ip_ranges() -> Vec<IpRange> {
	vec!["172.18.0.4-172.31.255.255".parse().unwrap()]
}

fn default_dns() -> Vec<Ipv4Addr> {
	Vec::new()
}

fn permission_initial_default() -> PermissionSearches {
	let ancestor = PermissionSearch::default();
	let descendant = PermissionSearch::default();
	let subtree = PermissionSubtree {
		max_depth: 0,
		max_objects: 0,
		max_processes: 0,
	};

	PermissionSearches {
		ancestor,
		descendant,
		subtree,
	}
}

#[expect(
	clippy::cast_precision_loss,
	reason = "the ratio does not require integer precision"
)]
fn capacity_ratio(value: u64, total: u64) -> f64 {
	value as f64 / total as f64
}

fn database_retry_default() -> Retry {
	let options = tangram_futures::retry::Options {
		max_retries: 20,
		..tangram_futures::retry::Options::default()
	};
	Retry {
		backoff: options.backoff,
		jitter: options.jitter,
		max_delay: options.max_delay,
		max_retries: options.max_retries,
	}
}

fn message_retry_default() -> Retry {
	let options = tangram_futures::retry::Options {
		max_retries: u64::MAX,
		..tangram_futures::retry::Options::default()
	};
	Retry {
		backoff: options.backoff,
		jitter: options.jitter,
		max_delay: options.max_delay,
		max_retries: options.max_retries,
	}
}

fn archive_retry_default() -> Retry {
	Retry {
		backoff: Duration::from_secs(1),
		jitter: Duration::ZERO,
		max_delay: Duration::from_secs(1),
		max_retries: u64::MAX,
	}
}

fn queue_retry_default() -> Retry {
	// Keep the default retry duration longer than the default object put timeout.
	Retry {
		backoff: Duration::from_millis(25),
		jitter: Duration::from_millis(25),
		max_delay: Duration::from_secs(1),
		max_retries: 64,
	}
}

fn default_object_put_timeout() -> Duration {
	Duration::from_secs(30)
}

fn default_time_to_live() -> Duration {
	Duration::from_hours(24)
}

fn default_object_permission_time_to_live() -> Duration {
	Duration::from_hours(24)
}

fn default_process_permission_time_to_live() -> Duration {
	Duration::from_hours(24)
}

fn default_sandbox_permission_time_to_live() -> Duration {
	Duration::from_hours(24)
}

fn default_time_to_touch() -> Duration {
	Duration::from_hours(1)
}

fn default_login_interval() -> Duration {
	Duration::from_secs(5)
}

fn default_login_time_to_live() -> Duration {
	Duration::from_mins(15)
}

fn default_token_string_time_to_live() -> Duration {
	Duration::from_hours(24)
}

fn service_default() -> tangram_messenger::service::Options {
	tangram_messenger::service::Options {
		attempt_time_to_live: Duration::from_secs(10),
		heartbeat_interval: Duration::from_secs(1),
		idle_timeout: Duration::from_secs(60),
		request_ack_timeout: Duration::from_secs(1),
		retry: tangram_futures::retry::Options {
			backoff: Duration::from_millis(100),
			jitter: Duration::from_millis(100),
			max_delay: Duration::from_secs(1),
			max_retries: 5,
		},
	}
}

fn sync_retry_default() -> Retry {
	let options = tangram_futures::retry::Options::default();
	Retry {
		backoff: options.backoff,
		jitter: options.jitter,
		max_delay: options.max_delay,
		max_retries: options.max_retries,
	}
}

fn default_roles() -> BTreeSet<Role> {
	[Role::Api, Role::Indexer, Role::Runner, Role::Scheduler]
		.into_iter()
		.collect()
}

fn default_scheduler_queue_capacity() -> usize {
	1024
}

fn default_scheduler_max_offer_failures() -> usize {
	8
}

fn default_scheduler_max_offers() -> usize {
	256
}

fn default_scheduler_max_offers_per_runner() -> usize {
	16
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn hardening_preserves_optional_storage_limits() {
		for maximum in [None, Some(2_147_483_648)] {
			let config = BuiltinBackend {
				harden: true,
				max_filesystem_size: maximum,
				..Default::default()
			};
			let backend = RunnerBackend::Builtin(config);
			let resources = backend.resources(&RunnerResources::default());
			assert_eq!(resources.max_filesystem_size, maximum);
		}
	}
}
