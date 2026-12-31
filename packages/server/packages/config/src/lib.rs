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

mod indexer;
mod process;
mod runner;
mod scheduler;
mod sync;
mod validate;

pub use {
	indexer::{
		Indexer, IndexerArchiveQueue, IndexerBillingCleanup, IndexerCache, IndexerCapture,
		IndexerCleaning, IndexerDatabaseIndexQueue, IndexerEnqueue, IndexerIndexQueue,
		IndexerIndexQueues, IndexerLogCache, IndexerObjectCache, IndexerPartitions, IndexerRequest,
		IndexerUpdate, IndexerUpdates,
	},
	process::{
		Process, ProcessAttach, ProcessChildren, ProcessLog, ProcessStdio, ProcessStdioLogBatch,
		Spawn,
	},
	runner::{
		BubblewrapBackend, BuiltinBackend, CloudHypervisorBackend, Dax, FilesystemProjectIds,
		GvisorBackend, IdMap, IdMaps, Ids, JavaScript, JavaScriptEngine, Runner, RunnerBackend,
		RunnerCapacity, RunnerLog, RunnerProgress, RunnerResources, RunnerStdio,
	},
	scheduler::{Scheduler, SchedulerCache, SchedulerDefaults, SchedulerOffers, SchedulerRequest},
	sync::{
		Sync, SyncGet, SyncGetCheckout, SyncGetDatabase, SyncGetIndex, SyncGetQueue, SyncGetStore,
		SyncGetStoreObject, SyncPut, SyncPutIndex, SyncPutQueue, SyncPutResolve, SyncPutStore,
	},
	tangram_sandbox::ip::Range as IpRange,
};

#[derive(Clone, derive_more::Debug)]
pub struct Config {
	pub access: tg::server::Access,

	pub archive: Option<Archive>,

	pub authentication: Authentication,

	pub billing: Option<Billing>,

	pub cache: Cache,

	pub checkin: Checkin,

	pub checkout: Checkout,

	pub checkpoints: bool,

	pub clock: Option<Clock>,

	pub control: Control,

	pub database: Database,

	pub directory: Option<PathBuf>,

	pub error: ErrorOptions,

	pub http: Http,

	pub index: Index,

	pub indexer: Indexer,

	pub instance: Option<String>,

	pub manager: Option<tg::server::Manager>,

	pub messenger: Messenger,

	pub multi_server: bool,

	pub node: Node,

	pub object: Object,

	pub pagination: Pagination,

	pub process: Process,

	pub progress: Progress,

	pub read: Read,

	pub region: Option<String>,

	pub regions: Regions,

	pub remotes: Remotes,

	pub responses: Responses,

	pub roles: BTreeSet<Role>,

	pub runner: Runner,

	pub sandbox: Sandbox,

	pub scheduler: Scheduler,

	pub secrets: Secrets,

	pub sync: Sync,

	pub temp: Temp,

	pub usage: Usage,

	pub verification: Verification,

	pub version: Option<String>,

	pub version_check: VersionCheck,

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

	pub connect_retry: Retry,

	pub connect_timeout: Duration,

	pub endpoint: Uri,

	pub express: bool,

	pub path_style: bool,

	pub pool: ArchivePool,

	pub region: String,

	pub request_retry: Retry,

	pub request_timeout: Duration,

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

#[derive(Clone, Debug, Default)]
pub struct ErrorOptions {
	pub internal_locations: bool,
}

#[derive(Clone, derive_more::Debug, Default)]
pub struct Regions {
	pub client: Client,

	pub entries: Option<Vec<Region>>,

	pub primary: Option<String>,

	#[debug(skip)]
	pub secret: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub struct Remotes {
	pub client: Client,
	pub entries: Option<BTreeMap<String, Remote>>,
}

#[derive(Clone, Debug, Default)]
pub struct Temp {
	pub preserve: bool,
}

#[derive(Clone, Debug)]
pub struct VersionCheck {
	pub enabled: bool,
	pub interval: Duration,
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
pub struct Node {
	pub index_batch_size: usize,
	pub write_retry: Retry,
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
	pub search_delay: Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub struct VerificationPermissions {
	pub cache: PermissionCache,
	pub max_ancestor_hints: usize,
	pub max_ancestor_retries: usize,
	pub max_ancestor_visits: usize,
	pub max_tag_read_attempts: usize,
	pub searches: PermissionSearchSettings,
	pub unnamed: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PermissionSearchSettings {
	pub named: PermissionSearchPhases,
	pub unnamed: PermissionSearchPhases,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PermissionSearchPhases {
	pub final_: PermissionSearches,
	pub initial: PermissionSearches,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PermissionCache {
	pub batch_size: usize,
	pub batch_timeout: Duration,
	pub channel_capacity: usize,
	pub enabled: Option<bool>,
	pub named_time_to_live: Duration,
	pub near_cache_capacity: u64,
	pub time_to_live: Duration,
}

#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct PermissionSearches {
	pub ancestor: PermissionSearch,
	pub descendant: PermissionSearch,
	pub subtree: PermissionSubtree,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct PermissionSearch {
	pub max_depth: usize,
	pub max_edges: usize,
	pub max_nodes: usize,
	pub page_size: usize,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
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
	pub enabled: bool,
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

	/// The maximum size in bytes of each stored value fragment.
	pub fragment_size: usize,

	pub instance: Option<String>,

	pub permissions_partition_total: u64,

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
	pub time_to_live: Duration,
	pub time_to_touch: Duration,
}

#[derive(Clone, Debug)]
pub struct ObjectPut {
	/// Whether this server, when it puts an object, writes it to the cache concurrently with enqueueing its index and archive writes, instead of before. Its object writes then say that the object may not be in the cache yet, so that the indexer waits for it.
	pub concurrent: bool,

	/// The retry for an indexer's wait for the cache put of an object write that does not say that its object is in the cache, before it discards the index write.
	pub concurrent_cache_retry: Retry,

	pub timeout: Duration,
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
pub struct Progress {
	pub interval: Duration,
}

#[derive(Clone, Debug)]
pub struct Read {
	pub default_size: u64,
}

#[derive(Clone, Debug)]
pub struct Region {
	pub client: Client,
	pub name: String,
	pub url: Uri,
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
	pub request_retry: Retry,
	pub stream_retry: Retry,
}

#[derive(Clone, Debug)]
pub struct Responses {
	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct Sandbox {
	pub build_attempts: usize,

	pub cgroup: SandboxCgroup,

	/// The time that a sandbox has to spawn, connect, and send its namespaces when it starts.
	pub connect_timeout: Duration,

	pub control_channel_capacity: usize,

	pub control_service: tangram_messenger::service::Options,

	pub http2: tangram_http::http2::Config,

	pub id_proof_window: Duration,

	pub network: SandboxNetwork,

	pub nice: u8,

	pub permission_time_to_live: Duration,

	pub permission_time_to_touch: Duration,

	pub process_permission_time_to_live: Duration,

	pub process_permission_time_to_touch: Duration,

	pub processes: SandboxProcesses,

	pub request_timeout: Duration,

	pub shutdown_timeout: Duration,

	pub status_wakeup_interval: Duration,

	pub time_to_live: Duration,
}

#[derive(Clone, Debug)]
pub struct SandboxCgroup {
	pub cleanup_interval: Duration,
	pub cleanup_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct SandboxProcesses {
	pub default_page_size: u64,
	pub wakeup_interval: Duration,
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
	pub io_uring: VfsFuseIoUring,
	pub max_write: usize,
	pub mount_ready_timeout: Duration,
	pub read_write: VfsFuseReadWrite,
	pub sqpoll_entries: u32,
	pub sqpoll_idle: Duration,
}

#[derive(Clone, Debug)]
pub struct VfsFuseIoUring {
	pub completion_batch_size: usize,
	pub max_retired_slots_per_worker: usize,
	pub max_slots_per_queue: usize,
	pub max_worker_count: usize,
	pub payload_memory_budget: usize,
	pub startup_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct VfsFuseReadWrite {
	pub async_concurrency: usize,
	pub async_queue_depth: usize,
	pub max_reader_count: usize,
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
	pub fn permission_cache_enabled(&self) -> bool {
		self.verification
			.permissions
			.cache
			.enabled
			.unwrap_or(self.multi_server && matches!(self.cache, Cache::Scylla(_)))
	}

	#[must_use]
	pub fn primary_region(&self) -> Option<&str> {
		self.regions.primary.as_deref()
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

impl VerificationPermissions {
	#[must_use]
	pub fn requires_permission(&self, permission: tg::authorization::Permission) -> bool {
		self.unnamed || !permission.is_read_like() || !Self::is_unnamed(permission.kind())
	}

	#[must_use]
	pub fn is_unnamed(kind: tg::authorization::ResourceKind) -> bool {
		use tg::authorization::ResourceKind;
		matches!(
			kind,
			ResourceKind::Object | ResourceKind::Process | ResourceKind::Sandbox
		)
	}
}

impl PermissionSearchSettings {
	#[must_use]
	pub fn for_kind(&self, kind: tg::authorization::ResourceKind) -> &PermissionSearchPhases {
		if VerificationPermissions::is_unnamed(kind) {
			&self.unnamed
		} else {
			&self.named
		}
	}
}

impl Default for PermissionSearchSettings {
	fn default() -> Self {
		Self {
			named: PermissionSearchPhases::named(),
			unnamed: PermissionSearchPhases::disabled(),
		}
	}
}

impl PermissionSearchPhases {
	#[must_use]
	pub fn named() -> Self {
		let searches = PermissionSearches {
			ancestor: PermissionSearch {
				max_depth: 32,
				max_edges: 4096,
				max_nodes: 1024,
				page_size: 64,
			},
			..PermissionSearches::disabled()
		};
		Self {
			initial: searches.clone(),
			final_: searches,
		}
	}

	#[must_use]
	pub fn unnamed() -> Self {
		Self {
			initial: permission_initial_default(),
			final_: PermissionSearches::default(),
		}
	}

	/// Search only for the permissions on a resource and on the items in its subtree, without searching their ancestors.
	#[must_use]
	pub fn subtree() -> Self {
		let searches = PermissionSearches {
			ancestor: PermissionSearch {
				max_depth: 0,
				max_edges: 4096,
				max_nodes: 4096,
				page_size: 64,
			},
			subtree: PermissionSubtree::default(),
			..PermissionSearches::disabled()
		};
		Self {
			initial: searches.clone(),
			final_: searches,
		}
	}

	#[must_use]
	pub fn disabled() -> Self {
		Self {
			initial: PermissionSearches::disabled(),
			final_: PermissionSearches::disabled(),
		}
	}
}

impl PermissionSearches {
	#[must_use]
	pub fn disabled() -> Self {
		let search = PermissionSearch {
			max_depth: 0,
			max_edges: 0,
			max_nodes: 0,
			..PermissionSearch::default()
		};
		Self {
			ancestor: search.clone(),
			descendant: search,
			subtree: PermissionSubtree {
				max_depth: 0,
				max_objects: 0,
				max_processes: 0,
			},
		}
	}
}

impl Default for Node {
	fn default() -> Self {
		Self {
			index_batch_size: 128,
			write_retry: tangram_futures::retry::Options::default().into(),
		}
	}
}

impl Default for Verification {
	fn default() -> Self {
		Self {
			permissions: VerificationPermissions::default(),
			search_delay: Duration::from_millis(10),
		}
	}
}

impl Default for VerificationPermissions {
	fn default() -> Self {
		Self {
			cache: PermissionCache::default(),
			max_ancestor_hints: 64,
			max_ancestor_retries: 8,
			max_ancestor_visits: 1024,
			max_tag_read_attempts: 3,
			searches: PermissionSearchSettings::default(),
			unnamed: true,
		}
	}
}

impl Default for PermissionCache {
	fn default() -> Self {
		Self {
			batch_size: 16,
			batch_timeout: Duration::ZERO,
			channel_capacity: 4096,
			enabled: None,
			named_time_to_live: Duration::from_secs(60),
			near_cache_capacity: 100_000,
			time_to_live: Duration::from_hours(1),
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

impl Default for Config {
	fn default() -> Self {
		Self {
			access: tg::server::Access::User,
			archive: None,
			authentication: Authentication::default(),
			billing: None,
			cache: Cache::default(),
			checkin: Checkin::default(),
			checkout: Checkout::default(),
			checkpoints: false,
			clock: None,
			control: Control::default(),
			database: Database::default(),
			directory: None,
			error: ErrorOptions::default(),
			http: Http::default(),
			index: Index::default(),
			indexer: Indexer::default(),
			instance: None,
			manager: None,
			messenger: Messenger::default(),
			multi_server: false,
			node: Node::default(),
			object: Object::default(),
			pagination: Pagination::default(),
			process: Process::default(),
			progress: Progress::default(),
			read: Read::default(),
			region: None,
			regions: Regions::default(),
			remotes: Remotes::default(),
			responses: Responses::default(),
			roles: default_roles(),
			runner: Runner::default(),
			sandbox: Sandbox::default(),
			scheduler: Scheduler::default(),
			secrets: Secrets::default(),
			sync: Sync::default(),
			temp: Temp::default(),
			usage: Usage::default(),
			verification: Verification::default(),
			version: None,
			version_check: VersionCheck::default(),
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
			connect_retry: tangram_futures::retry::Options::default().into(),
			connect_timeout: Duration::from_secs(1),
			endpoint: "https://s3.amazonaws.com".parse().unwrap(),
			express: false,
			path_style: false,
			pool: ArchivePool::default(),
			region: String::new(),
			request_retry: tangram_futures::retry::Options::default().into(),
			request_timeout: Duration::from_mins(1),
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

impl Default for VersionCheck {
	fn default() -> Self {
		Self {
			enabled: true,
			interval: Duration::from_hours(1),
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
			enabled: true,
			time_to_touch: default_time_to_touch(),
		}
	}
}

impl Client {
	#[must_use]
	pub fn arg(&self) -> tg::Arg {
		tg::Arg {
			pool: self.pool,
			request_retry: self.request_retry.clone().into(),
			stream_retry: self.stream_retry.clone().into(),
			..Default::default()
		}
	}
}

impl Default for Client {
	fn default() -> Self {
		let defaults = tg::Arg::default();
		Self {
			pool: defaults.pool,
			request_retry: defaults.request_retry.into(),
			stream_retry: defaults.stream_retry.into(),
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
			fragment_size: 10_000,
			instance: None,
			permissions_partition_total: 1,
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
			timeout: default_object_put_timeout(),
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
			get_by_positions_batch_size: 100,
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

impl Default for Pagination {
	fn default() -> Self {
		Self {
			default_limit: 100,
			max_limit: 1000,
		}
	}
}

impl Default for Progress {
	fn default() -> Self {
		Self {
			interval: Duration::from_millis(100),
		}
	}
}

impl Default for Read {
	fn default() -> Self {
		Self {
			default_size: 65_536,
		}
	}
}

impl Default for Responses {
	fn default() -> Self {
		Self {
			time_to_live: Duration::from_mins(5),
		}
	}
}

impl Default for Sandbox {
	fn default() -> Self {
		Self {
			build_attempts: 3,
			cgroup: SandboxCgroup::default(),
			connect_timeout: Duration::from_secs(30),
			control_channel_capacity: 256,
			control_service: service_default(),
			http2: tangram_http::http2::Config::default(),
			id_proof_window: Duration::from_mins(2),
			network: SandboxNetwork::default(),
			nice: 5,
			permission_time_to_live: default_sandbox_permission_time_to_live(),
			permission_time_to_touch: default_time_to_touch(),
			process_permission_time_to_live: default_process_permission_time_to_live(),
			process_permission_time_to_touch: default_time_to_touch(),
			processes: SandboxProcesses::default(),
			request_timeout: Duration::from_mins(1),
			shutdown_timeout: Duration::from_secs(5),
			status_wakeup_interval: Duration::from_mins(1),
			time_to_live: default_time_to_live(),
		}
	}
}

impl Default for SandboxCgroup {
	fn default() -> Self {
		Self {
			cleanup_interval: Duration::from_millis(10),
			cleanup_timeout: Duration::from_secs(5),
		}
	}
}

impl Default for SandboxProcesses {
	fn default() -> Self {
		Self {
			default_page_size: 256,
			wakeup_interval: Duration::from_mins(1),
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
			io_uring: VfsFuseIoUring::default(),
			max_write: 1024 * 1024,
			mount_ready_timeout: Duration::from_secs(5),
			read_write: VfsFuseReadWrite::default(),
			sqpoll_entries: 256,
			sqpoll_idle: Duration::from_secs(2),
		}
	}
}

impl Default for VfsFuseIoUring {
	fn default() -> Self {
		Self {
			completion_batch_size: 64,
			max_retired_slots_per_worker: 8,
			max_slots_per_queue: 4,
			max_worker_count: 8,
			payload_memory_budget: 256 * 1024 * 1024,
			startup_timeout: Duration::from_secs(5),
		}
	}
}

impl Default for VfsFuseReadWrite {
	fn default() -> Self {
		Self {
			async_concurrency: 64,
			async_queue_depth: 64,
			max_reader_count: 8,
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

fn default_roles() -> BTreeSet<Role> {
	[Role::Api, Role::Indexer, Role::Runner, Role::Scheduler]
		.into_iter()
		.collect()
}
