use {
	self::merge::Merge as _,
	crate::Cli,
	serde_with::{DisplayFromStr, DurationSecondsWithFrac, serde_as},
	std::{
		collections::{BTreeMap, BTreeSet},
		net::Ipv4Addr,
		path::{Path, PathBuf},
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_uri::Uri,
};

mod indexer;
mod merge;
mod process;
mod runner;
mod scheduler;
mod sync;

pub use {
	indexer::{
		Indexer, IndexerArchiveQueue, IndexerBillingCleanup, IndexerCache, IndexerCapture,
		IndexerCleaning, IndexerDatabaseIndexQueue, IndexerEnqueue, IndexerIndexQueue,
		IndexerLogCache, IndexerObjectCache, IndexerPartitions, IndexerRequest, IndexerUpdate,
		IndexerUpdates,
	},
	process::{
		Process, ProcessAttach, ProcessChildren, ProcessLog, ProcessStdio, ProcessStdioLogBatch,
		Spawn, StdioRelay,
	},
	runner::{
		BubblewrapBackend, BuiltinBackend, CloudHypervisorBackend, Dax, FilesystemProjectIds,
		GvisorBackend, IdMap, JavaScript, JavaScriptEngine, Runner, RunnerBackend, RunnerCapacity,
		RunnerLog, RunnerProgress, RunnerResources, RunnerStdio,
	},
	scheduler::{Scheduler, SchedulerCache, SchedulerDefaults, SchedulerOffers, SchedulerRequest},
	sync::{
		SyncGet, SyncGetCheckout, SyncGetDatabase, SyncGetIndex, SyncGetQueue, SyncGetStore,
		SyncGetStoreObject, SyncOptions, SyncPut, SyncPutIndex, SyncPutQueue, SyncPutResolve,
		SyncPutStore,
	},
};

const SYSTEM_CONFIG_PATH: &str = "/etc/tangram/config.json";

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Config {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub archive: Option<Archive>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub authentication: Option<Authentication>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub billing: Option<Billing>,

	/// Configure the builtin commands.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub builtin: Option<BuiltinOptions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<Cache>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkin: Option<Checkin>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<Checkout>,

	/// Enable checkpoints for coordinating tests.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkpoints: Option<bool>,

	/// Configure the client.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client: Option<Client>,

	/// Use a virtual clock starting at the configured time.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub clock: Option<Clock>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control: Option<Control>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database: Option<Database>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub error: Option<ErrorOptions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http: Option<Http>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<Index>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub indexer: Option<Indexer>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub instance: Option<String>,

	/// Configure the server's log, which the server writes to files in the `log` directory of its directory when this is `true` or an object, or when `tangram serve` is run with `--log` and this is absent.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log: Option<BoolOr<Log>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub messenger: Option<Messenger>,

	/// Share state across servers using PostgreSQL, `FoundationDB`, Scylla and NATS. Disable checkouts and run each runner on a separate single-server instance.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub multi_server: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub node: Option<Node>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object: Option<Object>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pagination: Option<Pagination>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process: Option<Process>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<Progress>,

	/// Configure the publish command.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub publish: Option<PublishOptions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<Read>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub regions: Option<Regions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remotes: Option<Remotes>,

	/// Configure the REPL.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub repl: Option<ReplOptions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub roles: Option<BTreeSet<Role>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub runner: Option<Runner>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<Sandbox>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub scheduler: Option<Scheduler>,

	/// Configure the keys that encrypt secret values at rest.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub secrets: Option<Secrets>,

	/// Configure how the CLI starts and stops the server.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub server: Option<ServerOptions>,

	/// Configure shell behavior.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shell: Option<Shell>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<SyncOptions>,

	/// Configure telemetry export via OpenTelemetry.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub telemetry: Option<Telemetry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub temp: Option<Temp>,

	/// The token.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,

	/// Enable tokio console.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokio_console: Option<bool>,

	/// Use the tokio current thread runtime instead of the multi-threaded runtime.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokio_single_threaded: Option<bool>,

	/// Configure tracing.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tracing: Option<BoolOr<Tracing>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage: Option<BoolOr<Usage>>,

	/// Set the V8 thread pool size.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub v8_thread_pool_size: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub verification: Option<Verification>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub version: Option<String>,

	/// Check for newer versions of Tangram. The default is once per hour.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub version_check: Option<VersionCheck>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub vfs: Option<BoolOr<Vfs>>,

	/// Configure the viewer.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub viewer: Option<ViewerOptions>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub watch: Option<BoolOr<Watch>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<Write>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Archive {
	S3(S3Archive),
}

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct S3Archive {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub access_key: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub bucket: Option<String>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub endpoint: Option<Uri>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub express: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path_style: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<ArchivePool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub secret_key: Option<String>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub session_refresh_buffer: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ArchivePool {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(untagged)]
#[serde(untagged)]
pub enum BoolOr<T> {
	Bool(bool),

	Value(T),
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum CapacityThreshold {
	Bytes(CapacityThresholdDirection<u64>),

	Ratio(CapacityThresholdDirection<f64>),
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(untagged)]
#[serde(untagged)]
pub enum CapacityThresholdDirection<T> {
	Above(CapacityThresholdAbove<T>),

	Below(CapacityThresholdBelow<T>),
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CapacityThresholdAbove<T> {
	pub start_above: T,
	pub stop_at: T,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CapacityThresholdBelow<T> {
	pub start_below: T,
	pub stop_at: T,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	Ord,
	PartialEq,
	PartialOrd,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum Role {
	Api,

	Indexer,

	Runner,

	Scheduler,
}

/// Include internal source locations in errors.
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ErrorOptions {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub internal_locations: Option<bool>,
}

#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Regions {
	/// Configure the clients that the server creates for its regions.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client: Option<ServerClient>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub entries: Option<Vec<Region>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub primary: Option<String>,

	/// Authenticate tag target permissions forwarded between regions.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub secret: Option<String>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Remotes {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<RemoteCache>,

	/// Configure the clients that the server creates for its remotes.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client: Option<ServerClient>,

	/// Set the remotes at startup in the primary region. Omit this field to keep the stored remotes or specify an empty map to clear them.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub entries: Option<BTreeMap<String, Remote>>,
}

/// Keep temporary directories after use.
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Temp {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub preserve: Option<bool>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VersionCheck {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub enabled: Option<bool>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Clock {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser::adapters::DisplayFromStr>)]
	pub start: Option<jiff::Timestamp>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Authentication {
	/// Allow anonymous ownership of groups, organizations, tags, processes, and sandboxes.
	/// Defaults to true when user authentication is disabled and false when it is enabled.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub anonymous_ownership: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<AuthenticationCache>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub root: Option<RootAuthentication>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokens: Option<TokenStrings>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub users: Option<BoolOr<UserAuthentication>>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct RootAuthentication {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct TokenStrings {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub previous_secrets: Option<Vec<PreviousAuthenticationSecret>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub secret: Option<BoolOr<AuthenticationSecret>>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct UserAuthentication {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub providers: Option<AuthenticationProviders>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub web_url: Option<String>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationProviders {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub github: Option<Github>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub insecure: Option<BoolOr<Insecure>>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Insecure {}

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Github {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub auth_url: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client_id: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub client_secret: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub redirect_url: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub token_url: Option<String>,
}

/// Limit the number of node IDs or specifiers in each index lookup.
#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Node {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_batch_size: Option<usize>,

	/// Retry a write when a name resolves to a different node after authorization.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_retry: Option<Retry>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Secrets {
	/// The keys, of which the first encrypts new values and every key decrypts.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keys: Option<Vec<SecretKey>>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SecretKey {
	/// The algorithm that the key uses.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<SecretAlgorithm>,

	/// The key's ID, which is stored with each value that the key encrypts.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<String>,

	/// The path of a file that contains the key's 32 bytes, either raw or hex encoded.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
pub enum SecretAlgorithm {
	#[default]
	#[deser(rename = "aes_256_gcm")]
	#[serde(rename = "aes_256_gcm")]
	Aes256Gcm,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Billing {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[deser(as = Option<deser_serde::Serde>)]
	pub stripe: Option<tangram_billing_stripe::config::Options>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Verification {
	/// Configure permission checks and searches.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<VerificationPermissions>,

	/// Give shared cache writes and live syncs time to prove availability before searching the index.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub search_delay: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VerificationPermissions {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<PermissionCache>,

	/// Limit the number of ancestor IDs in a hinted path.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_ancestor_hints: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub searches: Option<BoolOr<PermissionSearchSettings>>,

	/// Require permission to read objects, processes, and sandboxes by ID. Control always requires permission.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub unnamed: Option<bool>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearchSettings {
	/// Users, groups, organizations, tags, and secrets. Defaults to ancestor searches.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub named: Option<BoolOr<PermissionSearchPhases>>,

	/// Objects, processes, and sandboxes. Searches are disabled by default.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub unnamed: Option<BoolOr<PermissionSearchPhases>>,
}

#[derive(Clone, Copy, Debug, Default, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearchPhases {
	#[deser(default, rename = "final", skip_serializing_if = Option::is_none)]
	#[serde(default, rename = "final", skip_serializing_if = "Option::is_none")]
	pub final_: Option<BoolOr<PermissionSearches>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub initial: Option<BoolOr<PermissionSearches>>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "named_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "named_ttl", default, skip_serializing_if = "Option::is_none")]
	pub named_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearches {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ancestor: Option<BoolOr<PermissionSearch>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub descendant: Option<BoolOr<PermissionSearch>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subtree: Option<BoolOr<PermissionSubtree>>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearch {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_depth: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_edges: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_nodes: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub page_size: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PermissionSubtree {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_depth: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_objects: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_processes: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationSecret {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<tg::authentication::Algorithm>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PreviousAuthenticationSecret {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<tg::authentication::Algorithm>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Checkin {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub blob: Option<CheckinBlob>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<CheckinCheckout>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub copy: Option<CheckinCopy>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hash: Option<CheckinHash>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub solve: Option<CheckinSolve>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CheckinBlob {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CheckinCheckout {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum CheckinCopy {
	Reflink,
	Stream,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum CheckinHash {
	Copy,
	Source,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CheckinSolve {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub prefetch_concurrency: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Checkout {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub enabled: Option<bool>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttt", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Control {
	/// The retry for get process and get sandbox control requests.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get_retry: Option<Retry>,

	/// The maximum time in seconds to wait for a live process or sandbox read response.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_timeout: Option<Duration>,

	/// The number of replies that a holder of processes or sandboxes remembers, so that it answers a duplicate request without acting on it again.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reply_capacity: Option<usize>,

	/// How long in seconds a holder of processes or sandboxes remembers a reply after it was last used.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "reply_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "reply_ttl", default, skip_serializing_if = "Option::is_none")]
	pub reply_time_to_live: Option<Duration>,

	/// The retry for process, sandbox, and runner control requests.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_retry: Option<Retry>,

	/// The maximum time in seconds to wait for a process, sandbox, or runner control response.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	/// The ttl in seconds of unacknowledged messages in a control stream inbox.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "stream_inbox_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "stream_inbox_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub stream_inbox_time_to_live: Option<Duration>,

	/// The retry for resending unacknowledged control stream messages.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_retry: Option<Retry>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Database {
	Postgres(PostgresDatabase),

	Sqlite(SqliteDatabase),

	Turso(TursoDatabase),
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct DatabaseIndexQueue {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wakeup_interval: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PostgresDatabase {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<PostgresDatabaseConnection>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<PostgresDatabaseConnection>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PostgresDatabaseConnection {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct DatabasePool {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SqliteDatabase {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct TursoDatabase {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub busy_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Http {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub coalescing_target_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub idle_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub listeners: Option<Vec<HttpListener>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_arg_length: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Http2 {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connection_window_size: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_concurrent_reset_streams: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_concurrent_streams: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_window_size: Option<u32>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct HttpListener {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tls: Option<HttpTls>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct HttpTls {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub certificate: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub key: Option<PathBuf>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Index {
	Fdb(FdbIndex),

	Lmdb(LmdbIndex),
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexVerification {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexRead {
	/// The maximum number of requests that a read task reads in one transaction.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	/// The number of read tasks, each of which reads the requests that wait in one transaction at a time.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// The maximum number of requests that wait for a read task.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_size: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexWrite {
	/// The number of write tasks, each of which applies the writes that wait in one transaction at a time.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// The maximum estimated bytes of the writes that wait for a write task.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_size: Option<usize>,

	/// The estimated bytes of the keys and values that a transaction sets, at which a write task stops taking writes.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FdbIndex {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleaning_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cluster: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub instance: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions_partition_total: Option<u64>,

	/// The maximum size in bytes of each fragment of stored process data.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_data_fragment_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<FdbIndexRead>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_and_metadata_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_relation_batch_size: Option<usize>,

	/// The maximum size in bytes of a transaction, including its keys, values, cleared ranges, and conflict ranges, or the FDB default of 10,000,000 when none is set.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size_limit: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_propagation_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub verification: Option<FdbIndexVerification>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<FdbIndexWrite>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct LmdbIndex {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub map_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_readers: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub posix_sem_prefix: Option<String>,

	/// The maximum size in bytes of each fragment of stored process data.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_data_fragment_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_request_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_transaction_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation_partition_total: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Log {
	/// The maximum number of log files to keep, including the current one. The default is 8.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_files: Option<usize>,

	/// The size in bytes at which the server starts a new log file. The default is 256 MiB.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_size: Option<u64>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Messenger {
	Memory(MemoryMessenger),

	Nats(NatsMessenger),
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct MemoryMessenger {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subscription_capacity: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct NatsMessenger {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub credentials: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub password: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub username: Option<String>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Object {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<ObjectCache>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "permission_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub put: Option<ObjectPut>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttt", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ObjectPut {
	/// Whether this server, when it puts an object, writes it to the cache concurrently with enqueueing its index and archive writes, instead of before. Its object writes then say that the object may not be in the cache yet, so that the indexer waits for it. The default is false.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrent: Option<bool>,

	/// The retry for an indexer's wait for the cache put of an object write that does not say that its object is in the cache, before it discards the index write.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrent_cache_retry: Option<Retry>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ObjectCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<CapacityThreshold>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partition_total: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Cache {
	Fjall(FjallCache),

	Lmdb(LmdbCache),

	Memory(MemoryCache),

	Rocksdb(RocksdbCache),

	Scylla(ScyllaCache),
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct FjallCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct LmdbCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub map_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_readers: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub posix_sem_prefix: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct MemoryCache {}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct RocksdbCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCache {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub addr: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<ScyllaCacheCapacity>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connections: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get_by_positions_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keepalive: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keyspace: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partition_offset: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub password: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub speculative_execution: Option<ScyllaCacheSpeculativeExecution>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub username: Option<String>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum ScyllaCacheCapacity {
	Prometheus(ScyllaCachePrometheusCapacity),
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCachePrometheusCapacity {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub available_query: Option<String>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub total_query: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum ScyllaCacheSpeculativeExecution {
	Percentile(ScyllaCachePercentileSpeculativeExecution),

	Simple(ScyllaCacheSimpleSpeculativeExecution),
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCachePercentileSpeculativeExecution {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retry_count: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub percentile: Option<f64>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCacheSimpleSpeculativeExecution {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retry_count: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry_interval: Option<u64>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Pagination {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_limit: Option<u64>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_limit: Option<u64>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Progress {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Read {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_size: Option<u64>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Region {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Reconnect {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backoff: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub jitter: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_delay: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retries: Option<u64>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Retry {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backoff: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub jitter: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_delay: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retries: Option<u64>,
}

#[serde_as]
#[derive(
	Clone,
	Default,
	derive_more::Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Remote {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub trusted: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

/// The configuration of the clients that a server creates for its remotes or its regions.
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ServerClient {
	/// Configure the client connection pool.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<Pool>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct RemoteCache {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

/// A duration in seconds.
#[serde_as]
#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(transparent)]
#[serde(transparent)]
pub struct Seconds(
	#[deser(as = deser::adapters::Seconds<f64>)]
	#[serde_as(as = "DurationSecondsWithFrac")]
	pub Duration,
);

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Sandbox {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub build_attempts: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cgroup: Option<SandboxCgroup>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_service: Option<Service>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id_proof_window: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub network: Option<SandboxNetwork>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub nice: Option<u8>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "permission_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "process_permission_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "process_permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub process_permission_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_permission_time_to_touch: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub processes: Option<SandboxProcesses>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shutdown_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub status_wakeup_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SandboxCgroup {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleanup_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleanup_timeout: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SandboxProcesses {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_page_size: Option<u64>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wakeup_interval: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct SandboxNetwork {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub dns: Option<Vec<Ipv4Addr>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub firewall: Option<SandboxNetworkFirewall>,

	#[deser(as = Option<Vec<deser::adapters::DisplayFromStr>>)]
	#[serde_as(as = "Option<Vec<DisplayFromStr>>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ip_ranges: Option<Vec<tangram_sandbox::ip::Range>>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub startup_timeout: Option<Duration>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum SandboxNetworkFirewall {
	Iptables,

	Nft,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Service {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "attempt_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(
		alias = "attempt_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub attempt_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub heartbeat_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub idle_timeout: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_ack_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Vfs {
	/// The macOS app group identifier.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub app_group_identifier: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory_snapshot_cache_capacity: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory_snapshot_read_entry_limit: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub fuse: Option<VfsFuse>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io: Option<VfsIo>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kind: Option<VfsKind>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub nfs: Option<VfsNfs>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub passthrough: Option<VfsPassthrough>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll: Option<bool>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VfsFuse {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring: Option<VfsFuseIoUring>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_write: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub mount_ready_timeout: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_write: Option<VfsFuseReadWrite>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll_entries: Option<u32>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll_idle: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VfsFuseIoUring {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub completion_batch_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retired_slots_per_worker: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_slots_per_queue: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_worker_count: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub payload_memory_budget: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub startup_timeout: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VfsFuseReadWrite {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub async_concurrency: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub async_queue_depth: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_reader_count: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct VfsNfs {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lease_reaper_interval: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lease_time: Option<Duration>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_array_length: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_compound_operations: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_connections: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_global_in_flight_requests: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_in_flight_requests_per_connection: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_name_length: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending_responses: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_read_size: Option<u32>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_record_size: Option<usize>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub port: Option<u16>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub readdir_concurrency: Option<usize>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum VfsKind {
	Auto,

	Fskit,

	Fuse,

	Nfs,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum VfsIo {
	Auto,

	IoUring,

	ReadWrite,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum VfsPassthrough {
	Auto,

	Disabled,

	Required,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Watch {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub barrier: Option<WatchBarrier>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum WatchBarrier {
	Scan,

	Sentinel(WatchBarrierSentinel),
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct WatchBarrierSentinel {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub settle: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Usage {
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "day_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "day_ttl", default, skip_serializing_if = "Option::is_none")]
	pub day_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "delta_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "delta_ttl", default, skip_serializing_if = "Option::is_none")]
	pub delta_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "hour_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "hour_ttl", default, skip_serializing_if = "Option::is_none")]
	pub hour_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "month_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "month_ttl", default, skip_serializing_if = "Option::is_none")]
	pub month_time_to_live: Option<Duration>,

	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "week_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "week_ttl", default, skip_serializing_if = "Option::is_none")]
	pub week_time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Write {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_pointers: Option<bool>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Client {
	/// Configure HTTP behavior.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http: Option<ClientHttp>,

	/// Configure the client connection pool.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<Pool>,

	/// Configure process connections.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process: Option<ClientProcess>,

	/// Configure progress rendering.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<ClientProgress>,

	/// Configure reconnect retry options.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	/// Configure request retry options.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	/// Configure sandboxes.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<ClientSandbox>,

	/// Start a local server if none is running.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<bool>,

	/// Configure the retry options for reconnecting long-lived streams.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_retry: Option<Retry>,

	/// Configure sync.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<ClientSync>,

	/// The URL of the server.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,

	/// Configure values.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub value: Option<ClientValue>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientHttp {
	/// The target size for coalesced request body frames.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub coalescing_target_size: Option<usize>,

	/// The timeout for creating a connection.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	/// Configure HTTP/2.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	/// The interval between HTTP/2 keep alive pings.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keep_alive_interval: Option<Duration>,

	/// The time to wait for a keep alive ping acknowledgement before closing the connection.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keep_alive_timeout: Option<Duration>,

	/// The maximum length of a framed header in a response body.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_header_length: Option<u64>,

	/// The timeout for receiving a response to a request.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientProcess {
	/// Configure process attach connections.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub attach: Option<ClientProcessAttach>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientProcessAttach {
	/// The capacity of the progress event channel.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub event_capacity: Option<usize>,

	/// The capacity of the channel of messages sent to the server.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub input_capacity: Option<usize>,

	/// The maximum number of queued high priority messages.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_messages: Option<usize>,

	/// The maximum number of pending requests.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_requests: Option<usize>,

	/// The capacity of the channel of messages sent to the connection task.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_capacity: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientProcessControl {
	/// The capacity of the event channel.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub event_capacity: Option<usize>,

	/// The time to remember an acknowledged incoming request, so that a redelivered request is acknowledged without being delivered again.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "inbox_ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "inbox_ttl", default, skip_serializing_if = "Option::is_none")]
	pub inbox_time_to_live: Option<Duration>,

	/// The maximum number of buffered events awaiting delivery.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_deliveries: Option<usize>,

	/// The maximum number of queued untracked messages.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_untracked_messages: Option<usize>,

	/// The capacity of the channel of messages sent to the connection task.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_capacity: Option<usize>,

	/// The interval at which unacknowledged messages are resent.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resend_interval: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientProgress {
	/// The interval at which progress is rendered.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientSandbox {
	/// The default ttl for a created sandbox.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	/// The default time to stop for a created sandbox.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub time_to_stop: Option<Duration>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientSync {
	/// The maximum size of a sync frame.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_frame_size: Option<u64>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ClientValue {
	/// The maximum number of objects to load concurrently.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub load_concurrency: Option<usize>,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct Pool {
	/// The maximum number of connections.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	/// The minimum number of connections.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	/// The maximum number of concurrent requests per connection.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shared: Option<usize>,

	/// The ttl for a connection.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(alias = "ttl", default, skip_serializing_if = Option::is_none)]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct Shell {
	/// Configure automatic directory environments.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directories: Option<BTreeMap<String, ShellDirectory>>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ShellDirectory {
	/// The export to run.
	#[deser(default = default_export(), skip_serializing_if = is_default_export)]
	#[serde(default = "default_export", skip_serializing_if = "is_default_export")]
	pub export: String,

	/// Start from the host environment.
	#[deser(default, skip_serializing_if = std::ops::Not::not)]
	#[serde(default, skip_serializing_if = "std::ops::Not::not")]
	pub no_inherit: bool,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct BuiltinOptions {
	/// The interval at which a builtin progress indicator is redrawn.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug)]
pub struct Builtin {
	/// The interval at which a builtin progress indicator is redrawn.
	pub progress_interval: Duration,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct PublishOptions {
	/// The maximum number of concurrent builds of the exports of published packages.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub build_concurrency: Option<usize>,

	/// The maximum number of concurrent package tag lookups.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tag_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub struct Publish {
	/// The maximum number of concurrent builds of the exports of published packages.
	pub build_concurrency: usize,

	/// The maximum number of concurrent package tag lookups.
	pub tag_concurrency: usize,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ReplOptions {
	/// The maximum number of history entries.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub history_size: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub struct Repl {
	/// The maximum number of history entries.
	pub history_size: usize,
}

#[serde_as]
#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ServerOptions {
	/// Who may use the local socket, the lock file, and checkouts: `user`, the default, for only the server's user, or `group` for the members of the server's group too.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub access: Option<tg::server::Access>,

	/// The server's directory, which overrides the `directory` key for `tangram server run` and for the commands that start, stop, and find the server, but not for other commands.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory: Option<PathBuf>,

	/// The time to wait for the server to exit after sending SIGTERM, before sending SIGKILL.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kill_timeout: Option<Duration>,

	/// The manager that starts and stops the server: `app`, `cli`, `openrc`, or `systemd`. A declared `openrc` or `systemd` applies only where that manager is running.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub manager: Option<tg::server::Manager>,

	/// The time to wait for a spawned server to signal that it is ready.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start_timeout: Option<Duration>,

	/// The time to wait for the server to exit after requesting a stop or restart, before forcing exit with SIGTERM.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stop_timeout: Option<Duration>,
}

#[derive(Clone, Debug)]
pub struct Server {
	/// Who may use the local socket, the lock file, and checkouts.
	pub access: tg::server::Access,

	/// The server's directory.
	pub directory: Option<PathBuf>,

	/// The time to wait for the server to exit after sending SIGTERM, before sending SIGKILL.
	pub kill_timeout: Duration,

	/// The time to wait for a spawned server to signal that it is ready.
	pub start_timeout: Duration,

	/// The time to wait for the server to exit after requesting a stop or restart, before forcing exit with SIGTERM.
	pub stop_timeout: Duration,
}

#[serde_as]
#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct ViewerOptions {
	/// The maximum length of a blob that the viewer displays.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub blob_length_limit: Option<u64>,

	/// The fullscreen viewer pane layout.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub layout: Option<ViewerLayout>,

	/// The time to wait for an item's contents before showing a loading placeholder.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub loading_delay: Option<Duration>,

	/// The length of each page read from a process log.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_page_size: Option<u64>,

	/// The maximum length of the latest process log line shown in the tree.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_log_line_limit: Option<usize>,

	/// The interval at which the viewer polls for changes and redraws.
	#[deser(as = Option<deser::adapters::Seconds<f64>>)]
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub render_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug)]
pub struct Viewer {
	/// The maximum length of a blob that the viewer displays.
	pub blob_length_limit: u64,

	/// The fullscreen viewer pane layout.
	pub layout: Option<ViewerLayout>,

	/// The time to wait for an item's contents before showing a loading placeholder.
	pub loading_delay: Duration,

	/// The length of each page read from a process log.
	pub log_page_size: u64,

	/// The maximum length of the latest process log line shown in the tree.
	pub process_log_line_limit: usize,

	/// The interval at which the viewer polls for changes and redraws.
	pub render_interval: Duration,
}

#[derive(
	Clone,
	Copy,
	Debug,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct ViewerLayout {
	/// The fraction of the split with Log allocated to Data, or false to hide Data.
	pub data: BoolOr<f64>,

	/// Whether to show the log.
	pub log: bool,

	pub rotated: bool,

	/// The fraction of the viewer allocated to the tree, or false to hide it.
	pub tree: BoolOr<f64>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Telemetry {
	/// The OTLP endpoint URL.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub endpoint: Option<String>,

	/// The service name for OpenTelemetry.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service_name: Option<String>,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Tracing {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub filter: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub output: Option<TracingOutput>,

	/// The span events that the JSON format writes, drawn from `new`, `enter`, `exit`, and `close`. The default is all four.
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub span_events: Option<Vec<TracingSpanEvent>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stderr_format: Option<TracingFormat>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	derive_more::Display,
	derive_more::FromStr,
	deser::Deserialize,
	deser::Serialize,
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[deser(as = deser::adapters::DisplayFromStr)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum TracingFormat {
	Json,

	#[default]
	Pretty,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum TracingOutput {
	Otlp,

	#[default]
	Stderr,
}

#[derive(
	Clone,
	Copy,
	Debug,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(rename_all = "snake_case")]
#[serde(rename_all = "snake_case")]
pub enum TracingSpanEvent {
	Close,
	Enter,
	Exit,
	New,
}

#[derive(Clone, Copy, Debug)]
enum Format {
	Json,
	Maml,
	Toml,
	Yaml,
}

pub(crate) fn resolve_client_http(source: ClientHttp) -> tg::Result<tg::Http> {
	let mut target = tg::Http::default();
	if let Some(value) = source.coalescing_target_size {
		if value == 0 {
			return Err(tg::error!(
				"expected client.http.coalescing_target_size to be greater than zero"
			));
		}
		target.coalescing_target_size = value;
	}
	if let Some(value) = source.connect_timeout {
		target.connect_timeout = value;
	}
	if let Some(value) = source.http2 {
		let value = value.resolve();
		value
			.validate()
			.map_err(|error| tg::error!(source = error, "invalid client HTTP/2 configuration"))?;
		target.http2 = value;
	}
	if let Some(value) = source.keep_alive_interval {
		if value.is_zero() {
			return Err(tg::error!(
				"expected client.http.keep_alive_interval to be greater than zero"
			));
		}
		target.keep_alive_interval = Some(value);
	}
	if let Some(value) = source.keep_alive_timeout {
		if value.is_zero() {
			return Err(tg::error!(
				"expected client.http.keep_alive_timeout to be greater than zero"
			));
		}
		target.keep_alive_timeout = Some(value);
	}
	if let Some(value) = source.max_header_length {
		target.max_header_length = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	Ok(target)
}

pub(crate) fn resolve_client_process(source: ClientProcess) -> tg::process::Config {
	let mut target = tg::process::Config::default();
	if let Some(value) = source.attach {
		target.attach = resolve_client_process_attach(value);
	}
	target
}

pub(crate) fn resolve_client_stream_retry(source: Retry) -> tangram_futures::retry::Options {
	let mut target = tg::Arg::default().stream_retry;
	if let Some(value) = source.backoff {
		target.backoff = value;
	}
	if let Some(value) = source.jitter {
		target.jitter = value;
	}
	if let Some(value) = source.max_delay {
		target.max_delay = value;
	}
	if let Some(value) = source.max_retries {
		target.max_retries = value;
	}
	target
}

pub(crate) fn resolve_client_pool(source: &Pool) -> tangram_pool::Options {
	let mut target = tg::Arg::default().pool;
	if let Some(value) = source.max {
		target.max = value;
	}
	if let Some(value) = source.min {
		target.min = value;
	}
	if let Some(value) = source.shared {
		target.shared = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = Some(value);
	}
	target
}

pub(crate) fn resolve_client_sandbox(source: ClientSandbox) -> tg::sandbox::Config {
	let mut target = tg::sandbox::Config::default();
	if let Some(value) = source.time_to_live {
		target.time_to_live = Some(value);
	}
	if let Some(value) = source.time_to_stop {
		target.time_to_stop = Some(value);
	}
	target
}

pub(crate) fn resolve_client_sync(source: ClientSync) -> tg::sync::Config {
	let mut target = tg::sync::Config::default();
	if let Some(value) = source.max_frame_size {
		target.max_frame_size = value;
	}
	target
}

pub(crate) fn resolve_client_value(source: ClientValue) -> tg::value::Config {
	let mut target = tg::value::Config::default();
	if let Some(value) = source.load_concurrency {
		target.load_concurrency = value;
	}
	target
}

pub(crate) fn resolve_client_reconnect(
	source: Reconnect,
) -> tg::Result<tangram_futures::retry::Options> {
	let backoff = required(source.backoff, "reconnect.backoff")?;
	let jitter = required(source.jitter, "reconnect.jitter")?;
	let max_delay = required(source.max_delay, "reconnect.max_delay")?;
	let max_retries = required(source.max_retries, "reconnect.max_retries")?;
	let options = tangram_futures::retry::Options {
		backoff,
		jitter,
		max_delay,
		max_retries,
	};

	Ok(options)
}

pub(crate) fn resolve_client_retry(source: Retry) -> tg::Result<tangram_futures::retry::Options> {
	let backoff = required(source.backoff, "retry.backoff")?;
	let jitter = required(source.jitter, "retry.jitter")?;
	let max_delay = required(source.max_delay, "retry.max_delay")?;
	let max_retries = required(source.max_retries, "retry.max_retries")?;
	let options = tangram_futures::retry::Options {
		backoff,
		jitter,
		max_delay,
		max_retries,
	};

	Ok(options)
}

impl Config {
	fn try_read(path: &Path) -> tg::Result<Option<Self>> {
		let config = match std::fs::read_to_string(path) {
			Ok(config) => config,
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
			Err(error) => {
				return Err(
					tg::error!(!error, path = %path.display(), "failed to read the config file"),
				);
			},
		};
		let config = Self::deserialize(&config, Format::from_path(path))
			.map_err(|error| tg::error!(!error, path = %path.display(), "invalid config file"))?;
		Ok(Some(config))
	}

	fn validate_at(self, path: &Path) -> tg::Result<Self> {
		self.validate_required()
			.map_err(|error| tg::error!(!error, path = %path.display(), "invalid config file"))?;
		Ok(self)
	}

	fn validate_required(&self) -> tg::Result<()> {
		if let Some(clock) = self.clock {
			required(clock.start, "clock.start")?;
		}
		if let Some(project_ids) = self
			.runner
			.as_ref()
			.and_then(|config| config.resources.as_ref())
			.and_then(|resources| resources.filesystem_project_ids)
		{
			required(
				project_ids.count,
				"runner.resources.filesystem_project_ids.count",
			)?;
			required(
				project_ids.start,
				"runner.resources.filesystem_project_ids.start",
			)?;
		}
		if let Some(telemetry) = &self.telemetry {
			required(telemetry.endpoint.as_ref(), "telemetry.endpoint")?;
		}
		Ok(())
	}

	fn deserialize(config: &str, format: Format) -> tg::Result<Self> {
		let config: Self = match format {
			Format::Json => deser_json::DeserializerConfig::builder()
				.context(deser::Context::with(deser::de::UnknownFields::Error))
				.build()
				.from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as JSON"))?,
			Format::Maml => maml::from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as MAML"))?,
			Format::Toml => deser_toml::DeserializerConfig::builder()
				.context(deser::Context::with(deser::de::UnknownFields::Error))
				.build()
				.from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as TOML"))?,
			Format::Yaml => deser_yaml::DeserializerConfig::builder()
				.context(deser::Context::with(deser::de::UnknownFields::Error))
				.build()
				.from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as YAML"))?,
		};
		config.validate()?;

		Ok(config)
	}

	fn validate(&self) -> tg::Result<()> {
		if let Some(builtin) = &self.builtin
			&& builtin
				.progress_interval
				.is_some_and(|interval| interval.is_zero())
		{
			return Err(tg::error!(
				"the builtin progress interval must be greater than zero"
			));
		}
		if let Some(publish) = &self.publish
			&& publish.build_concurrency == Some(0)
		{
			return Err(tg::error!(
				"the publish build concurrency must be greater than zero"
			));
		}
		if let Some(publish) = &self.publish
			&& publish.tag_concurrency == Some(0)
		{
			return Err(tg::error!(
				"the publish tag concurrency must be greater than zero"
			));
		}
		if let Some(repl) = &self.repl
			&& repl.history_size == Some(0)
		{
			return Err(tg::error!(
				"the REPL history size must be greater than zero"
			));
		}
		if let Some(server) = &self.server
			&& (server.kill_timeout.is_some_and(|timeout| timeout.is_zero())
				|| server
					.start_timeout
					.is_some_and(|timeout| timeout.is_zero())
				|| server.stop_timeout.is_some_and(|timeout| timeout.is_zero()))
		{
			return Err(tg::error!(
				"the server kill, start, and stop timeouts must be greater than zero"
			));
		}
		if let Some(layout) = self.viewer.and_then(|viewer| viewer.layout)
			&& [layout.data, layout.tree]
				.iter()
				.any(|pane| matches!(pane, BoolOr::Value(size) if !(0.0..=1.0).contains(size)))
		{
			return Err(tg::error!(
				"the viewer layout fractions must be between zero and one"
			));
		}
		if let Some(viewer) = &self.viewer
			&& (viewer.blob_length_limit == Some(0)
				|| viewer.log_page_size == Some(0)
				|| viewer.process_log_line_limit == Some(0)
				|| viewer
					.render_interval
					.is_some_and(|interval| interval.is_zero()))
		{
			return Err(tg::error!(
				"the viewer blob length limit, log page size, process log line limit, and render interval must be greater than zero"
			));
		}
		Ok(())
	}

	fn serialize(&self, format: Format) -> tg::Result<String> {
		let config = match format {
			Format::Json => deser_json::SerializerConfig::builder()
				.pretty(deser_json::Indent::Spaces(2))
				.build()
				.to_string(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as JSON"))?,
			Format::Maml => maml::to_string(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as MAML"))?,
			Format::Toml => deser_toml::to_string(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as TOML"))?,
			Format::Yaml => deser_yaml::to_string(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as YAML"))?,
		};

		Ok(config)
	}
}

impl Format {
	fn from_path(path: &Path) -> Self {
		let extension = path.extension().and_then(|extension| extension.to_str());
		match extension {
			Some("maml") => Self::Maml,
			Some("toml") => Self::Toml,
			Some("yaml") => Self::Yaml,
			None | Some(_) => Self::Json,
		}
	}
}

impl Cli {
	#[must_use]
	pub fn builtin_config(&self) -> Builtin {
		self.config
			.as_ref()
			.and_then(|config| config.builtin)
			.map_or_else(Builtin::default, BuiltinOptions::resolve)
	}

	pub(crate) fn progress_config(&self) -> tg::progress::Config {
		self.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.progress)
			.map_or_default(resolve_client_progress)
	}

	#[must_use]
	pub fn publish_config(&self) -> Publish {
		self.config
			.as_ref()
			.and_then(|config| config.publish)
			.map_or_else(Publish::default, PublishOptions::resolve)
	}

	#[cfg(any(feature = "quickjs", feature = "v8"))]
	#[must_use]
	pub fn repl_config(&self) -> Repl {
		self.config
			.as_ref()
			.and_then(|config| config.repl)
			.map_or_else(Repl::default, ReplOptions::resolve)
	}

	#[must_use]
	pub fn server_config(&self) -> Server {
		self.config
			.as_ref()
			.and_then(|config| config.server.clone())
			.map_or_else(Server::default, ServerOptions::resolve)
	}

	#[must_use]
	pub fn viewer_config(&self) -> Viewer {
		self.config
			.as_ref()
			.and_then(|config| config.viewer)
			.map_or_else(Viewer::default, ViewerOptions::resolve)
	}

	pub fn try_read_config(path: Option<&Path>) -> tg::Result<Option<Config>> {
		let user_path = Self::default_config_path();
		Self::try_read_config_with_paths(path, Path::new(SYSTEM_CONFIG_PATH), user_path.as_deref())
	}

	pub fn read_config_for_write(&self) -> tg::Result<Config> {
		let Some(path) = self.config_path() else {
			return Ok(Config::default());
		};
		let config = Config::try_read(&path)?.unwrap_or_default();
		Ok(config)
	}

	fn try_read_config_with_paths(
		explicit_path: Option<&Path>,
		system_path: &Path,
		user_path: Option<&Path>,
	) -> tg::Result<Option<Config>> {
		if let Some(path) = explicit_path {
			let config = Config::try_read(path)?
				.map(|config| config.validate_at(path))
				.transpose()?;
			return Ok(config);
		}
		let system = Config::try_read(system_path)?;
		if let Some(path) = user_path
			&& let Some(user) = Config::try_read(path)?
		{
			let Some(system) = system else {
				let config = user.validate_at(path)?;
				return Ok(Some(config));
			};
			let config = system.merge(user);
			config.validate_required().map_err(|error| {
				tg::error!(
					!error,
					system_path = %system_path.display(),
					user_path = %path.display(),
					"invalid merged config"
				)
			})?;
			return Ok(Some(config));
		}
		let config = system
			.map(|config| config.validate_at(system_path))
			.transpose()?;
		Ok(config)
	}

	pub fn write_config(&self, config: &Config) -> tg::Result<()> {
		let path = self
			.config_path()
			.ok_or_else(|| tg::error!("failed to get the home directory, pass --config"))?;
		let format = Format::from_path(&path);
		let config = config.serialize(format)?;
		if let Some(parent) = path.parent() {
			std::fs::create_dir_all(parent)
				.map_err(|error| tg::error!(!error, "failed to create the config directory"))?;
		}
		std::fs::write(path, config)
			.map_err(|error| tg::error!(!error, "failed to save the config"))?;
		Ok(())
	}
}

impl BuiltinOptions {
	fn resolve(self) -> Builtin {
		let default = Builtin::default();
		Builtin {
			progress_interval: self.progress_interval.unwrap_or(default.progress_interval),
		}
	}
}

impl PublishOptions {
	fn resolve(self) -> Publish {
		let default = Publish::default();
		Publish {
			build_concurrency: self.build_concurrency.unwrap_or(default.build_concurrency),
			tag_concurrency: self.tag_concurrency.unwrap_or(default.tag_concurrency),
		}
	}
}

impl ReplOptions {
	fn resolve(self) -> Repl {
		let default = Repl::default();
		Repl {
			history_size: self.history_size.unwrap_or(default.history_size),
		}
	}
}

impl ServerOptions {
	fn resolve(self) -> Server {
		let default = Server::default();
		Server {
			access: self.access.unwrap_or(default.access),
			directory: self.directory,
			kill_timeout: self.kill_timeout.unwrap_or(default.kill_timeout),
			start_timeout: self.start_timeout.unwrap_or(default.start_timeout),
			stop_timeout: self.stop_timeout.unwrap_or(default.stop_timeout),
		}
	}
}

impl ViewerOptions {
	fn resolve(self) -> Viewer {
		let default = Viewer::default();
		Viewer {
			blob_length_limit: self.blob_length_limit.unwrap_or(default.blob_length_limit),
			layout: self.layout,
			loading_delay: self.loading_delay.unwrap_or(default.loading_delay),
			log_page_size: self.log_page_size.unwrap_or(default.log_page_size),
			process_log_line_limit: self
				.process_log_line_limit
				.unwrap_or(default.process_log_line_limit),
			render_interval: self.render_interval.unwrap_or(default.render_interval),
		}
	}
}

impl ViewerLayout {
	pub fn save(self, path: &Path) -> tg::Result<()> {
		// Read only the active file so inherited settings stay out of it.
		let mut config = Config::try_read(path)?.unwrap_or_default();
		config.viewer.get_or_insert_default().layout = Some(self);
		let config = config.serialize(Format::from_path(path))?;
		Self::write(path, &config).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to save the viewer layout"),
		)?;
		Ok(())
	}

	fn write(path: &Path, config: &str) -> std::io::Result<()> {
		use std::{io::Write as _, os::unix::fs::OpenOptionsExt as _};

		// Replace the file atomically while preserving symlinks.
		let path = if path.is_symlink() {
			path.canonicalize()?
		} else {
			path.to_owned()
		};
		let parent = path.parent().unwrap();
		std::fs::create_dir_all(parent)?;
		let temp = tangram_util::fs::Temp::new_in(parent)?;
		let mut file = std::fs::OpenOptions::new()
			.write(true)
			.create_new(true)
			.mode(0o600)
			.open(&temp)?;
		file.write_all(config.as_bytes())?;
		if !config.ends_with('\n') {
			writeln!(file)?;
		}
		std::fs::rename(temp.path(), path)?;
		Ok(())
	}
}

impl Http2 {
	#[must_use]
	pub fn resolve(self) -> tangram_http::http2::Config {
		let default = tangram_http::http2::Config::default();
		tangram_http::http2::Config {
			connection_window_size: self
				.connection_window_size
				.unwrap_or(default.connection_window_size),
			max_concurrent_reset_streams: self
				.max_concurrent_reset_streams
				.unwrap_or(default.max_concurrent_reset_streams),
			max_concurrent_streams: self.max_concurrent_streams,
			stream_window_size: self
				.stream_window_size
				.unwrap_or(default.stream_window_size),
		}
	}
}

impl Default for Builtin {
	fn default() -> Self {
		Self {
			progress_interval: Duration::from_secs(1),
		}
	}
}

impl Default for Publish {
	fn default() -> Self {
		Self {
			build_concurrency: 8,
			tag_concurrency: 16,
		}
	}
}

impl Default for Repl {
	fn default() -> Self {
		Self {
			history_size: 10_000,
		}
	}
}

impl Default for Server {
	fn default() -> Self {
		Self {
			access: tg::server::Access::User,
			directory: None,
			kill_timeout: Duration::from_secs(1),
			start_timeout: Duration::from_secs(5),
			stop_timeout: Duration::from_secs(10),
		}
	}
}

impl Default for Viewer {
	fn default() -> Self {
		Self {
			blob_length_limit: 1 << 20,
			layout: None,
			loading_delay: Duration::from_millis(20),
			log_page_size: 4096,
			process_log_line_limit: 16 * 1024,
			render_interval: Duration::from_millis(100),
		}
	}
}

impl Default for ViewerLayout {
	fn default() -> Self {
		Self {
			data: BoolOr::Bool(true),
			log: true,
			rotated: false,
			tree: BoolOr::Bool(true),
		}
	}
}

fn default_export() -> String {
	"default".to_owned()
}

fn is_default_export(export: &String) -> bool {
	export == "default"
}

fn resolve_client_process_attach(source: ClientProcessAttach) -> tg::process::attach::Config {
	let mut target = tg::process::attach::Config::default();
	if let Some(value) = source.event_capacity {
		target.event_capacity = value;
	}
	if let Some(value) = source.input_capacity {
		target.input_capacity = value;
	}
	if let Some(value) = source.max_messages {
		target.max_messages = value;
	}
	if let Some(value) = source.max_requests {
		target.max_requests = value;
	}
	if let Some(value) = source.message_capacity {
		target.message_capacity = value;
	}
	target
}

fn resolve_client_progress(source: ClientProgress) -> tg::progress::Config {
	let mut target = tg::progress::Config::default();
	if let Some(value) = source.interval {
		target.interval = value;
	}
	target
}

fn required<T>(value: Option<T>, field: &'static str) -> tg::Result<T> {
	let value = value.ok_or_else(|| tg::error!(%field, "a required config field is missing"))?;

	Ok(value)
}

#[cfg(test)]
mod tests {
	use {super::*, tangram_util::fs::Temp};

	#[test]
	fn configuration_formats_preserve_nested_options() {
		for (format, valid, invalid) in [
			(
				Format::Json,
				r#"{"sandbox":{"ttl":1.5}}"#,
				r#"{"sandbox":{"typo":1}}"#,
			),
			(Format::Toml, "[sandbox]\nttl = 1.5", "[sandbox]\ntypo = 1"),
			(Format::Yaml, "sandbox:\n  ttl: 1.5", "sandbox:\n  typo: 1"),
		] {
			let config = Config::deserialize(valid, format).unwrap();
			let encoded = config.serialize(format).unwrap();
			assert!(encoded.contains("time_to_live"));
			let config = Config::deserialize(&encoded, format).unwrap();
			assert_eq!(
				config.sandbox.unwrap().time_to_live,
				Some(Duration::from_millis(1500))
			);
			assert!(Config::deserialize(invalid, format).is_err());
		}
	}

	#[test]
	fn reads_viewer_layout_fractions() {
		let config =
			Config::deserialize(r#"{"viewer":{"layout":{"tree":0.4}}}"#, Format::Json).unwrap();
		let layout = config.viewer.unwrap().layout.unwrap();
		assert_eq!(
			layout,
			ViewerLayout {
				tree: BoolOr::Value(0.4),
				..ViewerLayout::default()
			}
		);
		for layout in [r#"{"tree":1.2}"#, r#"{"data":-0.1}"#] {
			let config = format!(r#"{{"viewer":{{"layout":{layout}}}}}"#);
			assert!(Config::deserialize(&config, Format::Json).is_err());
		}
	}

	#[test]
	fn saves_only_the_viewer_layout() {
		let temp = Temp::new().unwrap();
		let path = temp.path().join("config.json");
		let layout = ViewerLayout {
			data: BoolOr::Bool(false),
			log: false,
			rotated: true,
			tree: BoolOr::Value(0.4),
		};
		layout.save(&path).unwrap();
		assert_eq!(
			Config::try_read(&path)
				.unwrap()
				.unwrap()
				.viewer
				.unwrap()
				.layout,
			Some(layout)
		);
		std::fs::write(
			&path,
			r#"{"viewer":{"log_page_size":1024},"roles":["api"]}"#,
		)
		.unwrap();
		layout.save(&path).unwrap();
		let config: serde_json::Value =
			serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
		assert_eq!(config["viewer"]["log_page_size"], 1024);
		assert_eq!(config["roles"][0], "api");
		assert_eq!(
			config["viewer"]["layout"],
			serde_json::json!({"data":false,"log":false,"rotated":true,"tree":0.4})
		);
		std::fs::write(&path, "{").unwrap();
		assert!(layout.save(&path).is_err());
		assert_eq!(std::fs::read_to_string(&path).unwrap(), "{");
	}

	#[test]
	fn reads_layered_configs() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let system = temp.path().join("system.json");
		let user = temp.path().join("user.json");
		std::fs::write(
			&system,
			r#"{
				"client": {"http": {"coalescing_target_size": 32768, "http2": {"connection_window_size": 4194304}}},
				"roles": ["api"],
				"runner": {"resources": {"filesystem_project_ids": {"count": 100, "start": 200}}},
				"server": {"start_timeout": 9},
				"shell": {"directories": {"/system": {}}},
				"tokio_console": true,
				"tokio_single_threaded": true,
				"tracing": false,
				"vfs": {"kind": "fuse"}
			}"#,
		)
		.unwrap();
		std::fs::write(
			&user,
			r#"{
				"client": {"http": {"http2": {"stream_window_size": 524288}}},
				"roles": [],
				"runner": {"resources": {"filesystem_project_ids": {"count": 300}}},
				"server": {"stop_timeout": 6},
				"shell": {"directories": {}},
				"tokio_console": false,
				"vfs": false
			}"#,
		)
		.unwrap();
		let config = Cli::try_read_config_with_paths(None, &system, Some(&user))
			.unwrap()
			.unwrap();

		let http = resolve_client_http(config.client.unwrap().http.unwrap()).unwrap();
		assert_eq!(http.coalescing_target_size, 32768);
		assert_eq!(http.http2.connection_window_size, 4_194_304);
		assert_eq!(http.http2.stream_window_size, 524_288);
		assert_eq!(config.roles, Some(BTreeSet::new()));
		let project_ids = config
			.runner
			.unwrap()
			.resources
			.unwrap()
			.filesystem_project_ids
			.unwrap();
		assert_eq!(project_ids.count, Some(300));
		assert_eq!(project_ids.start, Some(200));
		let server = config.server.unwrap().resolve();
		assert_eq!(server.start_timeout, Duration::from_secs(9));
		assert_eq!(server.stop_timeout, Duration::from_secs(6));
		assert_eq!(server.kill_timeout, Server::default().kill_timeout);
		assert!(config.shell.unwrap().directories.unwrap().is_empty());
		assert_eq!(config.tokio_console, Some(false));
		assert_eq!(config.tokio_single_threaded, Some(true));
		assert!(matches!(config.tracing, Some(BoolOr::Bool(false))));
		assert!(matches!(config.vfs, Some(BoolOr::Bool(false))));
	}

	#[test]
	fn merges_nested_server_settings() {
		let system: Config = serde_json::from_value(serde_json::json!({
			"remotes": { "entries": { "origin": { "url": "https://example.com" } } },
			"runner": { "stdio": { "buffer_size": 4096, "drained_ttl": 2 } },
			"version_check": { "enabled": false },
		}))
		.unwrap();
		let user: Config = serde_json::from_value(serde_json::json!({
			"remotes": { "cache": { "ttl": 5 } },
			"runner": { "stdio": { "drained_ttl": 3 } },
			"version_check": { "interval": 30 },
		}))
		.unwrap();
		let config = system.merge(user);
		let remotes = config.remotes.unwrap();
		let stdio = config.runner.unwrap().stdio.unwrap();
		let version_check = config.version_check.unwrap();

		assert!(remotes.entries.unwrap().contains_key("origin"));
		assert_eq!(
			remotes.cache.unwrap().time_to_live,
			Some(Duration::from_secs(5))
		);
		assert_eq!(stdio.buffer_size, Some(4096));
		assert_eq!(stdio.drained_time_to_live, Some(Duration::from_secs(3)));
		assert_eq!(version_check.enabled, Some(false));
		assert_eq!(version_check.interval, Some(Duration::from_secs(30)));
	}

	#[test]
	fn merges_server_access_and_directory() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let system = temp.path().join("system.json");
		let user = temp.path().join("user.json");
		std::fs::write(
			&system,
			r#"{"server": {"access": "group", "directory": "/var/lib/tangram"}}"#,
		)
		.unwrap();
		std::fs::write(&user, r#"{"server": {"stop_timeout": 6}}"#).unwrap();
		let config = Cli::try_read_config_with_paths(None, &system, Some(&user))
			.unwrap()
			.unwrap();
		let server = config.server.unwrap().resolve();
		assert_eq!(server.access, tg::server::Access::Group);
		assert_eq!(server.directory, Some(PathBuf::from("/var/lib/tangram")));
		assert_eq!(server.stop_timeout, Duration::from_secs(6));
		assert_eq!(Server::default().access, tg::server::Access::User);
	}

	#[test]
	fn reads_explicit_config_in_isolation() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let explicit = temp.path().join("explicit.toml");
		let system = temp.path().join("system.json");
		let user = temp.path().join("user.json");
		std::fs::write(&explicit, "checkout.enabled = false").unwrap();
		std::fs::write(&system, "invalid").unwrap();
		std::fs::write(&user, "invalid").unwrap();
		let config = Cli::try_read_config_with_paths(Some(&explicit), &system, Some(&user))
			.unwrap()
			.unwrap();
		assert_eq!(config.checkout.unwrap().enabled, Some(false));
	}

	#[test]
	fn edits_tokens_in_the_destination_config() {
		use usage_rs as usage;

		#[derive(usage::Cli)]
		struct Args {
			#[usage(flatten)]
			global: crate::Args,
		}

		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let system = temp.path().join("system.json");
		let user = temp.path().join("user.json");
		let system_contents = r#"{"checkout":{"enabled":false},"server":{"start_timeout":9}}"#;
		std::fs::write(&system, system_contents).unwrap();
		std::fs::write(&user, r#"{"tracing":{"stderr_format":"json"}}"#).unwrap();
		let args = Args::parse_from(&[std::ffi::OsStr::new("--config"), user.as_os_str()]).unwrap();
		let mut cli = Cli::new(args.global, crate::version(None));
		cli.config = Cli::try_read_config_with_paths(None, &system, Some(&user)).unwrap();

		cli.write_token("token".to_owned()).unwrap();
		let config = Config::try_read(&user).unwrap().unwrap();
		assert_eq!(config.token.as_deref(), Some("token"));
		assert!(config.checkout.is_none());
		assert!(config.server.is_none());
		let Some(BoolOr::Value(tracing)) = config.tracing else {
			panic!("expected tracing settings");
		};
		assert!(tracing.filter.is_none());
		assert!(tracing.output.is_none());
		assert_eq!(tracing.stderr_format, Some(TracingFormat::Json));
		assert_eq!(std::fs::read_to_string(&system).unwrap(), system_contents);

		cli.delete_token().unwrap();
		let config = Config::try_read(&user).unwrap().unwrap();
		assert!(config.token.is_none());
		assert!(config.checkout.is_none());
		assert!(config.server.is_none());
		assert_eq!(std::fs::read_to_string(&system).unwrap(), system_contents);
	}

	#[test]
	fn parses_and_resolves_client_http_coalescing_target_size() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"client": {
				"http": { "coalescing_target_size": 32768 },
			},
		}))
		.unwrap();
		let source = source.client.unwrap().http.unwrap();
		let target = resolve_client_http(source).unwrap();

		assert_eq!(target.coalescing_target_size, 32 * 1024);
	}

	#[test]
	fn rejects_zero_client_http_keep_alive_interval() {
		let source: ClientHttp = serde_json::from_value(serde_json::json!({
			"keep_alive_interval": 0,
		}))
		.unwrap();
		let error = resolve_client_http(source).unwrap_err();

		assert_eq!(
			error.to_string(),
			"expected client.http.keep_alive_interval to be greater than zero"
		);
	}

	#[test]
	fn rejects_zero_client_http_coalescing_target_size() {
		let source: ClientHttp = serde_json::from_value(serde_json::json!({
			"coalescing_target_size": 0,
		}))
		.unwrap();
		let error = resolve_client_http(source).unwrap_err();

		assert_eq!(
			error.to_string(),
			"expected client.http.coalescing_target_size to be greater than zero"
		);
	}

	#[test]
	fn parses_and_resolves_client_http2() {
		let source: ClientHttp = serde_json::from_value(serde_json::json!({
			"http2": { "connection_window_size": 4_194_304, "stream_window_size": 1_048_576 },
		}))
		.unwrap();
		let target = resolve_client_http(source).unwrap();

		assert_eq!(target.http2.connection_window_size, 4 * 1024 * 1024);
		assert_eq!(target.http2.max_concurrent_streams, None);
		assert_eq!(target.http2.stream_window_size, 1024 * 1024);
	}

	#[test]
	fn rejects_invalid_client_http2() {
		let source: ClientHttp = serde_json::from_value(serde_json::json!({
			"http2": { "connection_window_size": 1_048_576, "stream_window_size": 1_048_576 },
		}))
		.unwrap();
		let error = resolve_client_http(source).unwrap_err();

		assert_eq!(error.to_string(), "invalid client HTTP/2 configuration");
	}

	#[test]
	fn time_to_live_aliases_serialize_with_canonical_names() {
		for (name, runner_name, permission_name) in [
			(
				"time_to_live",
				"runner_time_to_live",
				"process_permission_time_to_live",
			),
			("ttl", "runner_ttl", "process_permission_ttl"),
		] {
			let value = serde_json::json!({
				"sandbox": {name: 1.5, permission_name: 2},
				"scheduler": {runner_name: 30},
				"watch": {name: 5},
			});
			let config: Config = serde_json::from_value(value).unwrap();
			let value = serde_json::to_value(config).unwrap();
			assert_eq!(
				value,
				serde_json::json!({
					"sandbox": {"time_to_live": 1.5, "process_permission_time_to_live": 2.0},
					"scheduler": {"runner_time_to_live": 30.0},
					"watch": {"time_to_live": 5.0},
				})
			);
		}
	}

	#[test]
	fn rejects_duplicate_time_to_live_aliases() {
		for value in [
			serde_json::json!({"runner": {"stdio": {"drained_time_to_live": 1, "drained_ttl": 2}}}),
			serde_json::json!({"sandbox": {"time_to_live": 1, "ttl": 2}}),
			serde_json::json!({"scheduler": {"runner_time_to_live": 1, "runner_ttl": 2}}),
		] {
			assert!(serde_json::from_value::<Config>(value).is_err());
		}
	}
}
