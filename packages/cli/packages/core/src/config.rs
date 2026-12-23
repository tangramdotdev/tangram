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

mod merge;

const SYSTEM_CONFIG_PATH: &str = "/etc/tangram/config.json";

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub advanced: Option<Advanced>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub archive: Option<Archive>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub authentication: Option<Authentication>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub billing: Option<Billing>,

	/// Configure the builtin commands.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub builtin: Option<BuiltinOptions>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<Cache>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkin: Option<Checkin>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<Checkout>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkouts: Option<bool>,

	/// Configure the client.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client: Option<Client>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control: Option<Control>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database: Option<Database>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http: Option<Http>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<Index>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub indexer: Option<Indexer>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub instance: Option<String>,

	/// Configure the server's log, which the server writes to files in the `log` directory of its directory when this is `true` or an object, or when `tangram serve` is run with `--log` and this is absent.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log: Option<BoolOr<Log>>,

	/// The manager that starts and stops the server: `app`, `cli`, `openrc`, or `systemd`. A declared `openrc` or `systemd` applies only where that manager is running.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub manager: Option<tg::server::Manager>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub messenger: Option<Messenger>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub node: Option<Node>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object: Option<Object>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pagination: Option<Pagination>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub primary_region: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process: Option<Process>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<Progress>,

	/// Configure the publish command.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub publish: Option<PublishOptions>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<Read>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,

	/// Configure the clients that the server creates for its regions.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub region_client: Option<ServerClient>,

	/// Authenticate tag target permissions forwarded between regions.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub region_secret: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub regions: Option<Vec<Region>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remote_cache: Option<RemoteCache>,

	/// Configure the clients that the server creates for its remotes.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remote_client: Option<ServerClient>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remotes: Option<BTreeMap<String, Remote>>,

	/// Configure the REPL.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub repl: Option<ReplOptions>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub roles: Option<BTreeSet<Role>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub runner: Option<Runner>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<Sandbox>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub scheduler: Option<Scheduler>,

	/// Configure the keys that encrypt secret values at rest.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub secrets: Option<Secrets>,

	/// Configure how the CLI starts and stops the server.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub server: Option<ServerOptions>,

	/// Configure shell behavior.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shell: Option<Shell>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<SyncOptions>,

	/// Configure telemetry export via OpenTelemetry.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub telemetry: Option<Telemetry>,

	/// The token.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,

	/// Enable tokio console.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokio_console: Option<bool>,

	/// Use the tokio current thread runtime instead of the multi-threaded runtime.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokio_single_threaded: Option<bool>,

	/// Configure tracing.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tracing: Option<BoolOr<Tracing>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage: Option<BoolOr<Usage>>,

	/// Set the V8 thread pool size.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub v8_thread_pool_size: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub verification: Option<Verification>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub version: Option<String>,

	/// Configure the viewer.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub viewer: Option<ViewerOptions>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub vfs: Option<BoolOr<Vfs>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub watch: Option<BoolOr<Watch>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<Write>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Archive {
	S3(S3Archive),
}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct S3Archive {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub access_key: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub bucket: Option<String>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub endpoint: Option<Uri>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub express: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path_style: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<ArchivePool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub region: Option<String>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub secret_key: Option<String>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub session_refresh_buffer: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivePool {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Copy, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
pub enum BoolOr<T> {
	Bool(bool),

	Value(T),
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum CapacityThreshold {
	Bytes(CapacityThresholdDirection<u64>),

	Ratio(CapacityThresholdDirection<f64>),
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
pub enum CapacityThresholdDirection<T> {
	Above(CapacityThresholdAbove<T>),

	Below(CapacityThresholdBelow<T>),
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityThresholdAbove<T> {
	pub start_above: T,
	pub stop_at: T,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityThresholdBelow<T> {
	pub start_below: T,
	pub stop_at: T,
}

#[derive(
	Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Deserialize, serde::Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Role {
	Api,

	Indexer,

	Runner,

	Scheduler,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Advanced {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkpoints: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub clock: Option<AdvancedClock>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub disable_version_check: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub internal_error_locations: Option<bool>,

	/// Share state across servers using PostgreSQL, `FoundationDB`, Scylla and NATS. Disable checkouts and run each runner on a separate single-server instance.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub multi_server: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub preserve_temp_directories: Option<bool>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub version_check_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AdvancedClock {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<jiff::Timestamp>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Authentication {
	/// Allow anonymous ownership of groups, organizations, tags, processes, and sandboxes.
	/// Defaults to true when user authentication is disabled and false when it is enabled.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub anonymous_ownership: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<AuthenticationCache>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub root: Option<RootAuthentication>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tokens: Option<TokenStrings>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub users: Option<BoolOr<UserAuthentication>>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RootAuthentication {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TokenStrings {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub previous_secrets: Option<Vec<PreviousAuthenticationSecret>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub secret: Option<BoolOr<AuthenticationSecret>>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct UserAuthentication {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub providers: Option<AuthenticationProviders>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub web_url: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationProviders {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub github: Option<Github>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub insecure: Option<BoolOr<Insecure>>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Insecure {}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Github {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub auth_url: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub client_id: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub client_secret: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub redirect_url: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub token_url: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
	/// Retry a write when a name resolves to a different node after authorization.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Secrets {
	/// The keys, of which the first encrypts new values and every key decrypts.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keys: Option<Vec<SecretKey>>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SecretKey {
	/// The algorithm that the key uses.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<SecretAlgorithm>,

	/// The key's ID, which is stored with each value that the key encrypts.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<String>,

	/// The path of a file that contains the key's 32 bytes, either raw or hex encoded.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
pub enum SecretAlgorithm {
	#[default]
	#[serde(rename = "aes_256_gcm")]
	Aes256Gcm,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Billing {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stripe: Option<tangram_billing_stripe::config::Options>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Verification {
	/// Configure permission checks and searches.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<VerificationPermissions>,

	/// Give shared cache writes and live syncs time to prove availability before searching the index.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub search_delay: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct VerificationPermissions {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<PermissionCache>,

	#[serde(default, rename = "final", skip_serializing_if = "Option::is_none")]
	pub final_: Option<BoolOr<PermissionSearches>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub initial: Option<BoolOr<PermissionSearches>>,

	/// Limit the number of ancestor IDs in a hinted path.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_ancestor_hints: Option<usize>,

	/// Require permission to read objects by ID.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub objects: Option<bool>,

	/// Require permission to read processes by ID. Process control always requires permission.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub processes: Option<bool>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "named_ttl", default, skip_serializing_if = "Option::is_none")]
	pub named_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearches {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ancestor: Option<PermissionSearch>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub descendant: Option<PermissionSearch>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subtree: Option<PermissionSubtree>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionSearch {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_depth: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_edges: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_nodes: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub page_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PermissionSubtree {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_depth: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_objects: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_processes: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AuthenticationSecret {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<tg::authentication::Algorithm>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PreviousAuthenticationSecret {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub algorithm: Option<tg::authentication::Algorithm>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Checkin {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub blob: Option<CheckinBlob>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<CheckinCheckout>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub copy: Option<CheckinCopy>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hash: Option<CheckinHash>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub solve: Option<CheckinSolve>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckinBlob {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckinCheckout {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckinCopy {
	Reflink,
	Stream,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckinHash {
	Copy,
	Source,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CheckinSolve {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub prefetch_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Checkout {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
	/// The retry for get process and get sandbox control requests.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get_retry: Option<Retry>,

	/// The maximum time in seconds to wait for a live process or sandbox read response.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_timeout: Option<Duration>,

	/// The number of replies that a holder of processes or sandboxes remembers, so that it answers a duplicate request without acting on it again.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reply_capacity: Option<usize>,

	/// How long in seconds a holder of processes or sandboxes remembers a reply after it was last used.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "reply_ttl", default, skip_serializing_if = "Option::is_none")]
	pub reply_time_to_live: Option<Duration>,

	/// The retry for process, sandbox, and runner control requests.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_retry: Option<Retry>,

	/// The maximum time in seconds to wait for a process, sandbox, or runner control response.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	/// The ttl in seconds of unacknowledged messages in a control stream inbox.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "stream_inbox_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub stream_inbox_time_to_live: Option<Duration>,

	/// The retry for resending unacknowledged control stream messages.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_retry: Option<Retry>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Database {
	Postgres(PostgresDatabase),

	Sqlite(SqliteDatabase),

	Turso(TursoDatabase),
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseIndexQueue {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wakeup_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresDatabase {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<PostgresDatabaseConnection>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<PostgresDatabaseConnection>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresDatabaseConnection {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct DatabasePool {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SqliteDatabase {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct TursoDatabase {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub busy_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<DatabaseIndexQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<DatabasePool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Http {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub coalescing_target_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub idle_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub listeners: Option<Vec<HttpListener>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_arg_length: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Http2 {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connection_window_size: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_concurrent_reset_streams: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_concurrent_streams: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_window_size: Option<u32>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpListener {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub tls: Option<HttpTls>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTls {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub certificate: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub key: Option<PathBuf>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Index {
	Fdb(FdbIndex),

	Lmdb(LmdbIndex),
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexVerification {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexRead {
	/// The maximum number of requests that a read task reads in one transaction.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	/// The number of read tasks, each of which reads the requests that wait in one transaction at a time.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// The maximum number of requests that wait for a read task.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FdbIndexWrite {
	/// The number of write tasks, each of which applies the writes that wait in one transaction at a time.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// The maximum estimated bytes of the writes that wait for a write task.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_size: Option<usize>,

	/// The estimated bytes of the keys and values that a transaction sets, at which a write task stops taking writes.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FdbIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleaning_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cluster: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub instance: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions_partition_total: Option<u64>,

	/// The maximum size in bytes of each fragment of stored process data.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_data_fragment_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read: Option<FdbIndexRead>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_and_metadata_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_relation_batch_size: Option<usize>,

	/// The maximum size in bytes of a transaction, including its keys, values, cleared ranges, and conflict ranges, or the FDB default of 10,000,000 when none is set.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size_limit: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_propagation_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub verification: Option<FdbIndexVerification>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write: Option<FdbIndexWrite>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct LmdbIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub map_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_readers: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub posix_sem_prefix: Option<String>,

	/// The maximum size in bytes of each fragment of stored process data.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_data_fragment_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_request_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_transaction_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub transaction_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation_partition_total: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Indexer {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub archive_queue: Option<IndexerArchiveQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub billing_cleanup: Option<IndexerBillingCleanup>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<IndexerCache>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capture: Option<BoolOr<IndexerCapture>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cleaning: Option<BoolOr<IndexerCleaning>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database_index_queue: Option<BoolOr<IndexerDatabaseIndexQueue>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub enqueue: Option<IndexerEnqueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::indexer::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_queue: Option<IndexerIndexQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_cache: Option<BoolOr<IndexerLogCache>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_cache: Option<IndexerObjectCache>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request: Option<IndexerRequest>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub updates: Option<IndexerUpdates>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerArchiveQueue {
	/// The maximum number of archive writes to hold in memory for the archive write task. A request's archive writes beyond it are written to the cache's archive queue, from which the write task reads them. The default is 65,536.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<usize>,

	/// The capacity of the channel of requests to the archive queue task. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	/// The maximum number of concurrent archive queue item writes to the cache. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// Whether every archive write is written to the cache's archive queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The maximum number of archive queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<u64>,

	/// The number of archive queue sequences to reserve in the index at once when the queue is durable. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sequence_reservation_size: Option<u64>,

	/// The maximum number of archive queue sequences whose writes the write task applies concurrently. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_concurrency: Option<usize>,

	/// The retry options of the archive write task's wait for an object put to reach the cache.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_retry: Option<Retry>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerIndexQueue {
	/// The maximum number of index writes to hold in memory for the index write task. A request's index writes beyond it are written to the cache's index queue, from which the write task reads them. The default is 65,536.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<usize>,

	/// The capacity of the channel of requests to the index queue task. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	/// The maximum number of concurrent index queue item writes to the cache. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	/// Whether every index write is written to the cache's index queue, with its sequences reserved in the index, so that the indexer recovers the queue when it restarts. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The maximum number of index queue items that the write task reads from the cache at once, which is also limited to the number of its free tasks. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<u64>,

	/// The number of index queue sequences to reserve in the index at once when the queue is durable. The default is 1,024.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sequence_reservation_size: Option<u64>,

	/// The maximum number of index queue sequences whose writes the write task applies concurrently. The default is 64.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerEnqueue {
	/// The maximum number of encoded bytes of archive writes and index writes in each indexer request.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerBillingCleanup {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "webhook_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub webhook_time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCache {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCapture {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "delegation_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub delegation_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry_delay: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerCleaning {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<CapacityThreshold>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerDatabaseIndexQueue {}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerPartitions {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub end: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerRequest {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "response_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub response_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub wait_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerLogCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerObjectCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerUpdates {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_process_depth: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permissions: Option<IndexerUpdate>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_and_metadata: Option<IndexerUpdate>,

	/// The usage aggregation, whose partitions are usage partitions.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_aggregation: Option<IndexerUpdate>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub usage_propagation: Option<IndexerUpdate>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexerUpdate {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partitions: Option<IndexerPartitions>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Log {
	/// The maximum number of log files to keep, including the current one. The default is 8.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_files: Option<usize>,

	/// The size in bytes at which the server starts a new log file. The default is 256 MiB.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_size: Option<u64>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Messenger {
	Memory(MemoryMessenger),

	Nats(NatsMessenger),
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryMessenger {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subscription_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct NatsMessenger {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub credentials: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub password: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub username: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Object {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<ObjectCache>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub put: Option<ObjectPut>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub put_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_checkpoint_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectPut {
	/// Whether this server, when it puts an object, writes it to the cache concurrently with enqueueing its index and archive writes, instead of before. Its object writes then say that the object may not be in the cache yet, so that the indexer waits for it. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrent: Option<bool>,

	/// The retry for an indexer's wait for the cache put of an object write that does not say that its object is in the cache, before it discards the index write.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrent_cache_retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<CapacityThreshold>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partition_total: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum Cache {
	Fjall(FjallCache),

	Lmdb(LmdbCache),

	Memory(MemoryCache),

	Rocksdb(RocksdbCache),

	Scylla(ScyllaCache),
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FjallCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct LmdbCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub map_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_readers: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub posix_sem_prefix: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryCache {}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RocksdbCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub write_channel_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCache {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub addr: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub capacity: Option<ScyllaCacheCapacity>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connections: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get_by_positions_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keepalive: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keyspace: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub partition_offset: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub password: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub speculative_execution: Option<ScyllaCacheSpeculativeExecution>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub username: Option<String>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum ScyllaCacheCapacity {
	Prometheus(ScyllaCachePrometheusCapacity),
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCachePrometheusCapacity {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub available_query: Option<String>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub total_query: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum ScyllaCacheSpeculativeExecution {
	Percentile(ScyllaCachePercentileSpeculativeExecution),

	Simple(ScyllaCacheSimpleSpeculativeExecution),
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCachePercentileSpeculativeExecution {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retry_count: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub percentile: Option<f64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ScyllaCacheSimpleSpeculativeExecution {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retry_count: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry_interval: Option<u64>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Process {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub attach: Option<ProcessAttach>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub children_wakeup_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control: Option<ClientProcessControl>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_service: Option<Service>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_children_page_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_log_read_size: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id_proof_window: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub local_control_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_cache_partition_total: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "log_ttl", default, skip_serializing_if = "Option::is_none")]
	pub log_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub spawn: Option<Spawn>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub status_wakeup_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_log_batch: Option<ProcessStdioLogBatch>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_open_retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_open_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_relay: Option<StdioRelay>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_relay_retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_retire_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_wakeup_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttt", default, skip_serializing_if = "Option::is_none")]
	pub time_to_touch: Option<Duration>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessAttach {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub high_priority_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub low_priority_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_operations: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending_messages: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_unacknowledged_responses: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service: Option<Service>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub spawn_channel_capacity: Option<usize>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessStdioLogBatch {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_chunks: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Spawn {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub authorization_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub create_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct StdioRelay {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ack_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ack_threshold: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_overhead: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub window: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Pagination {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_limit: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_limit: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Read {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index_batch_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Region {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub name: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Reconnect {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backoff: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub jitter: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retries: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Retry {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backoff: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub jitter: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_retries: Option<u64>,
}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Remote {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub trusted: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,
}

/// The configuration of the clients that a server creates for its remotes or its regions.
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerClient {
	/// Configure the client connection pool.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<Pool>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteCache {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Default, derive_more::Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Runner {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub backend: Option<RunnerBackend>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	/// Whether to pin sandboxes with a CPU maximum to that many hardware threads. Enabled by default.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpu_affinity: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cpus: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub heartbeat_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::runner::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub javascript: Option<JavaScript>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_buffer_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory_sampling_interval: Option<Duration>,

	/// The shared CPU capacity admitted per hardware thread.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub overcommit: Option<tg::runner::Overcommit>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_control_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "process_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub process_state_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_log_delay: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_log_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_update_interval: Option<Duration>,

	/// The maximum number of object pushes that the runner runs concurrently. Unlimited by default.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub remote: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resources: Option<RunnerResources>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub restart_delay: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox_pool_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "sandbox_state_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub sandbox_state_time_to_live: Option<Duration>,

	/// The number of sandboxes that the runner runs at once, which defaults to its number of hardware threads.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandboxes: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "scheduler_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub scheduler_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_buffer_chunks: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_buffer_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stdio_drain_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "stdio_drained_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub stdio_drained_time_to_live: Option<Duration>,

	/// The interval at which the runner reports its stopped sandboxes and destroys its expired stopped sandboxes.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_interval: Option<Duration>,

	/// The number of stopped sandboxes that each of the runner's reports covers.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stopped_sandbox_report_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[debug(skip)]
	pub token: Option<String>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case", tag = "kind", deny_unknown_fields)]
pub enum RunnerBackend {
	Builtin(BuiltinBackend),
	Bubblewrap(BubblewrapBackend),
	CloudHypervisor(CloudHypervisorBackend),
	Gvisor(GvisorBackend),
	Seatbelt {},
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuiltinBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub gid_map: Option<IdMap>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,

	/// Whether to map the subordinate ranges of `/etc/subuid` and `/etc/subgid` into sandboxes when `uid_map` and `gid_map` are not set, which defaults to true.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub subordinate_ids: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub uid_map: Option<IdMap>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BubblewrapBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub seccomp: Option<tangram_sandbox::SeccompPolicy>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct GvisorBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub harden: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_inodes: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_filesystem_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_open_files: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub path: Option<PathBuf>,

	#[serde(default)]
	pub platform: tangram_sandbox::Platform,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub storage_limits: Option<bool>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct RunnerResources {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub filesystem_project_ids: Option<FilesystemProjectIds>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_duration: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pids: Option<u64>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct IdMap {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub helper: Option<PathBuf>,

	pub host: u32,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct FilesystemProjectIds {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub count: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<u32>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct JavaScript {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub engine: Option<JavaScriptEngine>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JavaScriptEngine {
	Auto,

	#[serde(alias = "quick_javascript", rename = "quickjs")]
	QuickJs,

	V8,
}

/// A duration in seconds.
#[serde_as]
#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(transparent)]
pub struct Seconds(#[serde_as(as = "DurationSecondsWithFrac")] pub Duration);

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Scheduler {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cache: Option<SchedulerCache>,

	/// The CPU bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_cpu: Option<tg::sandbox::Cpu>,

	/// The memory bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_memory: Option<tg::sandbox::Resource<u64>>,

	/// The storage bounds for a sandbox that omits them, where an omitted maximum means no limit.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_storage: Option<tg::sandbox::Resource<u64>>,

	/// Whether a restarted scheduler recovers its accepted requests from the index, or ends what its previous run left. The default is false.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub durable: Option<bool>,

	/// The hosts of the sandboxes that the scheduler accepts, which defaults to the server's host.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub hosts: Option<BTreeSet<String>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id: Option<tg::scheduler::Id>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_offer_failures: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_offers: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_offers_per_runner: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub offer_retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub offer_timeout: Option<Duration>,

	/// How long a server that enqueues sandboxes remembers a sandbox owner's ancestors, where zero reads them for every sandbox.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "owner_ancestors_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub owner_ancestors_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request: Option<SchedulerRequest>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub restart_delay: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "runner_ttl", default, skip_serializing_if = "Option::is_none")]
	pub runner_time_to_live: Option<Duration>,

	/// How long a request that no runner could fit stays queued before it fails, where zero rejects the request and null waits indefinitely.
	#[serde(
		default,
		skip_serializing_if = "Option::is_none",
		with = "serde_with::rust::unwrap_or_skip"
	)]
	pub unplaceable_timeout: Option<tg::update::Update<Seconds>>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerCache {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub poll_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerRequest {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub concurrency: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "response_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub response_time_to_live: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub timeout: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Sandbox {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub build_attempts: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cgroup_cleanup_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cgroup_cleanup_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub control_service: Option<Service>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub default_processes_page_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub id_proof_window: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub network: Option<SandboxNetwork>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub nice: Option<u8>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "process_permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub process_permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_permission_time_to_touch: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub processes_wakeup_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shutdown_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub status_wakeup_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct CloudHypervisorBackend {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub cloud_hypervisor_path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub dax: Option<BoolOr<Dax>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kernel_path: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub listener_port: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_cpu: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_memory: Option<u64>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub network_interface_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ready_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub serial_connect_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot: Option<PathBuf>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_cpu: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub snapshot_memory: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Dax {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub window_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SandboxNetwork {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub dns: Option<Vec<Ipv4Addr>>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub firewall: Option<SandboxNetworkFirewall>,

	#[serde_as(as = "Option<Vec<DisplayFromStr>>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub ip_ranges: Option<Vec<tangram_sandbox::ip::Range>>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub startup_timeout: Option<Duration>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxNetworkFirewall {
	Iptables,

	Nft,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncOptions {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub get: Option<SyncGet>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_frame_size: Option<u64>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub metadata_poll_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "permission_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub permission_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub permission_time_to_touch: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_interval: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub push_channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub put: Option<SyncPut>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service: Option<Service>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Service {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(
		alias = "attempt_ttl",
		default,
		skip_serializing_if = "Option::is_none"
	)]
	pub attempt_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub heartbeat_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub idle_timeout: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_ack_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGet {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout: Option<SyncGetCheckout>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_pointers: Option<bool>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub database: Option<SyncGetDatabase>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<SyncGetIndex>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue: Option<SyncGetQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<SyncGetStore>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetCheckout {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_read_handles: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_write_handles: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetDatabase {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetQueue {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetStore {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub fjall: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lmdb: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub memory: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub rocksdb: Option<SyncGetStoreObject>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub scylla: Option<SyncGetStoreObject>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncGetStoreObject {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_max_batch: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_max_bytes: Option<u64>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPut {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub index: Option<SyncPutIndex>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub queue: Option<SyncPutQueue>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resolve: Option<SyncPutResolve>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub store: Option<SyncPutStore>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutIndex {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutQueue {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutResolve {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub batch_timeout: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncPutStore {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub object_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_size: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_batch_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Vfs {
	/// The macOS app group identifier.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub app_group_identifier: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory_snapshot_cache_capacity: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory_snapshot_read_entry_limit: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub fuse: Option<VfsFuse>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io: Option<VfsIo>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kind: Option<VfsKind>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub nfs: Option<VfsNfs>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub passthrough: Option<VfsPassthrough>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll: Option<bool>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct VfsFuse {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_completion_batch_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_max_retired_slots_per_worker: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_max_slots_per_queue: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_max_worker_count: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_payload_memory_budget: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub io_uring_startup_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_write: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub mount_ready_timeout: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_write_async_concurrency: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_write_async_queue_depth: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub read_write_max_reader_count: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll_entries: Option<u32>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sqpoll_idle: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct VfsNfs {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lease_reaper_interval: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub lease_time: Option<Duration>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_array_length: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_compound_operations: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_connections: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_global_in_flight_requests: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_in_flight_requests_per_connection: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_name_length: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_pending_responses: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_read_size: Option<u32>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_record_size: Option<usize>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub port: Option<u16>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub readdir_concurrency: Option<usize>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VfsKind {
	Auto,

	Fskit,

	Fuse,

	Nfs,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VfsIo {
	Auto,

	IoUring,

	ReadWrite,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VfsPassthrough {
	Auto,

	Disabled,

	Required,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Watch {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub barrier: Option<WatchBarrier>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub channel_capacity: Option<usize>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Copy, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "kind")]
pub enum WatchBarrier {
	Scan,

	Sentinel(WatchBarrierSentinel),
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct WatchBarrierSentinel {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub settle: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "day_ttl", default, skip_serializing_if = "Option::is_none")]
	pub day_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "delta_ttl", default, skip_serializing_if = "Option::is_none")]
	pub delta_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "hour_ttl", default, skip_serializing_if = "Option::is_none")]
	pub hour_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "month_ttl", default, skip_serializing_if = "Option::is_none")]
	pub month_time_to_live: Option<Duration>,

	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "week_ttl", default, skip_serializing_if = "Option::is_none")]
	pub week_time_to_live: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Write {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub checkout_pointers: Option<bool>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Client {
	/// Configure HTTP behavior.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http: Option<ClientHttp>,

	/// Configure the client connection pool.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub pool: Option<Pool>,

	/// Configure process connections.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process: Option<ClientProcess>,

	/// Configure progress rendering.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress: Option<ClientProgress>,

	/// Configure reconnect retry options.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub reconnect: Option<Reconnect>,

	/// Configure request retry options.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub retry: Option<Retry>,

	/// Configure sandboxes.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<ClientSandbox>,

	/// Start a local server if none is running.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start: Option<bool>,

	/// Configure the retry options for reconnecting long-lived streams.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub stream_retry: Option<Retry>,

	/// Configure sync.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub sync: Option<ClientSync>,

	/// The URL of the server.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub url: Option<Uri>,

	/// Configure values.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub value: Option<ClientValue>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientHttp {
	/// The target size for coalesced request body frames.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub coalescing_target_size: Option<usize>,

	/// The timeout for creating a connection.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub connect_timeout: Option<Duration>,

	/// Configure HTTP/2.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub http2: Option<Http2>,

	/// The interval between HTTP/2 keep alive pings.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keep_alive_interval: Option<Duration>,

	/// The time to wait for a keep alive ping acknowledgement before closing the connection.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub keep_alive_timeout: Option<Duration>,

	/// The maximum length of a framed header in a response body.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_header_length: Option<u64>,

	/// The timeout for receiving a response to a request.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub request_timeout: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientProcess {
	/// Configure process attach connections.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub attach: Option<ClientProcessAttach>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientProcessAttach {
	/// The capacity of the progress event channel.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub event_capacity: Option<usize>,

	/// The capacity of the channel of messages sent to the server.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub input_capacity: Option<usize>,

	/// The maximum number of queued high priority messages.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_messages: Option<usize>,

	/// The maximum number of pending requests.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_requests: Option<usize>,

	/// The capacity of the channel of messages sent to the connection task.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_capacity: Option<usize>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientProcessControl {
	/// The capacity of the event channel.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub event_capacity: Option<usize>,

	/// The time to remember an acknowledged incoming request, so that a redelivered request is acknowledged without being delivered again.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "inbox_ttl", default, skip_serializing_if = "Option::is_none")]
	pub inbox_time_to_live: Option<Duration>,

	/// The maximum number of buffered events awaiting delivery.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_deliveries: Option<usize>,

	/// The maximum number of queued untracked messages.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_untracked_messages: Option<usize>,

	/// The capacity of the channel of messages sent to the connection task.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub message_capacity: Option<usize>,

	/// The interval at which unacknowledged messages are resent.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub resend_interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientProgress {
	/// The interval at which progress is rendered.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub interval: Option<Duration>,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientSandbox {
	/// The default ttl for a created sandbox.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,

	/// The default time to stop for a created sandbox.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub time_to_stop: Option<Duration>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientSync {
	/// The maximum size of a sync frame.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max_frame_size: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClientValue {
	/// The maximum number of objects to load concurrently.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub load_concurrency: Option<usize>,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Pool {
	/// The maximum number of connections.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub max: Option<usize>,

	/// The minimum number of connections.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub min: Option<usize>,

	/// The maximum number of concurrent requests per connection.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub shared: Option<usize>,

	/// The ttl for a connection.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(alias = "ttl", default, skip_serializing_if = "Option::is_none")]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Shell {
	/// Configure automatic shell directories.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directories: Option<BTreeMap<String, ShellDirectory>>,
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ShellDirectory {
	/// The export to run.
	#[serde(default = "default_export", skip_serializing_if = "is_default_export")]
	pub export: String,
}

#[serde_as]
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct BuiltinOptions {
	/// The interval at which a builtin progress indicator is redrawn.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub progress_interval: Option<Duration>,
}

#[derive(Clone, Copy, Debug)]
pub struct Builtin {
	/// The interval at which a builtin progress indicator is redrawn.
	pub progress_interval: Duration,
}

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct PublishOptions {
	/// The maximum number of concurrent builds of the exports of published packages.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub build_concurrency: Option<usize>,

	/// The maximum number of concurrent package tag lookups.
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

#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplOptions {
	/// The maximum number of history entries.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub history_size: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
pub struct Repl {
	/// The maximum number of history entries.
	pub history_size: usize,
}

#[serde_as]
#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ServerOptions {
	/// Who may use the local socket, the lock file, and checkouts: `user`, the default, for only the server's user, or `group` for the members of the server's group too.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub access: Option<tg::server::Access>,

	/// The server's directory, which overrides the `directory` key for `tangram server run` and for the commands that start, stop, and find the server, but not for other commands.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub directory: Option<PathBuf>,

	/// The time to wait for the server to exit after sending SIGTERM, before sending SIGKILL.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub kill_timeout: Option<Duration>,

	/// The time to wait for a spawned server to signal that it is ready.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub start_timeout: Option<Duration>,

	/// The time to wait for the server to exit after requesting a stop or restart, before forcing exit with SIGTERM.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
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
#[derive(Clone, Copy, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ViewerOptions {
	/// The maximum length of a blob that the viewer displays.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub blob_length_limit: Option<u64>,

	/// The fullscreen viewer pane layout.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub layout: Option<ViewerLayout>,

	/// The time to wait for an item's contents before showing a loading placeholder.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub loading_delay: Option<Duration>,

	/// The length of each page read from a process log.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub log_page_size: Option<u64>,

	/// The maximum length of the latest process log line shown in the tree.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub process_log_line_limit: Option<usize>,

	/// The interval at which the viewer polls for changes and redraws.
	#[serde_as(as = "Option<DurationSecondsWithFrac>")]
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

#[derive(Clone, Copy, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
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

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Telemetry {
	/// The OTLP endpoint URL.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub endpoint: Option<String>,

	/// The service name for OpenTelemetry.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub service_name: Option<String>,
}

#[derive(Clone, Debug, Default, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Tracing {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub filter: Option<String>,

	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub output: Option<TracingOutput>,

	/// The span events that the JSON format writes, drawn from `new`, `enter`, `exit`, and `close`. The default is all four.
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub span_events: Option<Vec<TracingSpanEvent>>,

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
	serde_with::DeserializeFromStr,
	serde_with::SerializeDisplay,
)]
#[display(rename_all = "snake_case")]
#[from_str(rename_all = "snake_case")]
pub enum TracingFormat {
	Json,

	#[default]
	Pretty,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TracingOutput {
	Otlp,

	#[default]
	Stderr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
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
		if let Some(clock) = self.advanced.and_then(|config| config.clock) {
			required(clock.start, "advanced.clock.start")?;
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
			Format::Json => serde_json::from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as JSON"))?,
			Format::Maml => maml::from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as MAML"))?,
			Format::Toml => toml::from_str(config)
				.map_err(|error| tg::error!(!error, "failed to deserialize the config as TOML"))?,
			Format::Yaml => serde_yaml::from_str(config)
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
			Format::Json => serde_json::to_string_pretty(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as JSON"))?,
			Format::Maml => maml::to_string(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as MAML"))?,
			Format::Toml => toml::to_string_pretty(self)
				.map_err(|error| tg::error!(!error, "failed to serialize the config as TOML"))?,
			Format::Yaml => serde_yaml::to_string(self)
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
		std::fs::write(&explicit, "checkouts = false").unwrap();
		std::fs::write(&system, "invalid").unwrap();
		std::fs::write(&user, "invalid").unwrap();
		let config = Cli::try_read_config_with_paths(Some(&explicit), &system, Some(&user))
			.unwrap()
			.unwrap();
		assert_eq!(config.checkouts, Some(false));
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
		let system_contents = r#"{"checkouts":false,"server":{"start_timeout":9}}"#;
		std::fs::write(&system, system_contents).unwrap();
		std::fs::write(&user, r#"{"tracing":{"stderr_format":"json"}}"#).unwrap();
		let args = Args::parse_from(&[std::ffi::OsStr::new("--config"), user.as_os_str()]).unwrap();
		let mut cli = Cli::new(args.global, crate::version(None));
		cli.config = Cli::try_read_config_with_paths(None, &system, Some(&user)).unwrap();

		cli.write_token("token".to_owned()).unwrap();
		let config = Config::try_read(&user).unwrap().unwrap();
		assert_eq!(config.token.as_deref(), Some("token"));
		assert!(config.checkouts.is_none());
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
		assert!(config.checkouts.is_none());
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
			serde_json::json!({"sandbox": {"time_to_live": 1, "ttl": 2}}),
			serde_json::json!({"scheduler": {"runner_time_to_live": 1, "runner_ttl": 2}}),
		] {
			assert!(serde_json::from_value::<Config>(value).is_err());
		}
	}
}
