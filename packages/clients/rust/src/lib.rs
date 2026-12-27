use {
	crate::prelude::*,
	std::{
		fmt,
		ops::Deref,
		sync::{Arc, RwLock},
		time::Duration,
	},
	tangram_uri::Uri,
	tokio::io::{AsyncRead, AsyncWrite},
};

mod filter;
mod http;
mod request;
mod session;

pub use {
	self::{
		artifact::Handle as Artifact,
		availability::Availability,
		blob::Handle as Blob,
		builtin::{ArchiveFormat, CompressionFormat, DownloadMode, DownloadOptions},
		bundle::{bundle, bundle_with_instance},
		checkin::checkin,
		checkout::checkout,
		checksum::Checksum,
		command::Handle as Command,
		diagnostic::Handle as Diagnostic,
		directory::Handle as Directory,
		error::{Handle as Error, Result, ok},
		file::Handle as File,
		filter::Filter,
		graph::Handle as Graph,
		health::Health,
		id::Id,
		instance::{INSTANCE, Instance, init, init_with, try_instance},
		interface::Interface,
		location::Location,
		module::Handle as Module,
		mutation::Handle as Mutation,
		name::Name,
		named::Named,
		nonce::Nonce,
		object::Handle as Object,
		placeholder::Handle as Placeholder,
		position::Position,
		principal::Principal,
		process::{Handle as Process, build, exec, run, spawn},
		range::Range,
		reference::Reference,
		referent::Referent,
		sandbox::Handle as Sandbox,
		secret::Handle as Secret,
		selector::Selector,
		session::Session,
		specifier::Specifier,
		symlink::Handle as Symlink,
		tag::Handle as Tag,
		template::Handle as Template,
		value::Handle as Value,
	},
	tangram_either::Either,
};

pub(crate) use self::instance::instance;

pub mod artifact;
pub mod authentication;
pub mod authorization;
pub mod availability;
pub mod blob;
pub mod builtin;
pub mod bundle;
pub mod bytes;
pub mod check;
pub mod checkin;
pub mod checkout;
pub mod checkpoint;
pub mod checksum;
pub mod clean;
pub mod clock;
pub mod command;
pub mod compiler;
pub mod control;
pub mod diagnostic;
pub mod directory;
pub mod document;
pub mod error;
pub mod file;
pub mod format;
pub mod get;
pub mod grant;
pub mod graph;
pub mod group;
pub mod health;
pub mod host;
pub mod id;
pub mod index;
pub mod indexer;
pub mod instance;
pub mod interface;
pub mod list;
pub mod location;
pub mod match_;
pub mod module;
pub mod mutation;
pub mod name;
pub mod named;
pub mod node;
pub mod nonce;
pub mod object;
pub mod organization;
pub mod placeholder;
pub mod position;
pub mod principal;
pub mod process;
pub mod progress;
pub mod pull;
pub mod push;
pub mod range;
pub mod read;
pub mod reference;
pub mod referent;
pub mod remote;
pub mod resolve;
pub mod runner;
pub mod sandbox;
pub mod scheduler;
pub mod secret;
pub mod selector;
pub mod server;
pub mod specifier;
pub mod storage;
pub mod store;
pub mod symlink;
pub mod sync;
pub mod tag;
pub mod template;
pub mod token;
pub mod update;
pub mod usage;
pub mod user;
pub mod value;
pub mod watch;
pub mod whoami;
pub mod write;

pub mod prelude {
	pub use {
		super::instance::{
			Checkpoint as _, Clock as _, Ext as _, Grant as _, Group as _, Instance as _,
			Module as _, Object as _, Organization as _, Process as _, Remote as _, Runner as _,
			Sandbox as _, Secret as _, Tag as _, Token as _, User as _, Watch as _,
		},
		crate as tg,
	};
}

#[derive(Clone, derive_more::Debug)]
pub struct Arg {
	/// Establish a connection to the server.
	pub connect_retry: tangram_futures::retry::Options,

	pub http: Http,

	pub pool: tangram_pool::Options,

	pub process: tg::process::Config,

	pub progress: tg::progress::Config,

	/// Retry a request before a successful response when it is safe to repeat.
	pub request_retry: tangram_futures::retry::Options,

	pub sandbox: tg::sandbox::Config,

	/// Resume an established stream after an interruption.
	pub stream_retry: tangram_futures::retry::Options,

	pub sync: tg::sync::Config,

	#[debug(skip)]
	pub token: Option<String>,

	pub url: Option<Uri>,

	pub value: tg::value::Config,

	pub version: Option<String>,
}

#[derive(Clone, Copy, Debug)]
pub struct Http {
	pub coalescing_target_size: usize,
	pub connect_timeout: Duration,
	pub http2: tangram_http::http2::Config,
	pub keep_alive_interval: Option<Duration>,
	pub keep_alive_timeout: Option<Duration>,
	pub max_header_length: u64,
	pub request_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct Client(Arc<State>);

pub struct State {
	connect_retry: tangram_futures::retry::Options,
	context: Context,
	http: Http,
	pool: self::http::Pool,
	pool_options: tangram_pool::Options,
	process: tg::process::Config,
	progress: tg::progress::Config,
	request_retry: tangram_futures::retry::Options,
	sandbox: tg::sandbox::Config,
	service: self::http::Service,
	stream_retry: tangram_futures::retry::Options,
	sync: tg::sync::Config,
	url: Uri,
	value: tg::value::Config,
	version: String,
}

#[derive(Default, derive_more::Debug)]
pub struct Context {
	process: Option<tg::process::Id>,

	sandbox: Option<tg::sandbox::Id>,

	#[debug(skip)]
	token: Arc<RwLock<Option<String>>>,

	trusted: bool,
}

impl Clone for Context {
	fn clone(&self) -> Self {
		Self {
			process: self.process.clone(),
			sandbox: self.sandbox.clone(),
			token: Arc::new(RwLock::new(self.token())),
			trusted: self.trusted,
		}
	}
}

impl Context {
	#[must_use]
	pub fn new(token: Option<String>) -> Self {
		Self {
			process: None,
			sandbox: None,
			token: Arc::new(RwLock::new(token)),
			trusted: false,
		}
	}

	/// Get the process that a runner's token claims to act for.
	#[must_use]
	pub fn process(&self) -> Option<&tg::process::Id> {
		self.process.as_ref()
	}

	pub fn set_process(&mut self, process: Option<tg::process::Id>) {
		self.process = process;
	}

	/// Get the sandbox that a runner's token claims to act for.
	#[must_use]
	pub fn sandbox(&self) -> Option<&tg::sandbox::Id> {
		self.sandbox.as_ref()
	}

	pub fn set_sandbox(&mut self, sandbox: Option<tg::sandbox::Id>) {
		self.sandbox = sandbox;
	}

	#[must_use]
	pub fn token(&self) -> Option<String> {
		self.token.read().unwrap().clone()
	}

	pub fn set_token(&self, token: Option<String>) {
		*self.token.write().unwrap() = token;
	}

	#[must_use]
	pub fn trusted(&self) -> bool {
		self.trusted
	}

	pub fn set_trusted(&mut self, trusted: bool) {
		self.trusted = trusted;
	}
}

impl Client {
	pub fn new(arg: tg::Arg) -> tg::Result<Self> {
		let http = arg.http.validate()?;
		let process = arg.process.validate()?;
		let progress = arg.progress;
		let sandbox = arg.sandbox;
		let value = arg.value;
		Self::validate(progress, value)?;
		let url = match arg.url {
			Some(url) => url,
			None => Self::default_url()?,
		};
		let version = arg
			.version
			.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
		let pool_options = arg.pool;
		let connect_retry = arg.connect_retry;
		let request_retry = arg.request_retry;
		let stream_retry = arg.stream_retry;
		let sync = arg.sync;
		let context = Context::new(arg.token);
		let pool = Self::pool(pool_options, &connect_retry, &url, http);
		let service = Self::service(&version, &pool, &url, http);
		let client = Self(Arc::new(State {
			connect_retry,
			context,
			http,
			pool,
			pool_options,
			process,
			progress,
			request_retry,
			sandbox,
			service,
			stream_retry,
			sync,
			url,
			value,
			version,
		}));
		Ok(client)
	}

	pub fn with_env(arg: tg::Arg) -> tg::Result<Self> {
		let url = if let Some(url) = arg.url {
			Some(url)
		} else {
			Self::url_from_env()?
		};
		let token = if let Some(token) = arg.token {
			Some(token)
		} else {
			Self::token_from_env()
		};
		let arg = tg::Arg { token, url, ..arg };
		Self::new(arg)
	}

	pub async fn with_stream<S>(arg: tg::Arg, stream: S) -> tg::Result<Self>
	where
		S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
	{
		let http = arg.http.validate()?;
		let process = arg.process.validate()?;
		let progress = arg.progress;
		let sandbox = arg.sandbox;
		let value = arg.value;
		Self::validate(progress, value)?;
		let url = match arg.url {
			Some(url) => url,
			None => Uri::builder()
				.scheme("http+stdio")
				.path("")
				.build()
				.map_err(|error| tg::error!(!error, "failed to build the URL"))?,
		};
		let version = arg
			.version
			.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());
		let pool_options = arg.pool;
		let connect_retry = arg.connect_retry;
		let request_retry = arg.request_retry;
		let stream_retry = arg.stream_retry;
		let sync = arg.sync;
		let context = Context::new(arg.token);
		let sender = Self::handshake_h2(stream, http).await?;
		let options = tangram_pool::Options {
			max: 1,
			min: 1,
			shared: pool_options.shared,
			time_to_live: None,
		};
		let pool = self::http::Pool::new(options, || async {
			Err(self::http::Error::Other(tg::error!(
				"cannot create a connection for a stream client"
			)))
		});
		pool.add(self::http::Connection::new(sender));
		let service = Self::service(&version, &pool, &url, http);
		let client = Self(Arc::new(crate::State {
			connect_retry,
			context,
			http,
			pool,
			pool_options,
			process,
			progress,
			request_retry,
			sandbox,
			service,
			stream_retry,
			sync,
			url,
			value,
			version,
		}));
		Ok(client)
	}

	fn validate(progress: tg::progress::Config, value: tg::value::Config) -> tg::Result<()> {
		if progress.interval.is_zero() {
			return Err(tg::error!(
				"expected the progress interval to be greater than zero"
			));
		}
		if value.load_concurrency == 0 {
			return Err(tg::error!(
				"expected the value load concurrency to be greater than zero"
			));
		}
		Ok(())
	}

	fn default_url() -> tg::Result<Uri> {
		let path =
			std::env::home_dir().ok_or_else(|| tg::error!("failed to get the home directory"))?;
		let path = path.join(".tangram/socket");
		let path = path.to_str().ok_or_else(|| tg::error!("invalid path"))?;
		Uri::builder()
			.scheme("http+unix")
			.authority(path)
			.path("")
			.build()
			.map_err(|error| tg::error!(source = error, "failed to build the URL"))
	}

	fn token_from_env() -> Option<String> {
		std::env::var("TANGRAM_TOKEN").ok()
	}

	fn url_from_env() -> tg::Result<Option<Uri>> {
		std::env::var("TANGRAM_URL")
			.ok()
			.map(|url| {
				url.parse()
					.map_err(|error| tg::error!(source = error, "failed to parse the URL"))
			})
			.transpose()
	}

	#[must_use]
	pub fn context(&self) -> &Context {
		&self.context
	}

	pub fn set_token(&self, token: Option<String>) {
		self.context.set_token(token);
	}

	#[must_use]
	pub fn session(&self, context: &Context) -> Session {
		Session::new(self.clone(), context.clone())
	}

	#[must_use]
	pub fn http(&self) -> Http {
		self.0.http
	}

	#[must_use]
	pub fn url(&self) -> &Uri {
		&self.0.url
	}

	#[must_use]
	pub fn compatibility_date() -> jiff::Timestamp {
		"2026-01-01T00:00:00Z".parse().unwrap()
	}

	#[must_use]
	pub fn user_agent(version: &str) -> String {
		format!("tangram/{version}")
	}

	#[must_use]
	pub fn version(&self) -> &str {
		&self.0.version
	}
}

impl fmt::Debug for State {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("State")
			.field("context", &self.context)
			.field("pool_options", &self.pool_options)
			.field("process", &self.process)
			.field("progress", &self.progress)
			.field("connect_retry", &self.connect_retry)
			.field("request_retry", &self.request_retry)
			.field("sandbox", &self.sandbox)
			.field("stream_retry", &self.stream_retry)
			.field("sync", &self.sync)
			.field("url", &self.url)
			.field("value", &self.value)
			.field("version", &self.version)
			.finish_non_exhaustive()
	}
}

impl Deref for Client {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Default for Arg {
	fn default() -> Self {
		let pool = tangram_pool::Options {
			max: 1,
			min: 0,
			shared: usize::MAX,
			time_to_live: None,
		};
		let stream_retry = tangram_futures::retry::Options {
			max_retries: u64::MAX,
			..Default::default()
		};
		Self {
			connect_retry: tangram_futures::retry::Options::default(),
			http: Http::default(),
			pool,
			process: tg::process::Config::default(),
			progress: tg::progress::Config::default(),
			request_retry: tangram_futures::retry::Options::default(),
			sandbox: tg::sandbox::Config::default(),
			stream_retry,
			sync: tg::sync::Config::default(),
			token: None,
			url: None,
			value: tg::value::Config::default(),
			version: None,
		}
	}
}

impl Default for Http {
	fn default() -> Self {
		Self {
			coalescing_target_size: tangram_http::body::coalesce::DEFAULT_COALESCING_TARGET_SIZE,
			connect_timeout: Duration::from_secs(1),
			http2: tangram_http::http2::Config::default(),
			keep_alive_interval: None,
			keep_alive_timeout: None,
			max_header_length: 1_048_576,
			request_timeout: Duration::from_mins(1),
		}
	}
}

impl Http {
	fn validate(self) -> tg::Result<Self> {
		if self.coalescing_target_size == 0 {
			return Err(tg::error!(
				"expected the HTTP coalescing target size to be greater than zero"
			));
		}
		if self.connect_timeout.is_zero() {
			return Err(tg::error!(
				"expected the HTTP connect timeout to be greater than zero"
			));
		}
		if self
			.keep_alive_interval
			.is_some_and(|value| value.is_zero())
		{
			return Err(tg::error!(
				"expected the HTTP keep alive interval to be greater than zero"
			));
		}
		if self.keep_alive_timeout.is_some_and(|value| value.is_zero()) {
			return Err(tg::error!(
				"expected the HTTP keep alive timeout to be greater than zero"
			));
		}
		if self.max_header_length == 0 {
			return Err(tg::error!(
				"expected the HTTP max header length to be greater than zero"
			));
		}
		if self.request_timeout.is_zero() {
			return Err(tg::error!(
				"expected the HTTP request timeout to be greater than zero"
			));
		}
		self.http2
			.validate()
			.map_err(|source| tg::error!(!source, "invalid HTTP/2 configuration"))?;
		Ok(self)
	}
}
