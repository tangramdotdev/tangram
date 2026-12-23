use {
	self::{
		archive::Archive,
		cache::Cache,
		clock::Clock,
		context::{Context, Origin},
		database::Database,
		index::Index,
		messenger::Messenger,
		notification::Notifications,
		temp::Temp,
	},
	dashmap::{DashMap, DashSet},
	std::{
		collections::BTreeMap,
		ops::Deref,
		path::{Path, PathBuf},
		sync::{Arc, Mutex, Once},
		time::{Duration, Instant},
	},
	tangram_client::prelude::*,
	tangram_uri::Uri,
	tokio::io::AsyncWriteExt as _,
};

mod compiler;
mod diagnostics;
mod instance;
mod migrations;
mod notification;
mod region;
mod start;

pub use {
	self::{component::Component, session::Session},
	tangram_server_archive as archive, tangram_server_cache as cache,
	tangram_server_config::{self as config, Config},
	tangram_server_database as database, tangram_server_directory as directory,
	tangram_server_graph as graph, tangram_server_index as index,
	tangram_server_messenger as messenger,
};

pub mod authentication;
pub mod authorization;
pub mod billing;
pub mod check;
pub mod checkin;
pub mod checkout;
pub mod checkpoint;
pub mod checksum;
pub mod clean;
pub mod clock;
pub mod component;
pub mod context;
pub mod control;
pub mod cursor;
pub mod document;
pub mod format;
pub mod fs;
pub mod get;
pub mod grant;
pub mod group;
pub mod health;
pub mod holder;
pub mod http;
pub mod indexer;
pub mod list;
pub mod location;
pub mod log;
pub mod lsp;
pub mod match_;
pub mod module;
pub mod node;
pub mod object;
pub mod organization;
pub mod process;
pub mod pull;
pub mod push;
pub mod read;
pub mod remote;
pub mod runner;
pub mod sandbox;
pub mod scheduler;
pub mod secret;
pub mod service;
pub mod session;
pub mod stream;
pub mod sync;
pub mod tag;
pub mod temp;
pub mod token;
pub mod usage;
pub mod user;
pub mod verify;
pub mod vfs;
pub mod watch;
pub mod whoami;
pub mod write;

#[derive(Clone)]
pub struct Shared(Arc<Owned>);

pub struct Owned {
	guard: Guard,
	task: tangram_futures::task::Shared<()>,
}

/// Abort the component tasks if startup fails or is canceled, or when the running server is dropped.
struct Guard {
	server: Server,
}

#[derive(Clone)]
pub struct Server(Arc<State>);

pub struct State {
	pub archive: Option<Archive>,
	pub authentication_secrets: AuthenticationSecrets,
	pub cache: Cache,
	pub checkpoints: Option<Arc<checkpoint::State>>,
	pub clock: Clock,
	pub components: Components,
	pub config: Config,
	pub context: Context,
	pub database: Database,
	pub diagnostics: Mutex<Vec<tg::Diagnostic>>,
	pub index: Index,
	pub library: Mutex<Option<Arc<Temp>>>,
	pub lock: Mutex<Option<tokio::fs::File>>,
	pub messenger: Messenger,
	pub notifications: Notifications,
	pub path: PathBuf,
	pub regions: DashMap<String, tg::Client, fnv::FnvBuildHasher>,
	pub(crate) requests: tangram_futures::task::Stopper,
	pub shutdown: tokio::sync::watch::Sender<Option<Shutdown>>,
	pub tangram_image_path: PathBuf,
	pub tangram_path: PathBuf,
	pub temps: DashSet<PathBuf, fnv::FnvBuildHasher>,
	pub version: String,
}

pub struct Components {
	pub authentication: Box<dyn self::authentication::Component>,
	pub authorization: Box<dyn self::authorization::Component>,
	pub billing: Box<dyn self::billing::Component>,
	pub check: Box<dyn self::check::Component>,
	pub checkin: Box<dyn self::checkin::Component>,
	pub checkout: Box<dyn self::checkout::Component>,
	pub checkpoint: Box<dyn self::checkpoint::Component>,
	pub checksum: Box<dyn self::checksum::Component>,
	pub clean: Box<dyn self::clean::Component>,
	pub clock: Box<dyn self::clock::Component>,
	pub document: Box<dyn self::document::Component>,
	pub format: Box<dyn self::format::Component>,
	pub get: Box<dyn self::get::Component>,
	pub grant: Box<dyn self::grant::Component>,
	pub group: Box<dyn self::group::Component>,
	pub health: Box<dyn self::health::Component>,
	pub indexer: Box<dyn self::indexer::Component>,
	pub list: Box<dyn self::list::Component>,
	pub log: Box<dyn self::log::Component>,
	pub lsp: Box<dyn self::lsp::Component>,
	pub match_: Box<dyn self::match_::Component>,
	pub module: Box<dyn self::module::Component>,
	pub node: Box<dyn self::node::Component>,
	pub object: Box<dyn self::object::Component>,
	pub organization: Box<dyn self::organization::Component>,
	pub process: Box<dyn self::process::Component>,
	pub pull: Box<dyn self::pull::Component>,
	pub push: Box<dyn self::push::Component>,
	pub read: Box<dyn self::read::Component>,
	pub remote: Box<dyn self::remote::Component>,
	pub runner: Box<dyn self::runner::Component>,
	pub sandbox: Box<dyn self::sandbox::Component>,
	pub scheduler: Box<dyn self::scheduler::Component>,
	pub secret: Box<dyn self::secret::Component>,
	pub sync: Box<dyn self::sync::Component>,
	pub tag: Box<dyn self::tag::Component>,
	pub usage: Box<dyn self::usage::Component>,
	pub token: Box<dyn self::token::Component>,
	pub user: Box<dyn self::user::Component>,
	pub verify: Box<dyn self::verify::Component>,
	pub vfs: Box<dyn self::vfs::Component>,
	pub watch: Box<dyn self::watch::Component>,
	pub whoami: Box<dyn self::whoami::Component>,
	pub write: Box<dyn self::write::Component>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shutdown {
	Graceful,
	Restart,
}

pub struct AuthenticationSecrets {
	pub previous_secrets: BTreeMap<u64, tg::authentication::Secret>,
	pub secret: Option<tg::authentication::Secret>,
}

impl Owned {
	#[must_use]
	pub fn instance(&self) -> impl tg::Instance {
		self.guard.server.clone()
	}

	pub fn shutdown(&self, shutdown: Shutdown) {
		self.guard.server.shutdown.send_replace(Some(shutdown));
		self.guard.server.requests.stop();
		self.guard.server.components.runner.stop_runner_task();
		self.task.stop();
	}

	pub async fn wait(&self) -> tg::Result<()> {
		self.task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the server task panicked"))
	}
}

impl Server {
	#[must_use]
	pub fn arg(&self) -> tg::Arg {
		let default_url = || {
			let path = self.path.join("socket");
			let path = path.to_str().unwrap();
			Uri::builder()
				.scheme("http+unix")
				.authority(path)
				.path("")
				.build()
				.unwrap()
		};
		let http = &self.config.http;
		let url = if http.listeners.is_empty() {
			Some(default_url())
		} else {
			http.listeners
				.iter()
				.find(|listener| !matches!(listener.url.scheme(), Some("http+stdio")))
				.map(|listener| listener.url.clone())
		};
		tg::Arg {
			http: tg::Http {
				http2: self.config.http.http2,
				..Default::default()
			},
			stream_retry: Self::client_stream_retry(),
			sync: tg::sync::Config {
				max_frame_size: self.config.sync.max_frame_size,
			},
			url,
			version: Some(self.version.clone()),
			..Default::default()
		}
	}

	/// Get the stream retry of the clients that a server creates, which reconnect for as long as the server runs.
	#[must_use]
	pub fn client_stream_retry() -> tangram_futures::retry::Options {
		tangram_futures::retry::Options {
			max_retries: u64::MAX,
			..Default::default()
		}
	}

	#[must_use]
	pub fn session(&self, context: &Context) -> Session {
		Session::new(self.clone(), context.clone())
	}

	#[must_use]
	pub fn checkouts_enabled(&self) -> bool {
		self.config.checkouts
	}

	/// Whether the server creates checkout pointers, which refer to files on this server's disk that other servers cannot read.
	#[must_use]
	pub fn checkout_pointers_enabled(&self) -> bool {
		self.checkouts_enabled() && !self.config.advanced.multi_server
	}

	#[must_use]
	pub fn store_path(&self) -> PathBuf {
		self.path.join("store")
	}

	#[must_use]
	pub fn checkout_path(&self) -> PathBuf {
		if self.components.vfs.mounted() {
			self.path.join("checkouts")
		} else {
			self.store_path()
		}
	}

	#[must_use]
	fn library_path(&self) -> PathBuf {
		let library = self
			.library
			.lock()
			.unwrap()
			.get_or_insert_with(|| Arc::new(Temp::new(self)))
			.clone();
		library.path().to_owned()
	}

	#[must_use]
	pub fn temp_path(&self) -> PathBuf {
		self.path.join("tmp")
	}

	/// Wait until no process has the file open for writing, so that it can be executed. A child process holds copies of the server's file descriptors from when it forks until it executes its program, and Linux refuses to execute a file that any process has open for writing. The wait ends with a warning after one second, or at once if the filesystem cannot report if a process has the file open for writing.
	pub fn wait_for_file_writers_sync(&self, path: &Path) {
		self.wait_for_file_writers_with_open_sync(path, || std::fs::File::open(path));
	}

	/// Wait until no process has a file open for writing, opening the file for reading with a function.
	pub fn wait_for_file_writers_with_open_sync(
		&self,
		path: &Path,
		open: impl Fn() -> std::io::Result<std::fs::File>,
	) {
		const TIMEOUT: Duration = Duration::from_secs(1);
		static FAILED: Once = Once::new();
		static TIMED_OUT: Once = Once::new();
		let start = Instant::now();
		let mut duration = Duration::from_micros(100);
		loop {
			// Return if no process has the file open for writing, or if the filesystem cannot report it.
			match open().and_then(|file| tangram_util::fs::has_writers_with_file_sync(&file)) {
				Ok(false) => return,
				Ok(true) => (),
				Err(error) => {
					FAILED.call_once(|| {
						tracing::warn!(?error, path = %path.display(), "failed to determine if a file is open for writing");
					});
					return;
				},
			}

			// Return if the time has run out.
			if start.elapsed() > TIMEOUT {
				TIMED_OUT.call_once(|| {
					tracing::warn!(path = %path.display(), "a file is still open for writing");
				});
				return;
			}

			// Wait for the process to close the file.
			futures::executor::block_on(crate::checkpoint!(self, "file.writers"));
			std::thread::sleep(duration);
			duration = (duration * 2).min(Duration::from_millis(10));
		}
	}
}

impl AuthenticationSecrets {
	/// Get the secret with the given ID that verifies token strings, which is either the signing secret or one of the previous secrets.
	#[must_use]
	pub fn verification_secret(&self, id: u64) -> Option<&tg::authentication::Secret> {
		self.secret
			.as_ref()
			.filter(|secret| secret.id == id)
			.or_else(|| self.previous_secrets.get(&id))
	}
}

impl From<Owned> for Shared {
	fn from(value: Owned) -> Self {
		Self(Arc::new(value))
	}
}

impl Deref for Shared {
	type Target = Owned;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl Drop for Guard {
	fn drop(&mut self) {
		self.server.components.sync.abort();
		self.server.components.process.abort();
		self.server.components.sandbox.abort();
		self.server.components.checkin.abort();
		self.server.components.checkout.abort();
		self.server.library.lock().unwrap().take();
		self.server.components.runner.abort();
		self.server.components.authentication.abort();
		self.server.components.object.abort();
		self.server.components.list.abort();
		self.server.components.vfs.abort();
		self.server.components.watch.abort();
		self.server.components.indexer.abort();
		self.server.components.scheduler.abort();
	}
}

impl Deref for Server {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

async fn load_authentication_secrets(
	config: Option<&config::AuthenticationSecrets>,
	path: &Path,
) -> tg::Result<AuthenticationSecrets> {
	// Load the signing secret.
	let secret = match config.and_then(|config| config.secret.as_ref()) {
		Some(config) => {
			let bytes = match &config.path {
				Some(path) => tokio::fs::read(path).await.map_err(
					|error| tg::error!(!error, path = %path.display(), "failed to read the signing secret"),
				)?,
				None => load_or_create_authentication_secret(config, path).await?,
			};
			let secret =
				tg::authentication::Secret::from_slice(config.id, config.algorithm, &bytes)?;
			Some(secret)
		},
		None => None,
	};

	// Load the previous secrets.
	let mut previous_secrets = BTreeMap::new();
	let configs = config.map_or(&[][..], |config| &config.previous_secrets);
	for config in configs {
		let bytes = tokio::fs::read(&config.path).await.map_err(
			|error| tg::error!(!error, path = %config.path.display(), "failed to read the previous secret"),
		)?;
		let previous_secret =
			tg::authentication::Secret::from_slice(config.id, config.algorithm, &bytes)?;
		let duplicate = secret.as_ref().is_some_and(|secret| secret.id == config.id);
		if duplicate
			|| previous_secrets
				.insert(config.id, previous_secret)
				.is_some()
		{
			return Err(tg::error!(id = %config.id, "duplicate secret"));
		}
	}

	let secrets = AuthenticationSecrets {
		previous_secrets,
		secret,
	};
	Ok(secrets)
}

async fn load_or_create_authentication_secret(
	config: &config::AuthenticationSecret,
	path: &Path,
) -> tg::Result<Vec<u8>> {
	// Reuse the signing secret for the lifetime of the server directory.
	match tokio::fs::read(path).await {
		Ok(bytes) => return Ok(bytes),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
		Err(error) => {
			return Err(
				tg::error!(!error, path = %path.display(), "failed to read the signing secret"),
			);
		},
	}

	// Publish a complete secret while the server holds the directory lock.
	let secret = tg::authentication::Secret::generate(config.id, config.algorithm);
	let directory = path.parent().unwrap();
	let temp_path = directory.join("tmp").join(uuid::Uuid::now_v7().to_string());
	let mut file = tokio::fs::OpenOptions::new()
		.write(true)
		.create_new(true)
		.mode(0o600)
		.open(&temp_path)
		.await
		.map_err(|error| {
			tg::error!(!error, "failed to create the temporary signing secret file")
		})?;
	let _temp_guard = std::mem::DropGuard::new((), |()| {
		std::fs::remove_file(&temp_path).ok();
	});
	file.write_all(&secret.bytes)
		.await
		.map_err(|error| tg::error!(!error, "failed to write the signing secret"))?;
	file.sync_all()
		.await
		.map_err(|error| tg::error!(!error, "failed to sync the signing secret"))?;
	tokio::fs::rename(&temp_path, path).await.map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to persist the signing secret"),
	)?;
	tokio::fs::File::open(directory)
		.await
		.map_err(|error| tg::error!(!error, "failed to open the signing secret directory"))?
		.sync_all()
		.await
		.map_err(|error| tg::error!(!error, "failed to sync the signing secret directory"))?;

	Ok(secret.bytes.to_vec())
}
