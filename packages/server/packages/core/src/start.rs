use {
	crate::{
		Components, Config, Guard, Owned, Server, State,
		context::{Context, Origin},
		database::Database,
		http::Listener,
		index::Index,
		load_authentication_secrets,
		messenger::Messenger,
	},
	dashmap::{DashMap, DashSet},
	futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered},
	std::{
		os::unix::fs::PermissionsExt as _,
		path::{Path, PathBuf},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_uri::Uri,
	tangram_util::fs::remove,
	tokio::io::AsyncWriteExt as _,
	tracing::Instrument as _,
};

struct Directory {
	lock: Mutex<Option<tokio::fs::File>>,
	original_path: PathBuf,
	path: PathBuf,
}

struct Tasks {
	authorization_cache: Option<Task<()>>,
	diagnostics: Task<()>,
	http: Option<Task<()>>,
}

impl Server {
	pub async fn start(
		#[cfg_attr(not(target_os = "linux"), expect(unused_mut))] mut config: Config,
		components: impl FnOnce(&crate::component::Arg<'_>) -> tg::Result<Components> + Send,
	) -> tg::Result<Owned> {
		// Validate the configuration.
		config.validate()?;

		// Prepare the directory.
		let directory = Self::start_directory(&config).await?;

		// Detect the default subordinate identity maps.
		#[cfg(target_os = "linux")]
		Self::start_id_maps(&mut config, &directory.path).await;

		// Create the server.
		let state = Self::start_state(config, directory, components)
			.boxed()
			.await?;
		let server = Self(Arc::new(state));
		let guard = Guard { server };

		// Initialize the server.
		guard.server.start_initialize().await?;

		// Spawn the tasks.
		let tasks = guard.server.start_tasks().await?;

		// Spawn the shutdown task.
		let task = guard.server.spawn_shutdown_task(tasks);

		let owned = Owned { guard, task };

		Ok(owned)
	}

	async fn start_directory(config: &Config) -> tg::Result<Directory> {
		// Get or create the directory.
		let directory = config.directory.clone().unwrap_or_else(|| {
			let id = uuid::Uuid::now_v7();
			std::env::temp_dir().join(format!("tangram-{id}"))
		});

		// Ensure the directory exists.
		tokio::fs::create_dir_all(&directory)
			.await
			.map_err(|error| tg::error!(!error, "failed to create the directory"))?;
		let path = tokio::fs::canonicalize(&directory).await.map_err(
			|error| tg::error!(!error, path = %directory.display(), "failed to canonicalize directory path"),
		)?;

		// Take the lock, waiting briefly so that a command that holds it for an instant does not make the server fail to start.
		let lock_path = path.join("lock");
		let lock = tangram_util::lock::acquire(&lock_path)
			.await
			.map_err(|error| {
				if error.kind() == std::io::ErrorKind::WouldBlock {
					return tg::error!(
						directory = %path.display(),
						"another server is running or shutting down, or the directory is being cleaned"
					);
				}
				tg::error!(!error, "failed to lock the lock file")
			})?;
		let mut lock = tokio::fs::File::from_std(lock);

		// Clear the contents that a server that was killed left behind, so that they do not name the holder of the lock.
		lock.set_len(0)
			.await
			.map_err(|error| tg::error!(!error, "failed to truncate the lock file"))?;

		// Let members of the server's group read the lock file if the server's access is `group`.
		if config.access == tg::server::Access::Group {
			let permissions = std::fs::Permissions::from_mode(0o640);
			lock.set_permissions(permissions).await.map_err(|error| {
				tg::error!(!error, "failed to set permissions on the lock file")
			})?;
		}

		// Write the manager and the pid to the lock file in place, because the server holds its lock on this file.
		let pid = std::process::id();
		let contents = tg::server::Lock {
			manager: config.manager,
			pid,
		};
		let bytes = contents.serialize()?;
		lock.write_all(&bytes)
			.await
			.map_err(|error| tg::error!(!error, "failed to write the lock file"))?;
		let lock = Mutex::new(Some(lock));

		// Ensure the temp directory exists.
		let temp_path = path.join("tmp");
		tokio::fs::create_dir_all(&temp_path)
			.await
			.map_err(|error| tg::error!(!error, "failed to create the temp directory"))?;

		// Remove the temps that a previous run left in the background. Every temp that this run creates has a new name, so the listing never includes one.
		let mut temps = Vec::new();
		let mut entries = tokio::fs::read_dir(&temp_path)
			.await
			.map_err(|error| tg::error!(!error, "failed to read the temp directory"))?;
		while let Some(entry) = entries
			.next_entry()
			.await
			.map_err(|error| tg::error!(!error, "failed to read the temp directory"))?
		{
			temps.push(entry.path());
		}
		if !temps.is_empty() {
			tokio::spawn(async move {
				for path in temps {
					if let Err(error) = remove(&path).await
						&& error.kind() != std::io::ErrorKind::NotFound
					{
						tracing::warn!(%error, path = %path.display(), "failed to remove a previous temp");
					}
				}
			});
		}

		#[cfg(target_os = "linux")]
		if config.roles.contains(&crate::config::Role::Runner) {
			// Ensure the sandboxes directory exists, and validate the filesystem that holds the sandboxes' directories.
			let sandboxes_path = path.join("sandboxes");
			tokio::fs::create_dir_all(&sandboxes_path)
				.await
				.map_err(|error| tg::error!(!error, "failed to create the sandboxes directory"))?;
			let container = config.runner.backend.resources(&config.runner.resources);
			let options = tangram_sandbox::host::Options {
				harden: config.runner.backend.harden(),
				id_mapped_mounts: matches!(container.ids, tangram_sandbox::Ids::Mapped(_)),
			};
			tangram_sandbox::host::validate(&sandboxes_path, &options).map_err(|error| {
				tg::error!(
					!error,
					"the host does not satisfy the container prerequisites"
				)
			})?;
			if options.harden {
				tracing::info!(
					cpu = ?config.scheduler.defaults.cpu,
					filesystem_inodes = ?container.max_filesystem_inodes,
					filesystem_size = ?container.max_filesystem_size,
					harden = true,
					ids = ?container.ids,
					max_duration = ?container.max_duration,
					max_open_files = ?container.max_open_files,
					max_pids = ?container.max_pids,
					memory = ?config.scheduler.defaults.memory,
					seccomp = ?container.seccomp,
					"validated the hardened container isolation profile"
				);
			}
		}

		// Remove an existing socket file.
		let socket_path = path.join("socket");
		tokio::fs::remove_file(&socket_path).await.ok();

		let directory = Directory {
			lock,
			original_path: directory,
			path,
		};

		Ok(directory)
	}

	/// Map the default subordinate ranges into the sandboxes of a builtin runner that detects them, and map only the runner's identities if the host cannot.
	#[cfg(target_os = "linux")]
	async fn start_id_maps(config: &mut Config, path: &Path) {
		// Find the backend that detects its identities.
		let crate::config::RunnerBackend::Builtin(backend) = &mut config.runner.backend else {
			return;
		};
		if !matches!(backend.ids, crate::config::Ids::Detect) {
			return;
		}
		backend.ids = crate::config::Ids::Single;
		if !config.roles.contains(&crate::config::Role::Runner) {
			return;
		}

		// Find the ranges.
		let Some(ids) = tangram_sandbox::host::subordinate_ids() else {
			tracing::debug!("found no subordinate identity ranges for the sandboxes");
			return;
		};

		// Check that the runner can install the maps in the layout that its sandboxes use.
		let result = async {
			// SAFETY: These functions have no preconditions.
			let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
			let sandboxes_path = path.join("sandboxes");
			let resolved = match &ids {
				tangram_sandbox::Ids::Mapped(maps) => {
					let config_maps = crate::config::IdMaps::from(maps);
					config_maps.uid.validate_mapped(uid, "uid")?;
					config_maps.gid.validate_mapped(gid, "gid")?;
					tangram_sandbox::host::validate_mapped_ids(&sandboxes_path, maps).await?;
					crate::config::Ids::Mapped(config_maps)
				},
				tangram_sandbox::Ids::Rootless(maps) => {
					let config_maps = crate::config::IdMaps::from(maps);
					config_maps.uid.validate_rootless(uid, "uid")?;
					config_maps.gid.validate_rootless(gid, "gid")?;
					let tangram_path = tangram_util::env::current_exe().map_err(|error| {
						tg::error!(!error, "failed to get the tangram executable path")
					})?;
					tangram_sandbox::unshare::probe(&tangram_path, &sandboxes_path, maps).await?;
					crate::config::Ids::Rootless(config_maps)
				},
				tangram_sandbox::Ids::Single => crate::config::Ids::Single,
			};
			Ok::<_, tg::Error>(resolved)
		}
		.await;
		let resolved = match result {
			Ok(resolved) => resolved,
			Err(error) => {
				tracing::debug!(
					error = %error.trace(),
					"failed to map the subordinate identity ranges into the sandboxes"
				);
				return;
			},
		};

		// Use the maps.
		tracing::info!(
			?ids,
			"mapping the subordinate identity ranges into the sandboxes"
		);
		backend.ids = resolved;
	}

	async fn start_state(
		config: Config,
		directory: Directory,
		components: impl FnOnce(&crate::component::Arg<'_>) -> tg::Result<Components> + Send,
	) -> tg::Result<State> {
		let Directory {
			lock,
			original_path,
			path,
		} = directory;

		// Get the available parallelism.
		let parallelism =
			std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);

		// Create the checkpoints.
		let checkpoints = config
			.checkpoints
			.then(|| Arc::new(crate::checkpoint::State::new()));

		// Create the context.
		let context = Context::root();

		// Create the archive.
		let archive = config
			.archive
			.as_ref()
			.map(|config| match config {
				crate::config::Archive::S3(config) => crate::archive::Archive::new_s3(config),
			})
			.transpose()?;

		// Create the database.
		let database = Self::create_database(&config, &path, parallelism).await?;

		// Create the diagnostics.
		let diagnostics = Mutex::new(Vec::new());

		// Create the clock.
		let clock = crate::clock::Clock::new(config.clock.as_ref(), checkpoints.clone());

		// Create the index.
		let index = Self::create_index(&config, &original_path)?;

		// Create the library.
		let library = Mutex::new(None);

		// Create the messenger.
		let messenger = Self::create_messenger(&config).await?;
		let notifications = crate::notification::Notifications::new(messenger.clone());

		// Create the regions.
		let regions = DashMap::default();

		// Get the path that runs tangram, and the path of the file that holds its code, which differ when a Tangram wrapper runs tangram.
		let tangram_path = tangram_util::env::current_exe()
			.map_err(|error| tg::error!(!error, "failed to get the tangram executable path"))?;
		let tangram_image_path = tangram_util::env::current_image()
			.map_err(|error| tg::error!(!error, "failed to get the tangram image path"))?;

		// Create the cache.
		let cache = Self::create_cache(&config, &path).await?;

		// Create the temp paths.
		let temps = DashSet::default();

		// Create the shutdown channel.
		let (shutdown, _) = tokio::sync::watch::channel(None);

		// Get the version.
		let version = config
			.version
			.clone()
			.unwrap_or_else(|| env!("CARGO_PKG_VERSION").to_owned());

		// Load or create the authentication secrets.
		let authentication_secrets = load_authentication_secrets(
			Some(&config.authentication.tokens.secrets),
			&path.join("authentication.key"),
		)
		.await?;

		// Create the components.
		let arg = crate::component::Arg {
			checkpoints: checkpoints.as_ref(),
			config: &config,
			messenger: &messenger,
			path: &path,
			tangram_image_path: &tangram_image_path,
			tangram_path: &tangram_path,
		};
		let components = components(&arg)
			.map_err(|error| tg::error!(!error, "failed to create the components"))?;

		// Create the state.
		let state = State {
			archive,
			authentication_secrets,
			cache,
			checkpoints,
			clock,
			components,
			config,
			context,
			database,
			diagnostics,
			index,
			library,
			lock,
			messenger,
			notifications,
			path,
			regions,
			requests: tangram_futures::task::Stopper::new(),
			shutdown,
			tangram_image_path,
			tangram_path,
			temps,
			version,
		};

		Ok(state)
	}

	async fn create_database(
		config: &Config,
		path: &Path,
		parallelism: usize,
	) -> tg::Result<Database> {
		let database = match &config.database {
			crate::config::Database::Postgres(options) => {
				#[cfg(not(feature = "postgres"))]
				{
					let _ = (options, parallelism);
					return Err(tg::error!(
						"this version of tangram was not compiled with postgres support"
					));
				}
				#[cfg(feature = "postgres")]
				{
					let options = tangram_database_postgres::DatabaseOptions {
						read: tangram_database_postgres::PoolOptions {
							max: options.read.pool.max.unwrap_or(parallelism),
							min: options.read.pool.min.unwrap_or(0),
							time_to_live: options.read.pool.time_to_live,
							url: options.read.url.clone(),
						},
						retry: options.retry.clone().into(),
						write: tangram_database_postgres::PoolOptions {
							max: options.write.pool.max.unwrap_or(parallelism),
							min: options.write.pool.min.unwrap_or(0),
							time_to_live: options.write.pool.time_to_live,
							url: options.write.url.clone(),
						},
					};
					let database = tangram_database_postgres::Database::new(options)
						.await
						.map_err(|error| tg::error!(!error, "failed to create the database"))?;
					Database::Postgres(database)
				}
			},
			crate::config::Database::Sqlite(config) => {
				#[cfg(not(feature = "sqlite"))]
				{
					let _ = (config, path, parallelism);
					return Err(tg::error!(
						"this version of tangram was not compiled with sqlite support"
					));
				}
				#[cfg(feature = "sqlite")]
				{
					let initialize = Arc::new(crate::database::sqlite::initialize);
					let options = tangram_database_sqlite::DatabaseOptions {
						initialize,
						max: config.pool.max.unwrap_or(parallelism),
						min: config.pool.min.unwrap_or(0),
						path: path.join(&config.path),
						retry: config.retry.clone().into(),
						time_to_live: config.pool.time_to_live,
					};
					let database = tangram_database_sqlite::Database::new(options)
						.await
						.map_err(|error| tg::error!(!error, "failed to create the database"))?;
					Database::Sqlite(database)
				}
			},
			crate::config::Database::Turso(config) => {
				#[cfg(not(feature = "turso"))]
				{
					let _ = (config, path, parallelism);
					return Err(tg::error!(
						"this version of tangram was not compiled with turso support"
					));
				}
				#[cfg(feature = "turso")]
				{
					let busy_timeout = config.busy_timeout;
					let initialize: tangram_database_turso::Initialize =
						Arc::new(move |connection| {
							Box::pin(crate::database::turso::initialize(connection, busy_timeout))
						});
					let options = tangram_database_turso::DatabaseOptions {
						initialize,
						max: config.pool.max.unwrap_or(parallelism),
						min: config.pool.min.unwrap_or(0),
						path: path.join(&config.path),
						retry: config.retry.clone().into(),
						time_to_live: config.pool.time_to_live,
					};
					let database = tangram_database_turso::Database::new(options)
						.await
						.map_err(|error| tg::error!(!error, "failed to create the database"))?;
					Database::Turso(database)
				}
			},
		};

		Ok(database)
	}

	fn create_index(config: &Config, directory: &Path) -> tg::Result<Index> {
		let index = match &config.index {
			crate::config::Index::Fdb(options) => {
				#[cfg(not(feature = "foundationdb"))]
				{
					let _ = options;
					return Err(tg::error!(
						"this version of tangram was not compiled with foundationdb support"
					));
				}
				#[cfg(feature = "foundationdb")]
				{
					let verification = tangram_index_fdb::VerificationConfig {
						concurrency: options.verification.concurrency,
					};
					let options = tangram_index_fdb::Options {
						cleaning_partition_total: options.cleaning_partition_total,
						cluster: options.cluster.clone(),
						fragment_size: options.fragment_size,
						instance: options.instance.clone(),
						max_process_depth: config
							.roles
							.contains(&crate::config::Role::Indexer)
							.then_some(config.indexer.updates.max_process_depth)
							.flatten(),
						object_permission_time_to_touch: config.object.permission_time_to_touch,
						permissions_partition_total: options.permissions_partition_total,
						process_permission_time_to_touch: config.process.permission_time_to_touch,
						read_batch_size: options.read.batch_size,
						read_concurrency: options.read.concurrency,
						read_queue_size: options.read.queue_size,
						storage_and_metadata_partition_total: options
							.storage_and_metadata_partition_total,
						storage_relation_batch_size: options.storage_relation_batch_size,
						transaction_size_limit: options.transaction_size_limit,
						usage_aggregation_partition_total: options
							.usage_aggregation_partition_total,
						usage_propagation_partition_total: options
							.usage_propagation_partition_total,
						verification,
						write_concurrency: options.write.concurrency,
						write_queue_size: options.write.queue_size,
						write_batches: tangram_index::write::Batches {
							default: options.write.default,
							priority: options.write.priority,
						},
					};
					Index::new_fdb(&options)
						.map_err(|error| tg::error!(!error, "failed to create the index"))?
				}
			},
			crate::config::Index::Lmdb(options) => {
				#[cfg(not(feature = "lmdb"))]
				{
					let _ = (options, directory);
					return Err(tg::error!(
						"this version of tangram was not compiled with lmdb support"
					));
				}
				#[cfg(feature = "lmdb")]
				{
					let path = directory.join(&options.path);
					let config = tangram_index_lmdb::Config {
						map_size: options.map_size,
						max_process_depth: config
							.roles
							.contains(&crate::config::Role::Indexer)
							.then_some(config.indexer.updates.max_process_depth)
							.flatten(),
						max_readers: options.max_readers,
						object_permission_time_to_touch: config.object.permission_time_to_touch,
						path,
						posix_sem_prefix: options.posix_sem_prefix.clone(),
						process_data_fragment_size: options.process_data_fragment_size,
						process_permission_time_to_touch: config.process.permission_time_to_touch,
						read_channel_capacity: options.read_channel_capacity,
						read_request_batch_size: options.read_request_batch_size,
						read_transaction_concurrency: options.read_transaction_concurrency,
						write_batches: tangram_index::write::Batches {
							default: options.write.default,
							priority: options.write.priority,
						},
						usage_aggregation_partition_total: options
							.usage_aggregation_partition_total,
						write_channel_capacity: options.write.channel_capacity,
					};
					Index::new_lmdb(&config)
						.map_err(|error| tg::error!(!error, "failed to create the index"))?
				}
			},
		};

		Ok(index)
	}

	async fn create_messenger(config: &Config) -> tg::Result<Messenger> {
		let instance = config.instance.clone();
		let region = config.region.clone();
		let messenger = match &config.messenger {
			crate::config::Messenger::Memory(memory) => {
				let config = tangram_messenger_memory::Config {
					subscription_capacity: memory.subscription_capacity,
				};
				Messenger::memory(&config, instance, region)
			},
			crate::config::Messenger::Nats(nats) => {
				#[cfg(not(feature = "nats"))]
				{
					let _ = nats;
					return Err(tg::error!(
						"this version of tangram was not compiled with nats support"
					));
				}
				#[cfg(feature = "nats")]
				{
					let listeners = crate::messenger::Listeners::default();
					let mut options = async_nats::ConnectOptions::new().event_callback({
						let listeners = listeners.clone();
						move |event| {
							let listeners = listeners.clone();
							async move {
								// Name the event, logging errors.
								let event = match event {
									async_nats::Event::ClientError(error) => {
										tracing::error!(%error, "the messenger client failed; disabling authentication caching");
										"client_error"
									},
									async_nats::Event::Closed => "closed",
									async_nats::Event::Connected => "connected",
									async_nats::Event::Disconnected => "disconnected",
									async_nats::Event::Draining => "draining",
									async_nats::Event::LameDuckMode => return,
									async_nats::Event::ServerError(error) => {
										tracing::error!(%error, "the messenger server failed; disabling authentication caching");
										"server_error"
									},
									async_nats::Event::SlowConsumer(_) => "slow_consumer",
								};

								// Notify the listeners.
								listeners.notify(event).await;
							}
						}
					});
					if let (Some(username), Some(password)) = (&nats.username, &nats.password) {
						options = options.user_and_password(username.clone(), password.clone());
					}
					if let Some(ref credentials) = nats.credentials {
						options = options
							.credentials_file(credentials)
							.await
							.map_err(|error| {
								tg::error!(!error, "failed to load the NATS credentials")
							})?;
					}
					let client = options
						.connect(nats.url.to_string())
						.await
						.map_err(|error| tg::error!(!error, "failed to create the NATS client"))?;
					Messenger::nats(client, listeners, instance, region)
				}
			},
		};

		Ok(messenger)
	}

	async fn create_cache(config: &Config, path: &Path) -> tg::Result<crate::cache::Cache> {
		let cache = match &config.cache {
			crate::config::Cache::Fjall(fjall) => {
				#[cfg(not(feature = "fjall"))]
				{
					let _ = (fjall, path);
					return Err(tg::error!(
						"this version of tangram was not compiled with fjall support"
					));
				}
				#[cfg(feature = "fjall")]
				{
					crate::cache::Cache::new_fjall(path, fjall)
						.map_err(|error| tg::error!(!error, "failed to create the cache"))?
				}
			},
			crate::config::Cache::Lmdb(lmdb) => {
				#[cfg(not(feature = "lmdb"))]
				{
					let _ = (lmdb, path);
					return Err(tg::error!(
						"this version of tangram was not compiled with lmdb support"
					));
				}
				#[cfg(feature = "lmdb")]
				{
					crate::cache::Cache::new_lmdb(path, lmdb)
						.map_err(|error| tg::error!(!error, "failed to create the cache"))?
				}
			},
			crate::config::Cache::Memory(_) => crate::cache::Cache::new_memory(),
			crate::config::Cache::Rocksdb(rocksdb) => {
				#[cfg(not(feature = "rocksdb"))]
				{
					let _ = (rocksdb, path);
					return Err(tg::error!(
						"this version of tangram was not compiled with rocksdb support"
					));
				}
				#[cfg(feature = "rocksdb")]
				{
					crate::cache::Cache::new_rocksdb(path, rocksdb)
						.map_err(|error| tg::error!(!error, "failed to create the cache"))?
				}
			},
			crate::config::Cache::Scylla(scylla) => {
				#[cfg(not(feature = "scylla"))]
				{
					let _ = scylla;
					return Err(tg::error!(
						"this version of tangram was not compiled with scylla support"
					));
				}
				#[cfg(feature = "scylla")]
				{
					crate::cache::Cache::new_scylla(scylla)
						.await
						.map_err(|error| tg::error!(!error, "failed to create the cache"))?
				}
			},
		};

		Ok(cache)
	}

	async fn start_initialize(&self) -> tg::Result<()> {
		// Migrate the directory before using its databases.
		self.migrate().await?;

		// Start the usage component.
		self.components
			.usage
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the usage component"))?;

		// Start the sandbox component.
		self.components
			.sandbox
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the sandbox component"))?;

		// Start the remote component.
		self.components
			.remote
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the remote component"))?;

		// Start the VFS component.
		self.components
			.vfs
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the VFS"))?;

		Ok(())
	}

	async fn start_tasks(&self) -> tg::Result<Tasks> {
		// Start the indexer component, which returns once the indexer accepts requests.
		self.components
			.indexer
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the indexer"))?;

		// Start checkout after the indexer because the VFS mount probe lists named nodes.
		self.components
			.checkout
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the checkout component"))?;

		// Start the scheduler component after the indexer, which it uses.
		self.components
			.scheduler
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the scheduler"))?;

		// Start the authentication component.
		self.components
			.authentication
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the authentication component"))?;

		// Start the shared permission writer before accepting requests.
		let authorization_cache = self.components.verify.start_cache(self);

		// Spawn the HTTP task.
		let http = self.spawn_http_task().await?;

		// Spawn the diagnostics task.
		let diagnostics = self.spawn_diagnostics_task();

		// Start the runner component.
		self.components
			.runner
			.start(self)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the runner"))?;

		let tasks = Tasks {
			authorization_cache,
			diagnostics,
			http,
		};

		Ok(tasks)
	}

	async fn spawn_http_task(&self) -> tg::Result<Option<Task<()>>> {
		// Get the listeners.
		let http_listeners = if self.config.roles.contains(&crate::config::Role::Api) {
			let config = &self.config.http;
			let mut listeners = if config.listeners.is_empty() {
				let path = self.path.join("socket");
				let path = path.to_str().unwrap();
				let url = Uri::builder()
					.scheme("http+unix")
					.authority(path)
					.path("")
					.build()
					.unwrap();
				vec![crate::config::HttpListener { url, tls: None }]
			} else {
				config.listeners.clone()
			};

			// Add the socket shared with the macOS extension.
			let group_socket = self
				.config
				.vfs
				.clone()
				.unwrap_or_default()
				.resolved_app_group_socket();
			if let Some(path) = group_socket {
				let url = Uri::builder()
					.scheme("http+unix")
					.authority(path.to_str().unwrap())
					.path("")
					.build()
					.unwrap();
				listeners.push(crate::config::HttpListener { url, tls: None });
			}

			listeners
		} else {
			Vec::new()
		};
		// Spawn the task.
		let http_task = if http_listeners.is_empty() {
			None
		} else {
			let http_server = self.clone();
			let mut listeners = Vec::with_capacity(http_listeners.len());
			let mut streams = Vec::new();
			for listener_config in &http_listeners {
				#[cfg(not(feature = "tls"))]
				if matches!(listener_config.url.scheme(), Some("https"))
					|| listener_config.tls.is_some()
				{
					return Err(tg::error!(
						url = %listener_config.url,
						"tls is not enabled"
					));
				}
				if matches!(listener_config.url.scheme(), Some("http+stdio")) {
					let stream = Self::connect(&listener_config.url).await.map_err(|error| {
						tg::error!(
							!error,
							url = %listener_config.url,
							"failed to connect to the http url"
						)
					})?;
					tracing::info!("serving on {}", listener_config.url);
					streams.push(stream);
				} else {
					let listener = Self::listen(&listener_config.url).await.map_err(|error| {
						tg::error!(
							!error,
							url = %listener_config.url,
							"failed to listen on the http url"
						)
					})?;
					if self.config.access == tg::server::Access::Group
						&& let Listener::Unix {
							guard: Some(guard), ..
						} = &listener
						&& guard.path() == self.path.join("socket")
					{
						let permissions = std::fs::Permissions::from_mode(0o660);
						tokio::fs::set_permissions(guard.path(), permissions)
							.await
							.map_err(|error| {
								tg::error!(!error, "failed to set permissions on the server socket")
							})?;
					}
					tracing::info!("listening on {}", listener_config.url);
					listeners.push((listener, listener_config.clone(), Origin::Host));
				}
			}
			Some(Task::spawn(move |stopper| {
				let server = http_server.clone();
				async move {
					let tasks = FuturesUnordered::new();
					for (listener, listener_config, origin) in listeners {
						let server = server.clone();
						let stopper = stopper.clone();
						tasks.push(
							async move {
								server
									.serve(listener, listener_config, origin, stopper)
									.await;
							}
							.boxed(),
						);
					}
					for stream in streams {
						let server = server.clone();
						let stopper = stopper.clone();
						tasks.push(
							async move {
								server.serve_stream(stream, Origin::Host, stopper).await;
							}
							.boxed(),
						);
					}
					tasks.collect::<Vec<_>>().await;
				}
			}))
		};

		Ok(http_task)
	}

	fn spawn_diagnostics_task(&self) -> Task<()> {
		let server = self.clone();
		Task::spawn(|_| async move {
			let result = server.diagnostics_task().await;
			if let Err(error) = result {
				tracing::error!(error = %error.trace());
			}
		})
	}

	fn spawn_shutdown_task(&self, tasks: Tasks) -> tangram_futures::task::Shared<()> {
		let server = self.clone();
		tangram_futures::task::Shared::spawn(|stop| async move {
			stop.wait().await;
			server
				.shutdown_task(tasks)
				.instrument(tracing::debug_span!("shutdown"))
				.await;
		})
	}

	async fn shutdown_task(&self, tasks: Tasks) {
		let Tasks {
			authorization_cache,
			diagnostics: diagnostics_task,
			http: mut http_task,
		} = tasks;

		tracing::trace!("started");

		// Stop the runner task while the indexer continues accepting its writes.
		self.components.runner.stop_runner_task();

		// Keep the checkpoint API available to tests until the components have stopped.
		if self.checkpoints.is_none()
			&& let Some(task) = http_task.take()
		{
			Self::stop_http_task(task).await;
		}
		crate::checkpoint!(self, "server.shutdown").await;

		// Stop the runner component.
		self.components.runner.stop(self).await;

		// Stop the authentication component.
		self.components.authentication.stop(self).await;

		// Stop the VFS component.
		self.components.vfs.stop(self).await;

		// Abort the diagnostics task.
		diagnostics_task.abort();

		// Stop the watch component.
		self.components.watch.stop(self).await;

		// Stop the checkin component.
		self.components.checkin.stop(self).await;

		// Stop the checkout component.
		self.components.checkout.stop(self).await;

		// Stop the object component.
		self.components.object.stop(self).await;

		// Stop the list component.
		self.components.list.stop(self).await;

		// Stop the sync component.
		self.components.sync.stop(self).await;

		// Stop the process component.
		self.components.process.stop(self).await;

		// Stop the sandbox component.
		self.components.sandbox.stop(self).await;

		// Stop the scheduler component before the indexer, which it uses.
		self.components.scheduler.stop(self).await;

		// Stop the indexer component, which processes the entries that it accepted.
		self.components.indexer.stop(self).await;

		// Drain the permission writes after stopping their producers.
		if let Some(task) = authorization_cache {
			self.components.verify.close_cache();
			if let Err(error) = task.wait().await {
				tracing::error!(?error, "the permission writer panicked");
			}
		}

		// Remove the temp paths.
		self.temps
			.iter()
			.map(|entry| remove(entry.key().clone()).map(|_| ()))
			.collect::<FuturesUnordered<_>>()
			.collect::<()>()
			.await;
		tracing::trace!("temps");

		// Close any remaining checkpoint connections before releasing the directory.
		if let Some(task) = http_task {
			Self::stop_http_task(task).await;
		}

		// Unlock.
		let lock = self.lock.lock().unwrap().take();
		if let Some(lock) = lock {
			lock.set_len(0).await.ok();
			tracing::trace!("released lock file");
		}

		tracing::trace!("finished");
	}

	async fn stop_http_task(task: Task<()>) {
		task.stop();
		if let Err(error) = task.wait().await
			&& !error.is_cancelled()
		{
			tracing::error!(?error, "the http task panicked");
		}
		tracing::trace!("http task");
	}
}
