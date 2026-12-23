use super::{
	Arc, AtomicBool, Error, Features, HashMap, Io, IoUring, Mutex, Options, OwnedFd, Owner,
	Passthrough, PassthroughBackings, Path, Provider, RequestLimits, Result, Server, State,
	WorkerEvent,
	connection::{Connection, MountControl},
	fusermount3,
	read_write::ReadWriteStartupContext,
	ring::{RingConfig, RingStartupContext},
};

type SqpollRing = IoUring<io_uring::squeue::Entry128>;

pub(super) struct Mount {
	pub(super) connection_id: Option<u64>,
	fd: Arc<OwnedFd>,
	pub(super) owner: Option<Owner>,
	pub(super) ready: Option<Arc<MountControl>>,
}

struct StartupConfig {
	limits: RequestLimits,
	options: Options,
	ring_config: Option<RingConfig>,
}

struct Transport {
	dispatcher: Option<tokio::task::JoinHandle<()>>,
	threads: Vec<std::thread::JoinHandle<()>>,
}

impl<P> Server<P>
where
	P: Provider + Send + Sync + 'static,
{
	pub async fn start(
		provider: P,
		path: &Path,
		options: Options,
		recvfd: OwnedFd,
	) -> Result<Self> {
		// Validate the options.
		options.validate()?;

		// Receive the mounted FUSE descriptor.
		let mount = Self::receive_mount(recvfd).await?;
		let connection_id = mount.connection_id;

		let result = Self::start_inner(provider, path, options, mount, None).await;

		// Unmount if we encounter an error. A sandbox's mount lives in its mount namespace and cannot be unmounted from the host.
		if result.is_err() && connection_id.is_none() {
			Self::unmount(path).await.ok();
		}

		result
	}

	async fn receive_mount(recvfd: OwnedFd) -> Result<Mount> {
		let (result, recvfd) = tokio::task::spawn_blocking(move || (Self::mount(&recvfd), recvfd))
			.await
			.map_err(Error::other)?;
		let (fd, external) =
			result.inspect_err(|error| tracing::error!(%error, "failed to mount"))?;
		let connection_id = external.map(|(connection_id, _)| connection_id);
		let owner = external.map(|(_, owner)| owner);
		let ready = connection_id
			.is_some()
			.then(|| Arc::new(MountControl::new(recvfd)));
		let mount = Mount {
			connection_id,
			fd,
			owner,
			ready,
		};
		Ok(mount)
	}

	pub async fn reattach(
		provider: P,
		path: &Path,
		options: Options,
		state: super::Detached,
		fd: OwnedFd,
		buffers: OwnedFd,
	) -> Result<Self> {
		let mount = Mount {
			connection_id: Some(state.connection_id),
			fd: Arc::new(fd),
			owner: Some(state.owner),
			ready: None,
		};
		Self::start_inner(provider, path, options, mount, Some((state, buffers))).await
	}

	async fn start_inner(
		provider: P,
		path: &Path,
		options: Options,
		mount: Mount,
		restore: Option<(super::Detached, OwnedFd)>,
	) -> Result<Self> {
		// Identify an external connection, which requires an in-namespace remount for a fallback.
		let external_mount = mount.connection_id.is_some();
		let auto_unmount = !external_mount;
		let owner = mount.owner;

		// Prepare the FUSE connection.
		let supports_no_opendir = provider.supports_no_opendir();
		let mut config = Self::startup_config(options, external_mount)?;
		let id = mount.connection_id;
		let mut backings = PassthroughBackings::default();
		let mut saved = None;
		let restoring = restore.is_some();
		let (mut connection, mut sqpoll_ring) = if let Some((state, buffers)) = restore {
			if config.ring_config.is_none()
				|| config.limits.payload_size != state.payload
				|| options.passthrough == Passthrough::Required && !state.features.passthrough
			{
				return Err(Error::other("incompatible FUSE configuration"));
			}
			backings = state.backings;
			saved = Some((state.address, buffers, state.requests));
			let connection = Connection {
				abort: Self::open_connection_abort(state.connection_id)?,
				fd: mount.fd,
				features: state.features,
				ready: None,
			};
			(connection, None)
		} else {
			Self::prepare_connection(path, supports_no_opendir, &mut config, mount).await?
		};
		let handoff = if let Some(id) = id
			&& connection.features.over_io_uring
		{
			Some(super::detach::Handoff::new(
				id,
				connection.fd.clone(),
				config.ring_config.unwrap(),
				saved,
			)?)
		} else {
			None
		};

		// Create the server state.
		let server = Self(Arc::new(State {
			active_requests: Mutex::new(HashMap::new()),
			auto_unmount,
			handoff,
			no_opendir_support: connection.features.no_opendir_support,
			options: config.options,
			owner,
			passthrough_backings: Mutex::new(backings),
			passthrough_enabled: connection.features.passthrough,
			passthrough_permission_warning_emitted: AtomicBool::new(false),
			passthrough_required: config.options.passthrough == Passthrough::Required,
			pending_response_resources: Mutex::new(HashMap::new()),
			provider,
			task: Mutex::new(None),
		}));

		// Start the negotiated transport.
		let runtime = tokio::runtime::Handle::current();
		let (event_sender, mut event_receiver) = tokio::sync::mpsc::unbounded_channel();
		let transport = if connection.features.over_io_uring {
			let ring_config = config
				.ring_config
				.ok_or_else(|| Error::other("missing the io_uring transport configuration"))?;
			let context = RingStartupContext {
				abort: connection.abort.as_ref(),
				event_receiver: &mut event_receiver,
				event_sender: event_sender.clone(),
				fd: connection.fd.clone(),
				path,
				ready: connection.ready.clone(),
				ring_config,
				runtime: runtime.clone(),
				sqpoll_wq_fd: sqpoll_ring.as_ref().map(std::os::fd::AsRawFd::as_raw_fd),
			};
			match server.start_ring_transport(context).await {
				Err(failure) if !restoring && config.options.io == Io::Auto => {
					if let Some(handoff) = &server.handoff {
						handoff
							.disabled
							.store(true, std::sync::atomic::Ordering::Release);
					}

					// Reconnect with ReadWrite after the io_uring startup failure.
					if !failure.disconnected {
						return Err(Error::other(format!(
							"failed to stop the io_uring transport after startup failed: {}",
							failure.error,
						)));
					}
					tracing::warn!(
						error = %failure.error,
						"failed to start the FUSE io_uring transport; falling back to ReadWrite",
					);
					drop(sqpoll_ring.take());
					let ready = connection.ready.clone();
					drop(connection);
					config.options.io = Io::ReadWrite;
					config.limits =
						Self::request_limits(rustix::param::page_size(), config.options.max_write)?;
					let mount = match ready {
						None => Self::remount(path, config.options.allow_other).await?,
						Some(ready) => Self::remount_external(ready).await?,
					};
					connection = Self::connect(
						path,
						config.options,
						config.limits,
						supports_no_opendir,
						mount.fd,
						mount.connection_id,
						mount.ready,
					)
					.await?;
					server.validate_fallback_features(connection.features)?;
					let context = ReadWriteStartupContext {
						connection: &connection,
						event_receiver: &mut event_receiver,
						event_sender: event_sender.clone(),
						limits: config.limits,
						path,
						ready: connection.ready.clone(),
					};
					let (threads, dispatcher) = server.start_read_write_transport(context).await?;
					Transport {
						dispatcher: Some(dispatcher),
						threads,
					}
				},
				Err(failure) => return Err(failure.error),
				Ok(threads) => Transport {
					dispatcher: None,
					threads,
				},
			}
		} else {
			let context = ReadWriteStartupContext {
				connection: &connection,
				event_receiver: &mut event_receiver,
				event_sender: event_sender.clone(),
				limits: config.limits,
				path,
				ready: connection.ready.clone(),
			};
			let (threads, dispatcher) = server.start_read_write_transport(context).await?;
			Transport {
				dispatcher: Some(dispatcher),
				threads,
			}
		};
		drop(event_sender);

		// Define the transport shutdown sequence.
		let path = path.to_owned();
		let shutdown_server = server.clone();
		let shutdown =
			async move {
				let Transport {
					dispatcher,
					mut threads,
				} = transport;
				if shutdown_server.handoff.as_ref().is_some_and(|handoff| {
					handoff.stopped.load(std::sync::atomic::Ordering::Acquire)
				}) {
					Self::join_transport_threads(&mut threads, true);
					return;
				}
				shutdown_server.cancel_async_requests();
				let disconnected = shutdown_server
					.disconnect_transport(connection.abort.as_ref(), &path)
					.await;
				Self::join_transport_threads(&mut threads, disconnected);
				if let Some(dispatcher) = dispatcher {
					if !disconnected {
						dispatcher.abort();
					}
					dispatcher.await.ok();
				}
				if disconnected {
					shutdown_server.rollback_all_response_resources(connection.fd.as_ref());
				}
				drop(connection);
				drop(sqpoll_ring);
			};

		// Start the transport supervisor.
		let task = tangram_futures::task::Shared::spawn(|stop| async move {
			tokio::select! {
				() = stop.wait() => {},
				event = event_receiver.recv() => {
					if let Some(WorkerEvent::Failed { error, worker }) = event {
						tracing::error!(%error, %worker, "a FUSE transport worker failed");
					}
				},
			}
			shutdown.await;
		});
		server.task.lock().unwrap().replace(task);

		Ok(server)
	}

	fn startup_config(mut options: Options, external_mount: bool) -> Result<StartupConfig> {
		// Configure the requested transport.
		let page_size = rustix::param::page_size();
		let ring_config = if options.io == Io::ReadWrite {
			None
		} else {
			match Self::ring_config(page_size, external_mount, &options) {
				Err(error) if options.io == Io::Auto => {
					tracing::warn!(
						%error,
						"failed to configure the FUSE io_uring transport; falling back to ReadWrite",
					);
					options.io = Io::ReadWrite;
					None
				},
				Err(error) => return Err(error),
				Ok(config) => Some(config),
			}
		};

		// Select the request limits.
		let limits = match ring_config {
			None => Self::request_limits(page_size, options.max_write)?,
			Some(config) => config.limits,
		};

		Ok(StartupConfig {
			limits,
			options,
			ring_config,
		})
	}

	async fn prepare_connection(
		path: &Path,
		supports_no_opendir: bool,
		config: &mut StartupConfig,
		mut mount: Mount,
	) -> Result<(Connection, Option<SqpollRing>)> {
		loop {
			let connection = Self::connect(
				path,
				config.options,
				config.limits,
				supports_no_opendir,
				mount.fd.clone(),
				mount.connection_id,
				mount.ready.clone(),
			)
			.await?;
			if !connection.features.over_io_uring || !config.options.sqpoll {
				return Ok((connection, None));
			}

			match Self::build_sqpoll_ring(&config.options) {
				Err(error) if config.options.io == Io::Auto => {
					tracing::warn!(
						%error,
						"failed to build the FUSE io_uring SQPOLL ring; falling back to the ReadWrite transport",
					);
					drop(connection);
					config.options.io = Io::ReadWrite;
					config.ring_config = None;
					config.limits =
						Self::request_limits(rustix::param::page_size(), config.options.max_write)?;
					mount = match mount.ready.clone() {
						None => Self::remount(path, config.options.allow_other).await?,
						Some(ready) => Self::remount_external(ready).await?,
					};
				},
				Err(error) => return Err(error),
				Ok(ring) => return Ok((connection, Some(ring))),
			}
		}
	}

	fn build_sqpoll_ring(options: &Options) -> Result<SqpollRing> {
		let idle = u32::try_from(options.sqpoll_idle.as_millis()).unwrap_or(u32::MAX);
		let mut builder = IoUring::<io_uring::squeue::Entry128>::builder();
		builder.setup_sqpoll(idle).setup_no_sqarray();
		builder
			.build(options.sqpoll_entries)
			.map_err(|error| Error::other(format!("failed to build an SQPOLL ring: {error}")))
	}

	async fn remount(path: &Path, allow_other: bool) -> Result<Mount> {
		Self::unmount(path).await.ok();
		let recvfd = fusermount3(path, allow_other)?;
		let mount = Self::receive_mount(recvfd).await?;
		Ok(mount)
	}

	pub(super) async fn remount_external(ready: Arc<MountControl>) -> Result<Mount> {
		let receiver = ready.lock_receiver().await;
		ready
			.send(super::EXTERNAL_MOUNT_REMOUNT)
			.map_err(|error| Error::other(format!("failed to request a FUSE remount: {error}")))?;

		let ready_for_mount = ready.clone();
		let result = tokio::task::spawn_blocking(move || {
			let _receiver = receiver;
			Self::mount(ready_for_mount.fd())
		})
		.await
		.map_err(Error::other)?;
		let (fd, external) =
			result.inspect_err(|error| tracing::error!(%error, "failed to remount"))?;
		let connection_id = external.map(|(connection_id, _)| connection_id);
		let owner = external.map(|(_, owner)| owner);
		let mount = Mount {
			connection_id,
			fd,
			owner,
			ready: Some(ready),
		};

		Ok(mount)
	}

	fn validate_fallback_features(&self, features: Features) -> Result<()> {
		if features.no_opendir_support != self.no_opendir_support
			|| features.passthrough != self.passthrough_enabled
		{
			return Err(Error::other(
				"the ReadWrite fallback negotiated different FUSE features",
			));
		}

		Ok(())
	}
}
