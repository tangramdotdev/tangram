use {super::Config, std::path::Path, tangram_client::prelude::*};

impl Config {
	/// Validate the configuration.
	pub fn validate(&self) -> tg::Result<()> {
		self.validate_general()?;
		self.validate_paths()?;
		self.validate_sizes()?;
		self.validate_sandbox()?;
		self.validate_pagination()?;
		self.validate_backends()?;
		self.validate_durability()?;
		self.validate_index()?;
		self.validate_indexer()?;
		self.validate_scheduler()?;
		self.validate_queues()?;
		self.validate_object_cache()?;
		self.validate_object_put()?;
		self.validate_sync()?;
		self.validate_wakeup_intervals()?;
		self.validate_runner()?;
		self.validate_regions()?;
		self.validate_retries()?;
		self.validate_usage()?;
		self.validate_verification()?;

		Ok(())
	}

	fn validate_general(&self) -> tg::Result<()> {
		// Validate the configuration.
		self.http
			.http2
			.validate()
			.map_err(|source| tg::error!(!source, "invalid HTTP/2 configuration"))?;
		self.process.attach.service.validate().map_err(|source| {
			tg::error!(!source, "invalid process attach service configuration")
		})?;
		self.process.control_service.validate().map_err(|source| {
			tg::error!(!source, "invalid process control service configuration")
		})?;
		self.sandbox.control_service.validate().map_err(|source| {
			tg::error!(!source, "invalid sandbox control service configuration")
		})?;
		self.sync
			.service
			.validate()
			.map_err(|source| tg::error!(!source, "invalid sync service configuration"))?;
		if self.authentication.cache.capacity != 0
			&& self.authentication.cache.time_to_live.is_zero()
		{
			return Err(tg::error!(
				"the authentication cache ttl must be greater than zero"
			));
		}
		self.process
			.stdio
			.relay
			.validate()
			.map_err(|source| tg::error!(!source, "invalid stdio relay configuration"))?;
		if (self.sync.permission_time_to_live / 2).is_zero() {
			return Err(tg::error!(
				"the sync permission ttl must be greater than zero"
			));
		}
		self.process
			.control
			.validate()
			.map_err(|source| tg::error!(!source, "invalid process control configuration"))?;
		let attach = &self.process.attach;
		if attach.max_operations == 0 || attach.max_pending_messages == 0 {
			return Err(tg::error!(
				"the process attach max operations and max pending messages must be greater than zero"
			));
		}
		let log_batch = &self.process.stdio.log_batch;
		if log_batch.channel_capacity == 0 || log_batch.max_chunks == 0 || log_batch.max_size == 0 {
			return Err(tg::error!(
				"the process stdio log batch channel capacity, max chunks, and max size must be greater than zero"
			));
		}
		if self.process.stdio.open_timeout.is_zero() {
			return Err(tg::error!(
				"the process stdio open timeout must be greater than zero"
			));
		}
		if self.runner.stdio.buffer_chunks == 0 || self.runner.stdio.buffer_size == 0 {
			return Err(tg::error!(
				"the runner stdio buffer chunks and size must be greater than zero"
			));
		}
		if self.sync.max_frame_size == 0 {
			return Err(tg::error!(
				"the sync max frame size must be greater than zero"
			));
		}
		for (name, duration) in [
			("version check interval", self.version_check.interval),
			("control request timeout", self.control.request_timeout),
			("HTTP request timeout", self.http.request_timeout),
			(
				"indexer billing cleanup poll interval",
				self.indexer.billing_cleanup.poll_interval,
			),
			(
				"indexer updates poll interval",
				self.indexer.updates.poll_interval,
			),
			("progress interval", self.progress.interval),
			(
				"runner progress log interval",
				self.runner.progress.log_interval,
			),
			(
				"runner progress update interval",
				self.runner.progress.update_interval,
			),
			(
				"sync metadata poll interval",
				self.sync.metadata_poll_interval,
			),
			("sync progress interval", self.sync.progress_interval),
		] {
			if duration.is_zero() {
				return Err(tg::error!("the {name} must be greater than zero"));
			}
		}
		if self.http.max_arg_length == 0 {
			return Err(tg::error!(
				"the HTTP max arg length must be greater than zero"
			));
		}
		for listener in &self.http.listeners {
			if listener.url.scheme() == Some("https") && listener.tls.is_none() {
				return Err(tg::error!(
					url = %listener.url,
					"missing tls configuration for https listener"
				));
			}
			if listener.tls.is_some() && listener.url.scheme() != Some("https") {
				return Err(tg::error!(
					url = %listener.url,
					"tls configuration requires an https listener"
				));
			}
		}
		if let super::Messenger::Memory(memory) = &self.messenger
			&& memory.subscription_capacity == 0
		{
			return Err(tg::error!(
				"the memory messenger subscription capacity must be greater than zero"
			));
		}
		if let Some(billing) = &self.billing
			&& billing.stripe.webhook_tolerance.is_zero()
		{
			return Err(tg::error!(
				"the Stripe webhook tolerance must be greater than zero"
			));
		}

		Ok(())
	}

	fn validate_paths(&self) -> tg::Result<()> {
		// Get the paths that are not relative to the server directory.
		let mut paths: Vec<(&str, &Path)> = Vec::new();
		let secrets = &self.authentication.tokens.secrets;
		if let Some(secret) = &secrets.secret
			&& let Some(path) = &secret.path
		{
			paths.push(("authentication secret", path));
		}
		for secret in &secrets.previous_secrets {
			paths.push(("previous authentication secret", &secret.path));
		}
		for listener in &self.http.listeners {
			if let Some(tls) = &listener.tls {
				paths.push(("TLS certificate", &tls.certificate));
				paths.push(("TLS key", &tls.key));
			}
			if listener.url.scheme() == Some("http+unix")
				&& let Some(path) = listener.url.host()
			{
				paths.push(("HTTP listener socket", Path::new(path)));
			}
		}
		if let super::Index::Fdb(index) = &self.index {
			paths.push(("FoundationDB cluster", &index.cluster));
		}
		if let super::Messenger::Nats(nats) = &self.messenger
			&& let Some(path) = &nats.credentials
		{
			paths.push(("NATS credentials", path));
		}
		if let super::RunnerBackend::CloudHypervisor(backend) = &self.runner.backend {
			if !backend.kernel_path.as_os_str().is_empty() {
				paths.push(("cloud-hypervisor kernel", &backend.kernel_path));
			}
			if let Some(path) = &backend.snapshot {
				paths.push(("cloud-hypervisor snapshot", path));
			}
		}

		// Validate that the paths are absolute.
		for (name, path) in paths {
			if !path.is_absolute() {
				return Err(tg::error!(
					path = %path.display(),
					"the {name} path must be absolute"
				));
			}
		}

		// Validate that the sandbox executable is absolute or a name to find in the PATH.
		let executable = match &self.runner.backend {
			super::RunnerBackend::Bubblewrap(backend) => Some(&backend.path),
			super::RunnerBackend::Builtin(_) | super::RunnerBackend::Seatbelt => None,
			super::RunnerBackend::CloudHypervisor(backend) => {
				backend.cloud_hypervisor_path.as_ref()
			},
			super::RunnerBackend::Gvisor(backend) => Some(&backend.path),
		};
		if let Some(path) = executable
			&& !path.is_absolute()
			&& path.components().count() > 1
		{
			return Err(tg::error!(
				path = %path.display(),
				"the sandbox executable path must be absolute or a name"
			));
		}

		Ok(())
	}

	fn validate_sizes(&self) -> tg::Result<()> {
		// Validate the channel capacities, batch sizes, concurrencies, and page sizes.
		let vfs = self.vfs.clone().unwrap_or_default();
		let watch = self.watch.clone().unwrap_or_default();
		let sizes = [
			(
				"checkin solve prefetch concurrency",
				self.checkin.solve.prefetch_concurrency,
			),
			(
				"indexer request channel capacity",
				self.indexer.request.channel_capacity,
			),
			(
				"indexer archive queue capacity",
				self.indexer.archive_queue.capacity,
			),
			(
				"indexer archive queue channel capacity",
				self.indexer.archive_queue.channel_capacity,
			),
			(
				"indexer index queue capacity",
				self.indexer.index_queue.default.capacity,
			),
			(
				"indexer priority queue capacity",
				self.indexer.index_queue.priority.capacity,
			),
			(
				"indexer index queue channel capacity",
				self.indexer.index_queue.default.channel_capacity,
			),
			(
				"indexer priority queue channel capacity",
				self.indexer.index_queue.priority.channel_capacity,
			),
			(
				"process attach high priority channel capacity",
				self.process.attach.high_priority_channel_capacity,
			),
			(
				"process attach low priority channel capacity",
				self.process.attach.low_priority_channel_capacity,
			),
			(
				"process attach spawn channel capacity",
				self.process.attach.spawn_channel_capacity,
			),
			(
				"process control channel capacity",
				self.process.control_channel_capacity,
			),
			(
				"process local control channel capacity",
				self.process.local_control_channel_capacity,
			),
			(
				"process spawn authorization batch size",
				self.process.spawn.authorization_batch_size,
			),
			(
				"process sync channel capacity",
				self.process.sync_channel_capacity,
			),
			("node index batch size", self.node.index_batch_size),
			(
				"runner control channel capacity",
				self.runner.control_channel_capacity,
			),
			(
				"runner log channel capacity",
				self.runner.log.channel_capacity,
			),
			(
				"runner process control channel capacity",
				self.runner.process_control_channel_capacity,
			),
			(
				"runner progress channel capacity",
				self.runner.progress.channel_capacity,
			),
			(
				"runner sandbox channel capacity",
				self.runner.sandbox_channel_capacity,
			),
			(
				"sandbox control channel capacity",
				self.sandbox.control_channel_capacity,
			),
			("sync channel capacity", self.sync.channel_capacity),
			("sync get channel capacity", self.sync.get.channel_capacity),
			(
				"sync get checkout batch size",
				self.sync.get.checkout.batch_size,
			),
			(
				"sync get checkout channel capacity",
				self.sync.get.checkout.channel_capacity,
			),
			(
				"sync get checkout max read handles",
				self.sync.get.checkout.max_read_handles,
			),
			(
				"sync get checkout max write handles",
				self.sync.get.checkout.max_write_handles,
			),
			(
				"sync get queue checkout batch size",
				self.sync.get.queue.checkout_batch_size,
			),
			(
				"sync message channel capacity",
				self.sync.message_channel_capacity,
			),
			(
				"sync push channel capacity",
				self.sync.push_channel_capacity,
			),
			("sync put channel capacity", self.sync.put.channel_capacity),
			(
				"vfs directory snapshot cache capacity",
				vfs.directory_snapshot_cache_capacity,
			),
			(
				"vfs directory snapshot read entry limit",
				vfs.directory_snapshot_read_entry_limit,
			),
			("watch channel capacity", watch.channel_capacity),
		];
		for (name, size) in sizes {
			if size == 0 {
				return Err(tg::error!("the {name} must be greater than zero"));
			}
		}
		let sizes = [
			(
				"indexer archive queue read batch size",
				self.indexer.archive_queue.read_batch_size,
			),
			(
				"indexer index queue read batch size",
				self.indexer.index_queue.default.read_batch_size,
			),
			(
				"indexer priority queue read batch size",
				self.indexer.index_queue.priority.read_batch_size,
			),
			(
				"process default children page size",
				self.process.children.default_page_size,
			),
			(
				"process default log read size",
				self.process.log.default_read_size,
			),
			("read default size", self.read.default_size),
			(
				"sandbox default processes page size",
				self.sandbox.processes.default_page_size,
			),
		];
		for (name, size) in sizes {
			if size == 0 {
				return Err(tg::error!("the {name} must be greater than zero"));
			}
		}

		Ok(())
	}

	fn validate_sandbox(&self) -> tg::Result<()> {
		let vfs = self.vfs.clone().unwrap_or_default();
		// Validate the sandbox and VFS configuration.
		self.sandbox
			.http2
			.validate()
			.map_err(|source| tg::error!(!source, "invalid sandbox HTTP/2 configuration"))?;
		let sandbox = &self.sandbox;
		let sizes = [
			("sandbox build attempts", sandbox.build_attempts),
			(
				"vfs fuse io_uring completion batch size",
				vfs.fuse.io_uring.completion_batch_size,
			),
			(
				"vfs fuse io_uring max retired slots per worker",
				vfs.fuse.io_uring.max_retired_slots_per_worker,
			),
			(
				"vfs fuse io_uring max slots per queue",
				vfs.fuse.io_uring.max_slots_per_queue,
			),
			(
				"vfs fuse io_uring max worker count",
				vfs.fuse.io_uring.max_worker_count,
			),
			(
				"vfs fuse io_uring payload memory budget",
				vfs.fuse.io_uring.payload_memory_budget,
			),
			("vfs fuse max write", vfs.fuse.max_write),
			(
				"vfs fuse read write async concurrency",
				vfs.fuse.read_write.async_concurrency,
			),
			(
				"vfs fuse read write async queue depth",
				vfs.fuse.read_write.async_queue_depth,
			),
			(
				"vfs fuse read write max reader count",
				vfs.fuse.read_write.max_reader_count,
			),
			(
				"vfs fuse sqpoll entries",
				usize::try_from(vfs.fuse.sqpoll_entries).unwrap_or(usize::MAX),
			),
			("vfs nfs max array length", vfs.nfs.max_array_length),
			(
				"vfs nfs max compound operations",
				vfs.nfs.max_compound_operations,
			),
			("vfs nfs max connections", vfs.nfs.max_connections),
			(
				"vfs nfs max global in flight requests",
				vfs.nfs.max_global_in_flight_requests,
			),
			(
				"vfs nfs max in flight requests per connection",
				vfs.nfs.max_in_flight_requests_per_connection,
			),
			("vfs nfs max name length", vfs.nfs.max_name_length),
			(
				"vfs nfs max pending responses",
				vfs.nfs.max_pending_responses,
			),
			(
				"vfs nfs max read size",
				usize::try_from(vfs.nfs.max_read_size).unwrap_or(usize::MAX),
			),
			("vfs nfs max record size", vfs.nfs.max_record_size),
			("vfs nfs readdir concurrency", vfs.nfs.readdir_concurrency),
		];
		for (name, size) in sizes {
			if size == 0 {
				return Err(tg::error!("the {name} must be greater than zero"));
			}
		}
		if vfs.nfs.max_record_size > 0x7fff_ffff {
			return Err(tg::error!(
				"the vfs nfs max record size must not exceed 2147483647 bytes"
			));
		}
		let mut durations = vec![
			(
				"sandbox cgroup cleanup interval",
				sandbox.cgroup.cleanup_interval,
			),
			(
				"sandbox cgroup cleanup timeout",
				sandbox.cgroup.cleanup_timeout,
			),
			("sandbox connect timeout", sandbox.connect_timeout),
			(
				"sandbox network startup timeout",
				sandbox.network.startup_timeout,
			),
			("sandbox request timeout", sandbox.request_timeout),
			("sandbox shutdown timeout", sandbox.shutdown_timeout),
			(
				"vfs fuse io_uring startup timeout",
				vfs.fuse.io_uring.startup_timeout,
			),
			("vfs fuse mount ready timeout", vfs.fuse.mount_ready_timeout),
			(
				"vfs nfs lease reaper interval",
				vfs.nfs.lease_reaper_interval,
			),
			("vfs nfs lease time", vfs.nfs.lease_time),
		];
		if let super::RunnerBackend::CloudHypervisor(vm) = &self.runner.backend {
			durations.extend([
				(
					"sandbox vm network interface timeout",
					vm.network_interface_timeout,
				),
				("sandbox vm ready timeout", vm.ready_timeout),
				(
					"sandbox vm serial connect interval",
					vm.serial_connect_interval,
				),
				(
					"sandbox vm serial connect timeout",
					vm.serial_connect_timeout,
				),
			]);
		}
		for (name, duration) in durations {
			if duration.is_zero() {
				return Err(tg::error!("the {name} must be greater than zero"));
			}
		}

		Ok(())
	}

	fn validate_pagination(&self) -> tg::Result<()> {
		let pagination = &self.pagination;
		if pagination.default_limit == 0 || pagination.default_limit > pagination.max_limit {
			return Err(tg::error!(
				"the pagination default limit must be between 1 and the pagination max limit"
			));
		}

		Ok(())
	}

	fn validate_backends(&self) -> tg::Result<()> {
		// Require shared backends for every role in a multi-server instance.
		if self.multi_server {
			if !matches!(self.database, super::Database::Postgres(_)) {
				return Err(tg::error!("multi-server mode requires a postgres database"));
			}
			if !matches!(self.index, super::Index::Fdb(_)) {
				return Err(tg::error!("multi-server mode requires an FDB index"));
			}
			if !matches!(self.cache, super::Cache::Scylla(_)) {
				return Err(tg::error!("multi-server mode requires a scylla cache"));
			}
			if !matches!(self.messenger, super::Messenger::Nats(_)) {
				return Err(tg::error!("multi-server mode requires a NATS messenger"));
			}
		}

		// Physical checkouts and the VFS both need synchronous cache reads.
		if self.checkout.enabled && matches!(self.cache, super::Cache::Scylla(_)) {
			return Err(tg::error!(
				"checkouts must be disabled with the scylla cache"
			));
		}
		if self.vfs.is_some() && !self.checkout.enabled {
			return Err(tg::error!("the VFS requires checkouts to be enabled"));
		}

		if self.archive.is_some() && !matches!(&self.cache, super::Cache::Scylla(_)) {
			return Err(tg::error!("an archive requires the scylla cache"));
		}

		Ok(())
	}

	fn validate_durability(&self) -> tg::Result<()> {
		// Require durability for each role that shares state across servers.
		if self.multi_server {
			if self.roles.contains(&super::Role::Indexer) && !self.indexer.archive_queue.durable {
				return Err(tg::error!(
					"the indexer archive queue must be durable in multi-server mode"
				));
			}
			if self.roles.contains(&super::Role::Indexer)
				&& (!self.indexer.index_queue.default.durable
					|| !self.indexer.index_queue.priority.durable)
			{
				return Err(tg::error!(
					"both index queues must be durable in multi-server mode"
				));
			}
			if self.roles.contains(&super::Role::Scheduler) && !self.scheduler.durable {
				return Err(tg::error!(
					"the scheduler must be durable in multi-server mode"
				));
			}
			return Ok(());
		}

		// Every durable queue must survive a server restart.
		if matches!(self.cache, super::Cache::Memory(_))
			&& (self.indexer.archive_queue.durable
				|| self.indexer.index_queue.default.durable
				|| self.indexer.index_queue.priority.durable)
		{
			return Err(tg::error!(
				"durable indexer queues require a persistent cache"
			));
		}

		// Require a durable priority queue for a durable scheduler on a single server, because the scheduler recovers from the index writes that the queue makes durable.
		if self.scheduler.durable && !self.indexer.index_queue.priority.durable {
			return Err(tg::error!(
				"a durable scheduler requires a durable priority index queue"
			));
		}

		Ok(())
	}

	fn validate_index(&self) -> tg::Result<()> {
		let (default, priority) = match &self.index {
			super::Index::Fdb(index) => (index.write.default, index.write.priority),
			super::Index::Lmdb(index) => (index.write.default, index.write.priority),
		};
		for (name, batch) in [("default", default), ("priority", priority)] {
			if batch.batch_size == Some(0) {
				return Err(tg::error!(
					"index.write.{name}.batch_size must be greater than zero"
				));
			}
			if batch.batch_bytes == Some(0) {
				return Err(tg::error!(
					"index.write.{name}.batch_bytes must be greater than zero"
				));
			}
		}

		// Validate that the FDB index transaction size limit is within FoundationDB's bounds and exceeds the size at which a write task stops taking writes.
		let super::Index::Fdb(index) = &self.index else {
			return Ok(());
		};
		let Some(transaction_size_limit) = index.transaction_size_limit else {
			return Ok(());
		};
		if !(32..=10_000_000).contains(&transaction_size_limit) {
			return Err(tg::error!(
				"the FDB index transaction size limit must be between 32 and 10,000,000 bytes"
			));
		}
		if [default, priority].iter().any(|batch| {
			batch
				.batch_bytes
				.is_none_or(|bytes| bytes >= transaction_size_limit)
		}) {
			return Err(tg::error!(
				"both FDB index write batch byte thresholds must be less than the transaction size limit"
			));
		}

		Ok(())
	}

	fn validate_indexer(&self) -> tg::Result<()> {
		if self.process.log.cache_partition_total == 0 {
			return Err(tg::error!(
				"the log cache partition total must be greater than zero"
			));
		}

		// Require the indexer role on a single server, because a single server's index writes are enqueued with its own indexer.
		if !self.multi_server && !self.roles.contains(&super::Role::Indexer) {
			return Err(tg::error!(
				"the indexer role is required when multi-server mode is disabled"
			));
		}

		// Validate the indexer configuration.
		if self.roles.contains(&super::Role::Indexer) {
			let indexer = &self.indexer;
			if self.multi_server && indexer.id.is_none() {
				return Err(tg::error!(
					"the indexer ID is required in multi-server mode"
				));
			}
			if indexer.cleaning.enabled {
				if indexer.cleaning.batch_size == 0 {
					return Err(tg::error!(
						"the indexer cleaning batch size must be greater than zero"
					));
				}
				if indexer.cleaning.concurrency == 0 {
					return Err(tg::error!(
						"the indexer cleaning concurrency must be greater than zero"
					));
				}
				if indexer.cleaning.poll_interval.is_zero() {
					return Err(tg::error!(
						"the indexer cleaning poll interval must be greater than zero"
					));
				}
				if let Some(capacity) = &indexer.cleaning.capacity {
					validate_capacity_threshold(capacity, "indexer cleaning")?;
				}
			}
			let log_cache = &indexer.log_cache;
			if log_cache.enabled
				&& (log_cache.batch_size == 0
					|| log_cache.concurrency == 0
					|| log_cache.poll_interval.is_zero())
			{
				return Err(tg::error!(
					"the log cache batch size, concurrency, and poll interval must be greater than zero"
				));
			}

			for (name, update) in [
				("permission", &indexer.updates.permissions),
				(
					"storage and metadata",
					&indexer.updates.storage_and_metadata,
				),
				("usage aggregation", &indexer.updates.usage_aggregation),
				("usage propagation", &indexer.updates.usage_propagation),
			] {
				if update.batch_size == 0 {
					return Err(tg::error!(
						"the indexer {name} update batch size must be greater than zero"
					));
				}
				if update.concurrency == 0 {
					return Err(tg::error!(
						"the indexer {name} update concurrency must be greater than zero"
					));
				}
			}
			let partitions = match &self.index {
				super::Index::Fdb(index) => [
					(
						"cleaning",
						&indexer.cleaning.partitions,
						index.cleaning_partition_total,
					),
					(
						"permission update",
						&indexer.updates.permissions.partitions,
						index.permissions_partition_total,
					),
					(
						"storage and metadata update",
						&indexer.updates.storage_and_metadata.partitions,
						index.storage_and_metadata_partition_total,
					),
					(
						"usage aggregation update",
						&indexer.updates.usage_aggregation.partitions,
						index.usage_aggregation_partition_total,
					),
					(
						"usage propagation update",
						&indexer.updates.usage_propagation.partitions,
						index.usage_propagation_partition_total,
					),
				],
				super::Index::Lmdb(index) => [
					("cleaning", &indexer.cleaning.partitions, 1),
					(
						"permission update",
						&indexer.updates.permissions.partitions,
						1,
					),
					(
						"storage and metadata update",
						&indexer.updates.storage_and_metadata.partitions,
						1,
					),
					(
						"usage aggregation update",
						&indexer.updates.usage_aggregation.partitions,
						index.usage_aggregation_partition_total,
					),
					(
						"usage propagation update",
						&indexer.updates.usage_propagation.partitions,
						1,
					),
				],
			};

			// Bound the object cache partitions only when there is an object cache.
			let object_cache_partition_total = self
				.object
				.cache
				.as_ref()
				.map_or(u64::MAX, |cache| cache.partition_total);
			let partitions = partitions.into_iter().chain([
				(
					"log cache",
					&indexer.log_cache.partitions,
					self.process.log.cache_partition_total,
				),
				(
					"object cache",
					&indexer.object_cache.partitions,
					object_cache_partition_total,
				),
			]);
			for (name, partitions, total) in partitions {
				if partitions.end < partitions.start {
					return Err(tg::error!(
						"the indexer {name} partition end must not be less than the partition start"
					));
				}
				if partitions.end > total {
					return Err(tg::error!(
						"the indexer {name} partition range exceeds the partition total"
					));
				}
			}

			if indexer.request.wait_batch_size == 0 {
				return Err(tg::error!(
					"the index wait batch size must be greater than zero"
				));
			}
			if indexer.request.concurrency == 0 || indexer.request.wait_concurrency == 0 {
				return Err(tg::error!(
					"the indexer request concurrency must be greater than zero"
				));
			}
			if indexer.archive_queue.concurrency == 0
				|| indexer.index_queue.default.concurrency == 0
				|| indexer.index_queue.priority.concurrency == 0
			{
				return Err(tg::error!(
					"the indexer queue concurrency must be greater than zero"
				));
			}
			if indexer.enqueue.request_size == 0 {
				return Err(tg::error!(
					"the indexer enqueue request size must be greater than zero"
				));
			}
		}

		// Validate the indexer configuration.
		if self.indexer.capture.enqueue_batch_size == 0 {
			return Err(tg::error!(
				"indexer.capture.enqueue_batch_size must be greater than zero"
			));
		}
		if self.indexer.request.wait_batch_size == 0 {
			return Err(tg::error!(
				"the index wait batch size must be greater than zero"
			));
		}
		if self.indexer.request.wait_concurrency == 0 {
			return Err(tg::error!(
				"the index wait concurrency must be greater than zero"
			));
		}
		if self.indexer.request.poll_interval.is_zero() {
			return Err(tg::error!(
				"the indexer request poll interval must be greater than zero"
			));
		}
		if self.indexer.cache.poll_interval.is_zero() {
			return Err(tg::error!(
				"the indexer cache poll interval must be greater than zero"
			));
		}
		if self.indexer.request.response_time_to_live.is_zero() {
			return Err(tg::error!(
				"the indexer response ttl must be greater than zero"
			));
		}
		if self.indexer.request.timeout.is_zero() {
			return Err(tg::error!(
				"the indexer request timeout must be greater than zero"
			));
		}

		Ok(())
	}

	fn validate_scheduler(&self) -> tg::Result<()> {
		if self.scheduler.request.channel_capacity == 0 || self.scheduler.request.concurrency == 0 {
			return Err(tg::error!(
				"the scheduler request channel capacity and concurrency must be greater than zero"
			));
		}
		if self.scheduler.cache.poll_interval.is_zero() {
			return Err(tg::error!(
				"the scheduler cache poll interval must be greater than zero"
			));
		}
		if self.scheduler.request.timeout.is_zero() {
			return Err(tg::error!(
				"the scheduler request timeout must be greater than zero"
			));
		}
		if self.scheduler.request.response_time_to_live.is_zero() {
			return Err(tg::error!(
				"the scheduler request response ttl must be greater than zero"
			));
		}

		if self.roles.contains(&super::Role::Scheduler) {
			let scheduler = &self.scheduler;
			if self.multi_server && scheduler.id.is_none() {
				return Err(tg::error!(
					"the scheduler ID is required in multi-server mode"
				));
			}
			if scheduler.queue_capacity == 0 {
				return Err(tg::error!(
					"the scheduler queue capacity must be greater than zero"
				));
			}
			if scheduler
				.defaults
				.cpu
				.max
				.is_some_and(|max| max.millis() == 0)
			{
				return Err(tg::error!(
					"the default sandbox CPU must be greater than zero"
				));
			}
			if scheduler.defaults.memory.max == Some(0) {
				return Err(tg::error!(
					"the default sandbox memory must be greater than zero"
				));
			}
			scheduler
				.defaults
				.cpu
				.threads()
				.map_err(|error| tg::error!(!error, "invalid default sandbox CPU bounds"))?;
			for resource in [scheduler.defaults.memory, scheduler.defaults.storage] {
				resource.validate().map_err(|error| {
					tg::error!(!error, "invalid default sandbox resource bounds")
				})?;
			}
			if scheduler.offers.max_pending == 0 {
				return Err(tg::error!(
					"the maximum number of scheduler offers must be greater than zero"
				));
			}
			if scheduler.offers.max_pending_per_runner == 0 {
				return Err(tg::error!(
					"the maximum number of scheduler offers per runner must be greater than zero"
				));
			}
		}

		Ok(())
	}

	fn validate_queues(&self) -> tg::Result<()> {
		// Validate the database index queue configuration.
		let queue = self.database.index_queue();
		if queue.batch_size == 0 {
			return Err(tg::error!(
				"the database index queue batch size must be greater than zero"
			));
		}
		if queue.wakeup_interval.is_zero() {
			return Err(tg::error!(
				"the database index queue wakeup interval must be greater than zero"
			));
		}

		// Validate the queue configuration.
		if self.indexer.queue_checkpoint_interval.is_zero() {
			return Err(tg::error!(
				"the queue checkpoint interval must be greater than zero"
			));
		}

		// Validate the archive queue configuration.
		let queue = &self.indexer.archive_queue;
		if queue.write_concurrency == 0 {
			return Err(tg::error!(
				"the indexer archive queue write concurrency must be greater than zero"
			));
		}
		if queue.sequence_reservation_size == 0 {
			return Err(tg::error!(
				"the indexer archive queue sequence reservation size must be greater than zero"
			));
		}

		// Validate the index queue configuration.
		for queue in [
			&self.indexer.index_queue.default,
			&self.indexer.index_queue.priority,
		] {
			if queue.write_concurrency == 0 {
				return Err(tg::error!(
					"the indexer index queue write concurrency must be greater than zero"
				));
			}
			if queue.sequence_reservation_size == 0 {
				return Err(tg::error!(
					"the indexer index queue sequence reservation size must be greater than zero"
				));
			}
		}

		Ok(())
	}

	fn validate_object_cache(&self) -> tg::Result<()> {
		// Validate the object cache configuration.
		if let Some(cache) = &self.object.cache {
			if cache.batch_size == 0 {
				return Err(tg::error!(
					"the object cache batch size must be greater than zero"
				));
			}
			validate_capacity_threshold(&cache.capacity, "object cache")?;
			if cache.partition_total == 0 {
				return Err(tg::error!(
					"the object cache partition total must be greater than zero"
				));
			}
			if cache.poll_interval.is_zero() {
				return Err(tg::error!(
					"the object cache poll interval must be greater than zero"
				));
			}
			match &self.cache {
				super::Cache::Fjall(_) | super::Cache::Lmdb(_) | super::Cache::Rocksdb(_) => {},
				super::Cache::Memory(_) => {
					return Err(tg::error!("the memory cache does not report capacity"));
				},
				super::Cache::Scylla(cache) => {
					let Some(capacity) = &cache.capacity else {
						return Err(tg::error!(
							"the Scylla cache capacity configuration is required for the object cache"
						));
					};
					match capacity {
						super::ScyllaCacheCapacity::Prometheus(capacity) => {
							if capacity.available_query.trim().is_empty() {
								return Err(tg::error!(
									"the Scylla cache capacity available query must not be empty"
								));
							}
							if capacity.total_query.trim().is_empty() {
								return Err(tg::error!(
									"the Scylla cache capacity total query must not be empty"
								));
							}
							if capacity.time_to_live.is_zero() {
								return Err(tg::error!(
									"the Scylla cache capacity ttl must be greater than zero"
								));
							}
						},
					}
				},
			}
		}

		Ok(())
	}

	fn validate_object_put(&self) -> tg::Result<()> {
		// Validate the object put configuration.
		if self.object.put.timeout.is_zero() {
			return Err(tg::error!(
				"the object put timeout must be greater than zero"
			));
		}

		Ok(())
	}

	fn validate_sync(&self) -> tg::Result<()> {
		// Validate the sync configuration.
		if self.sync.get.database.batch_size == 0 {
			return Err(tg::error!(
				"the sync get database batch size must be greater than zero"
			));
		}

		Ok(())
	}

	fn validate_wakeup_intervals(&self) -> tg::Result<()> {
		// Validate the process wakeup intervals.
		for (name, interval) in [
			("children", self.process.children.wakeup_interval),
			("status", self.process.status_wakeup_interval),
			("stdio", self.process.stdio.wakeup_interval),
		] {
			if interval.is_zero() {
				return Err(tg::error!(
					"the process {name} wakeup interval must be greater than zero"
				));
			}
		}

		// Validate the sandbox wakeup intervals.
		for (name, interval) in [
			("processes", self.sandbox.processes.wakeup_interval),
			("status", self.sandbox.status_wakeup_interval),
		] {
			if interval.is_zero() {
				return Err(tg::error!(
					"the sandbox {name} wakeup interval must be greater than zero"
				));
			}
		}

		Ok(())
	}

	fn validate_runner(&self) -> tg::Result<()> {
		if self.multi_server && self.roles.contains(&super::Role::Runner) {
			return Err(tg::error!("the runner role requires single-server mode"));
		}
		if self.roles.contains(&super::Role::Runner)
			&& let Some(name) = &self.runner.remote
			&& let Some(remote) = self
				.remotes
				.entries
				.as_ref()
				.and_then(|remotes| remotes.get(name))
			&& !remote.trusted
		{
			return Err(tg::error!(remote = %name, "the runner remote must be trusted"));
		}

		if self.runner.log.buffer_size < tg::process::stdio::MAX_CHUNK_SIZE {
			return Err(tg::error!(
				"the runner log buffer size must be at least the maximum stdio chunk size"
			));
		}
		if self.runner.push_concurrency == Some(0) {
			return Err(tg::error!(
				"the runner push concurrency must be greater than zero"
			));
		}

		let container = self.runner.backend.resources(&self.runner.resources);
		self.runner.resources.filesystem_project_ids.validate()?;
		if container.max_open_files == Some(0) {
			return Err(tg::error!(
				"the maximum number of container sandbox open files must be greater than zero"
			));
		}
		if container.max_duration == Some(std::time::Duration::ZERO) {
			return Err(tg::error!(
				"the maximum container sandbox duration must be greater than zero"
			));
		}
		if container.max_pids == Some(0) {
			return Err(tg::error!(
				"the maximum number of container sandbox pids must be greater than zero"
			));
		}
		if container.max_filesystem_inodes == Some(0) {
			return Err(tg::error!(
				"the maximum number of container sandbox filesystem inodes must be greater than zero"
			));
		}
		if container.max_filesystem_size == Some(0) {
			return Err(tg::error!(
				"the maximum container sandbox filesystem size must be greater than zero"
			));
		}
		if self.temp.preserve
			&& (container.max_filesystem_inodes.is_some()
				|| container.max_filesystem_size.is_some())
		{
			return Err(tg::error!(
				"container filesystem limits are incompatible with preserving temp directories"
			));
		}
		if let super::RunnerBackend::Builtin(backend) = &self.runner.backend {
			match &backend.ids {
				super::Ids::Detect | super::Ids::Rootless(_) | super::Ids::Single
					if backend.harden =>
				{
					return Err(tg::error!(
						"hardened builtin isolation requires subordinate identity maps"
					));
				},
				super::Ids::Mapped(maps) => {
					// SAFETY: These functions have no preconditions.
					let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
					maps.uid.validate_mapped(uid, "uid")?;
					maps.gid.validate_mapped(gid, "gid")?;
				},
				super::Ids::Rootless(maps) => {
					// SAFETY: These functions have no preconditions.
					let (uid, gid) = unsafe { (libc::getuid(), libc::getgid()) };
					maps.uid.validate_rootless(uid, "uid")?;
					maps.gid.validate_rootless(gid, "gid")?;
				},
				super::Ids::Detect | super::Ids::Single => {},
			}
		}

		// Validate the sampling interval and overcommit factors.
		if self.runner.memory_sampling_interval.is_zero() {
			return Err(tg::error!(
				"the memory sampling interval must be greater than zero"
			));
		}
		if [
			self.runner.overcommit.cpu,
			self.runner.overcommit.memory,
			self.runner.overcommit.storage,
		]
		.contains(&0)
		{
			return Err(tg::error!(
				"the resource overcommit factors must be greater than zero"
			));
		}

		Ok(())
	}

	fn validate_regions(&self) -> tg::Result<()> {
		// Validate the regions.
		if self.region.as_ref().is_some_and(String::is_empty) {
			return Err(tg::error!("the region must not be empty"));
		}
		if self.regions.primary.as_ref().is_some_and(String::is_empty) {
			return Err(tg::error!("the primary region must not be empty"));
		}
		if self
			.regions
			.entries
			.as_ref()
			.is_some_and(|regions| regions.iter().any(|region| region.name.is_empty()))
		{
			return Err(tg::error!("the region name must not be empty"));
		}
		if self
			.regions
			.entries
			.as_ref()
			.is_some_and(|regions| !regions.is_empty())
			&& self.regions.primary.is_none()
		{
			return Err(tg::error!(
				"the primary region must be configured when regions are configured"
			));
		}
		if let Some(primary_region) = &self.regions.primary {
			let primary_region_is_configured = self.region.as_ref() == Some(primary_region)
				|| self.regions.entries.as_ref().is_some_and(|regions| {
					regions.iter().any(|region| &region.name == primary_region)
				});
			if !primary_region_is_configured {
				return Err(tg::error!("the primary region is not configured"));
			}
		}

		Ok(())
	}

	fn validate_retries(&self) -> tg::Result<()> {
		if let Some(super::Archive::S3(s3)) = &self.archive {
			validate_retry(&s3.connect_retry, "S3 connection")?;
			validate_retry(&s3.request_retry, "S3 request")?;
		}
		validate_retry(&self.control.get_retry, "control get")?;
		validate_retry(&self.control.request_retry, "control request")?;
		validate_retry(&self.control.stream_retry, "control stream")?;
		match &self.database {
			super::Database::Postgres(database) => {
				validate_retry(&database.retry, "Postgres database")?;
			},
			super::Database::Sqlite(database) => {
				validate_retry(&database.retry, "SQLite database")?;
			},
			super::Database::Turso(database) => {
				validate_retry(&database.retry, "Turso database")?;
			},
		}
		validate_retry(&self.indexer.enqueue.retry, "indexer enqueue")?;
		validate_retry(&self.indexer.request.retry, "indexer request")?;
		validate_retry(&self.indexer.retry, "indexer")?;
		validate_retry(
			&self.indexer.archive_queue.write_retry,
			"indexer archive queue write",
		)?;
		validate_retry(&self.node.write_retry, "node write")?;
		validate_retry(
			&self.object.put.concurrent_cache_retry,
			"object put concurrent cache",
		)?;
		validate_retry(&self.process.stdio.open_retry, "process stdio open")?;
		validate_retry(&self.process.stdio.relay_retry, "process stdio relay")?;
		validate_client(&self.regions.client)?;
		validate_client(&self.remotes.client)?;
		if let Some(regions) = &self.regions.entries {
			for region in regions {
				validate_client(&region.client)?;
			}
		}
		validate_retry(&self.scheduler.offers.retry, "scheduler offer")?;
		validate_retry(&self.scheduler.request.retry, "scheduler request")?;

		Ok(())
	}

	fn validate_usage(&self) -> tg::Result<()> {
		self.usage.validate()?;

		Ok(())
	}

	fn validate_verification(&self) -> tg::Result<()> {
		if self.verification.permissions.max_ancestor_visits == 0 {
			return Err(tg::error!(
				"the maximum number of ancestor visits must be greater than zero"
			));
		}
		if self.verification.permissions.max_tag_read_attempts == 0 {
			return Err(tg::error!(
				"the maximum number of tag read attempts must be greater than zero"
			));
		}
		if self.permission_cache_enabled()
			&& !matches!(self.cache, super::Cache::Lmdb(_) | super::Cache::Scylla(_))
		{
			return Err(tg::error!(
				"the permission cache requires an LMDB or Scylla cache"
			));
		}
		let cache = &self.verification.permissions.cache;
		if cache.batch_size == 0 || cache.channel_capacity == 0 {
			return Err(tg::error!(
				"the permission cache batch size and channel capacity must be greater than zero"
			));
		}
		let searches = &self.verification.permissions.searches;
		for (kind, phases) in [("named", &searches.named), ("unnamed", &searches.unnamed)] {
			for (phase, limits) in [("initial", &phases.initial), ("final", &phases.final_)] {
				super::verification_search_config(limits)
					.validate()
					.map_err(
						|error| tg::error!(!error, %kind, %phase, "invalid verification search configuration"),
					)?;
			}
		}

		Ok(())
	}
}

fn validate_client(client: &super::Client) -> tg::Result<()> {
	validate_retry(&client.request_retry, "client request")?;
	validate_retry(&client.stream_retry, "client stream")?;
	Ok(())
}

fn validate_retry(config: &super::Retry, name: &str) -> tg::Result<()> {
	if config.backoff.is_zero() || config.max_delay.is_zero() {
		return Err(tg::error!(
			"the {name} retry backoff and max delay must be greater than zero"
		));
	}

	Ok(())
}

fn validate_capacity_threshold(config: &super::CapacityThreshold, name: &str) -> tg::Result<()> {
	match config {
		super::CapacityThreshold::Bytes(config) => {
			validate_capacity_threshold_direction(config, name)?;
		},
		super::CapacityThreshold::Ratio(config) => {
			let values = match config {
				super::CapacityThresholdDirection::Above(config) => {
					[config.start_above, config.stop_at]
				},
				super::CapacityThresholdDirection::Below(config) => {
					[config.start_below, config.stop_at]
				},
			};
			if values
				.into_iter()
				.any(|value| !value.is_finite() || !(0.0..=1.0).contains(&value))
			{
				return Err(tg::error!(
					"the {name} capacity ratios must be finite and between zero and one"
				));
			}
			validate_capacity_threshold_direction(config, name)?;
		},
	}

	Ok(())
}

fn validate_capacity_threshold_direction<T>(
	config: &super::CapacityThresholdDirection<T>,
	name: &str,
) -> tg::Result<()>
where
	T: PartialOrd,
{
	match config {
		super::CapacityThresholdDirection::Above(config)
			if config.stop_at >= config.start_above =>
		{
			return Err(tg::error!(
				"the {name} capacity stop threshold must be less than the start-above threshold"
			));
		},
		super::CapacityThresholdDirection::Below(config)
			if config.stop_at <= config.start_below =>
		{
			return Err(tg::error!(
				"the {name} capacity stop threshold must be greater than the start-below threshold"
			));
		},
		super::CapacityThresholdDirection::Above(_)
		| super::CapacityThresholdDirection::Below(_) => {},
	}

	Ok(())
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		std::{collections::BTreeSet, path::PathBuf},
	};

	#[test]
	fn validate_rejects_https_listener_without_tls_config() {
		let mut config = Config::default();
		config.http.listeners.push(crate::HttpListener {
			tls: None,
			url: "https://127.0.0.1:8443".parse().unwrap(),
		});
		let error = config.validate().unwrap_err();
		assert_eq!(
			error.to_string(),
			"missing tls configuration for https listener"
		);
	}

	#[test]
	fn validate_rejects_tls_config_on_non_https_listener() {
		let mut config = Config::default();
		config.http.listeners.push(crate::HttpListener {
			tls: Some(crate::HttpTls {
				certificate: PathBuf::from("/tmp/cert.pem"),
				key: PathBuf::from("/tmp/key.pem"),
			}),
			url: "http://127.0.0.1:8476".parse().unwrap(),
		});
		let error = config.validate().unwrap_err();
		assert_eq!(
			error.to_string(),
			"tls configuration requires an https listener"
		);
	}

	#[test]
	fn validate_rejects_zero_index_write_limits() {
		let mut fdb = crate::FdbIndex::default();
		fdb.write.default.batch_size = Some(0);
		let mut lmdb = crate::LmdbIndex::default();
		lmdb.write.priority.batch_bytes = Some(0);
		for (index, path) in [
			(crate::Index::Fdb(fdb), "index.write.default.batch_size"),
			(crate::Index::Lmdb(lmdb), "index.write.priority.batch_bytes"),
		] {
			let config = Config {
				index,
				..Config::default()
			};
			assert!(
				config
					.validate_index()
					.unwrap_err()
					.to_string()
					.contains(path)
			);
		}
	}

	#[test]
	fn validate_bounds_the_fdb_index_transaction_size_limit() {
		// The limit must be within FoundationDB's bounds.
		let mut index = crate::FdbIndex {
			transaction_size_limit: Some(16),
			..crate::FdbIndex::default()
		};
		let mut config = Config {
			index: crate::Index::Fdb(index.clone()),
			..Config::default()
		};
		let error = config.validate_index().unwrap_err();
		assert_eq!(
			error.to_string(),
			"the FDB index transaction size limit must be between 32 and 10,000,000 bytes"
		);
		index.transaction_size_limit = Some(10_000_001);
		config.index = crate::Index::Fdb(index.clone());
		let error = config.validate_index().unwrap_err();
		assert_eq!(
			error.to_string(),
			"the FDB index transaction size limit must be between 32 and 10,000,000 bytes"
		);

		// The limit must exceed both thresholds.
		index.transaction_size_limit = index.write.default.batch_bytes;
		config.index = crate::Index::Fdb(index.clone());
		let error = config.validate_index().unwrap_err();
		assert_eq!(
			error.to_string(),
			"both FDB index write batch byte thresholds must be less than the transaction size limit"
		);
		index.write.default.batch_bytes = Some(1024);
		config.index = crate::Index::Fdb(index.clone());
		assert!(config.validate_index().is_err());
		index.transaction_size_limit = Some(index.write.priority.batch_bytes.unwrap() + 1);
		config.index = crate::Index::Fdb(index.clone());
		config.validate_index().unwrap();

		// No limit uses FoundationDB's default.
		index.transaction_size_limit = None;
		config.index = crate::Index::Fdb(index);
		config.validate_index().unwrap();
	}

	#[test]
	fn permission_cache_defaults_and_overrides() {
		let mut config = Config::default();
		assert!(!config.permission_cache_enabled());
		config.verification.permissions.cache.enabled = Some(true);
		assert!(config.permission_cache_enabled());
		config.validate_verification().unwrap();
		config.cache = crate::Cache::Memory(crate::MemoryCache {});
		assert!(config.validate_verification().is_err());

		let mut config = multi_server_config();
		assert!(config.permission_cache_enabled());
		config.verification.permissions.cache.enabled = Some(false);
		assert!(!config.permission_cache_enabled());
		config.verification.permissions.cache.enabled = None;
		config.multi_server = false;
		assert!(!config.permission_cache_enabled());
	}

	#[test]
	fn validate_multi_server_roles() {
		let config = multi_server_config();
		config.validate().unwrap();

		// Require explicit IDs for the indexer and scheduler roles.
		let mut indexer = config.clone();
		indexer.roles = BTreeSet::from([crate::Role::Indexer]);
		indexer.indexer.archive_queue.durable = true;
		indexer.indexer.index_queue.default.durable = true;
		indexer.indexer.index_queue.priority.durable = true;
		assert_invalid(&indexer, "indexer ID");
		indexer.indexer.id = Some(tg::indexer::Id::new());
		indexer.validate().unwrap();

		let mut scheduler = config.clone();
		scheduler.roles = BTreeSet::from([crate::Role::Scheduler]);
		scheduler.scheduler.durable = true;
		assert_invalid(&scheduler, "scheduler ID");
		scheduler.scheduler.id = Some(tg::scheduler::Id::new());
		scheduler.validate().unwrap();

		let mut runner = config.clone();
		runner.roles.insert(crate::Role::Runner);
		assert_invalid(&runner, "runner role");
	}

	#[test]
	fn validate_multi_server_backends() {
		let config = multi_server_config();
		let mut checkouts = config.clone();
		checkouts.checkout.enabled = true;
		assert_invalid(&checkouts, "checkouts");

		// Every role needs shared storage, including a server that only serves API requests.
		for database in [
			crate::Database::Sqlite(crate::SqliteDatabase::default()),
			crate::Database::Turso(crate::TursoDatabase::default()),
		] {
			let mut local = config.clone();
			local.database = database;
			assert_invalid(&local, "postgres");
		}
		for cache in [
			crate::Cache::Fjall(crate::FjallCache::default()),
			crate::Cache::Lmdb(crate::LmdbCache::default()),
			crate::Cache::Memory(crate::MemoryCache::default()),
			crate::Cache::Rocksdb(crate::RocksdbCache::default()),
		] {
			let mut local = config.clone();
			local.cache = cache;
			assert_invalid(&local, "scylla");
		}
		let mut local = config.clone();
		local.index = crate::Index::Lmdb(crate::LmdbIndex::default());
		assert_invalid(&local, "FDB");
		let mut local = config.clone();
		local.messenger = crate::Messenger::Memory(crate::MemoryMessenger::default());
		assert_invalid(&local, "NATS");
	}

	#[test]
	fn validate_single_server_backends() {
		// A single server can use shared backends with its own indexer.
		let mut config = multi_server_config();
		config.multi_server = false;
		assert_invalid(&config, "indexer role");
		config.roles.insert(crate::Role::Indexer);
		config.validate().unwrap();
		config.checkout.enabled = true;
		assert_invalid(&config, "checkouts");
		config.checkout.enabled = false;
		config.vfs = Some(crate::Vfs::default());
		assert_invalid(&config, "VFS");
	}

	#[test]
	fn validate_memory_cache_requires_in_memory_queues() {
		let mut config = Config {
			cache: crate::Cache::Memory(crate::MemoryCache::default()),
			..Default::default()
		};
		config.validate().unwrap();
		config.indexer.archive_queue.durable = true;
		assert_invalid(&config, "persistent cache");
		config.indexer.archive_queue.durable = false;
		config.indexer.index_queue.default.durable = true;
		assert_invalid(&config, "persistent cache");
	}

	#[test]
	fn validate_requires_a_durable_index_queue_for_a_durable_scheduler() {
		// A durable scheduler on a single server requires only the priority queue to be durable.
		let mut config = Config::default();
		config.scheduler.durable = true;
		let error = config.validate_durability().unwrap_err();
		assert_eq!(
			error.to_string(),
			"a durable scheduler requires a durable priority index queue"
		);
		config.indexer.index_queue.priority.durable = true;
		config.validate_durability().unwrap();
	}

	#[test]
	fn validate_requires_all_durable_queues_in_multi_server_mode() {
		// A server with the indexer role in multi-server mode requires all queues to be durable.
		let mut config = Config {
			multi_server: true,
			..Default::default()
		};
		config.roles = BTreeSet::from([crate::Role::Indexer]);
		config.indexer.index_queue.default.durable = true;
		let error = config.validate_durability().unwrap_err();
		assert_eq!(
			error.to_string(),
			"the indexer archive queue must be durable in multi-server mode"
		);
		config.indexer.archive_queue.durable = true;
		config.indexer.index_queue.default.durable = false;
		let error = config.validate_durability().unwrap_err();
		assert_eq!(
			error.to_string(),
			"both index queues must be durable in multi-server mode"
		);
		config.indexer.index_queue.default.durable = true;
		assert!(config.validate_durability().is_err());
		config.indexer.index_queue.priority.durable = true;
		config.validate_durability().unwrap();

		// A server with the scheduler role in multi-server mode requires a durable scheduler, and not durable queues.
		let mut config = Config {
			multi_server: true,
			..Default::default()
		};
		config.roles = BTreeSet::from([crate::Role::Scheduler]);
		let error = config.validate_durability().unwrap_err();
		assert_eq!(
			error.to_string(),
			"the scheduler must be durable in multi-server mode"
		);
		config.scheduler.durable = true;
		config.validate_durability().unwrap();
	}

	fn assert_invalid(config: &Config, message: &str) {
		let error = config.validate().unwrap_err();
		assert!(error.to_string().contains(message), "{error}");
	}

	fn multi_server_config() -> Config {
		let mut config = Config {
			multi_server: true,
			..Default::default()
		};
		config.cache = crate::Cache::Scylla(crate::ScyllaCache::default());
		config.checkout.enabled = false;
		config.database = crate::Database::Postgres(crate::PostgresDatabase::default());
		config.index = crate::Index::Fdb(crate::FdbIndex::default());
		config.messenger = crate::Messenger::Nats(crate::NatsMessenger::default());
		config.roles = BTreeSet::from([crate::Role::Api]);
		config
	}
}
