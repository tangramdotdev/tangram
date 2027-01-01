pub(super) trait Merge: Sized {
	fn merge(self, config: Self) -> Self;
}

macro_rules! merge {
	($($config:path { $($field:ident $(: $kind:ident)?),* $(,)? })*) => {
		$(
			impl Merge for $config {
				fn merge(self, config: Self) -> Self {
					let Self { $($field),* } = config;
					Self {
						$($field: merge_field!(self.$field, $field $(, $kind)?)),*
					}
				}
			}
		)*
	};
}

macro_rules! merge_field {
	($base:expr, $config:expr, section) => {
		merge_section($base, $config)
	};
	($base:expr, $config:expr) => {
		$config.or($base)
	};
}

merge! {
	super::Config {
		archive,
		authentication: section,
		billing: section,
		builtin: section,
		cache,
		checkin: section,
		checkout: section,
		checkpoints,
		client: section,
		clock: section,
		control: section,
		database,
		directory,
		error: section,
		http: section,
		index,
		indexer: section,
		instance,
		log,
		messenger,
		multi_server,
		node: section,
		object: section,
		pagination: section,
		process: section,
		progress: section,
		publish: section,
		read: section,
		region,
		regions: section,
		remotes: section,
		repl: section,
		responses: section,
		roles,
		runner: section,
		sandbox: section,
		scheduler: section,
		secrets: section,
		server: section,
		shell: section,
		sync: section,
		telemetry: section,
		temp: section,
		token,
		tokio_console,
		tokio_single_threaded,
		tracing,
		usage,
		v8_thread_pool_size,
		verification: section,
		version,
		version_check: section,
		vfs,
		viewer: section,
		watch,
		write: section,
	}
	super::ErrorOptions { internal_locations }
	super::ProcessStdio {
		log_batch: section,
		open_retry: section,
		open_timeout,
		relay: section,
		relay_retry: section,
		retire_timeout,
		wakeup_interval,
	}
	super::Regions { client: section, entries, primary, secret }
	super::Remotes { client: section, entries }
	super::RunnerProgress { channel_capacity, log_delay, log_interval, update_interval }
	super::RunnerStdio { buffer_chunks, buffer_size, drain_timeout, drained_time_to_live }
	super::SchedulerDefaults { cpu, memory, storage }
	super::Temp { preserve }
	super::VersionCheck { enabled, interval }
	super::Clock { start }
	super::Authentication { anonymous_ownership, cache: section, root: section, tokens: section, users }
	super::AuthenticationCache { capacity, time_to_live }
	super::RootAuthentication { token }
	super::TokenStrings { previous_secrets, secret, time_to_live }
	super::Node { index_batch_size, write_retry: section }
	super::PermissionCache { batch_size, batch_timeout, channel_capacity, enabled, named_time_to_live, near_cache_capacity, time_to_live }
	super::Billing { stripe: section }
	super::Secrets { keys }
	super::Verification { permissions: section, search_delay }
	super::VerificationPermissions { cache: section, max_ancestor_hints, max_ancestor_retries, max_ancestor_visits, max_tag_read_attempts, searches: section, unnamed }
	super::PermissionSearchSettings { named: section, unnamed: section }
	super::PermissionSearchPhases { final_, initial }
	super::Checkin { blob: section, checkout: section, copy, hash, solve: section }
	super::CheckinBlob { concurrency }
	super::CheckinCheckout { batch_size, concurrency }
	super::CheckinSolve { prefetch_concurrency }
	super::Checkout { enabled, time_to_touch }
	super::Control {
		get_retry: section,
		read_timeout,


		request_retry: section,
		request_timeout,
		stream_inbox_time_to_live,
		stream_retry: section,
	}
	super::Http {
		coalescing_target_size,
		http2: section,
		idle_timeout,
		listeners,
		max_arg_length,
		request_timeout,
	}
	super::Http2 {
		connection_window_size,
		max_concurrent_reset_streams,
		max_concurrent_streams,
		stream_window_size,
	}
	super::Indexer {
		archive_queue: section,
		billing_cleanup: section,
		cache: section,
		capture,
		cleaning,
		database_index_queue,
		enqueue: section,
		id,
		index_queue: section,
		log_cache,
		object_cache: section,
		queue_checkpoint_interval,
		request: section,
		retry: section,
		updates: section,
	}
	super::IndexerArchiveQueue {
		capacity,
		channel_capacity,
		concurrency,
		durable,
		read_batch_size,
		sequence_reservation_size,
		write_concurrency,
		write_retry: section,
	}
	super::IndexerEnqueue { request_size, retry: section }
	super::IndexerIndexQueues { default: section, priority: section }
	super::IndexerIndexQueue {
		capacity,
		channel_capacity,
		concurrency,
		durable,
		read_batch_size,
		sequence_reservation_size,
		write_concurrency,
	}
	super::IndexerBillingCleanup { poll_interval, webhook_time_to_live }
	super::IndexerCache { poll_interval }
	super::IndexerObjectCache { partitions: section }
	super::IndexerPartitions { end, start }
	super::IndexerRequest {
		channel_capacity,
		concurrency,
		poll_interval,
		response_time_to_live,
		retry: section,
		timeout,
		wait_batch_size,
		wait_concurrency,
	}
	super::IndexerUpdates {
		max_process_depth,
		permissions: section,
		poll_interval,
		storage_and_metadata: section,
		usage_aggregation: section,
		usage_propagation: section,
	}
	super::IndexerUpdate { batch_size, concurrency, partitions: section }
	super::Object {
		cache: section,
		permission_time_to_live,
		permission_time_to_touch,
		put: section,
		time_to_live,
		time_to_touch,
	}
	super::ObjectCache { batch_size, capacity, partition_total, poll_interval }
	super::ObjectPut { concurrent, concurrent_cache_retry: section, timeout }
	super::Process {
		attach: section,
		children: section,
		control: section,
		control_channel_capacity,
		control_service: section,
		id_proof_window,
		local_control_channel_capacity,
		log: section,
		permission_time_to_live,
		permission_time_to_touch,
		spawn: section,
		status_wakeup_interval,
		stdio: section,
		sync_channel_capacity,
		time_to_live,
		time_to_touch,
	}
	super::ProcessChildren { default_page_size, wakeup_interval }
	super::ProcessLog { cache_partition_total, default_read_size, time_to_live }
	super::ProcessAttach {
		high_priority_channel_capacity,
		low_priority_channel_capacity,
		max_operations,
		max_pending_messages,
		max_unacknowledged_responses,
		service: section,
		spawn_channel_capacity,
	}
	super::ProcessStdioLogBatch { channel_capacity, max_chunks, max_size }
	super::Spawn { authorization_batch_size, create_delay, host }
	super::StdioRelay {
		ack_delay,
		ack_threshold,
		message_overhead,
		retry: section,
		window,
	}
	super::Pagination { default_limit, max_limit }
	super::Progress { interval }
	super::Read { default_size }
	super::Retry { backoff, jitter, max_delay, max_retries }
	super::ServerClient { pool: section, request_retry: section, stream_retry: section }
	super::Responses { time_to_live }
	super::Runner {
		backend,
		capacity: section,
		control_channel_capacity,
		control_service: section,
		cpu_affinity,
		heartbeat_interval,
		id,
		javascript: section,
		log: section,
		memory_sampling_interval,
		overcommit,
		process_control_channel_capacity,
		process_state_time_to_live,
		progress: section,
		push_concurrency,
		remote,
		resources: section,
		restart_delay,
		sandbox_channel_capacity,
		sandbox_pool_size,
		sandbox_state_time_to_live,
		scheduler_time_to_live,
		stdio: section,
		stopped_sandbox_interval,
		stopped_sandbox_report_batch_size,
		token,
	}
	super::RunnerCapacity { cpus, memory, sandboxes, storage }
	super::RunnerLog { buffer_size, channel_capacity }
	super::RunnerResources { filesystem_project_ids: section, max_duration, max_pids }
	super::FilesystemProjectIds { count, start }
	super::JavaScript { engine }
	super::Scheduler {
		cache: section,
		defaults: section,
		durable,
		hosts,
		id,
		offers: section,
		owner_ancestors_time_to_live,
		queue_capacity,
		request: section,
		restart_delay,
		runner_time_to_live,
		unplaceable_timeout,
	}
	super::SchedulerOffers { max_failures, max_pending, max_pending_per_runner, retry: section, timeout }
	super::SchedulerCache { poll_interval }
	super::SchedulerRequest {
		channel_capacity,
		concurrency,
		response_time_to_live,
		retry: section,
		timeout,
	}
	super::Sandbox {
		build_attempts,
		cgroup: section,
		connect_timeout,
		control_channel_capacity,
		control_service: section,
		http2: section,
		id_proof_window,
		network: section,
		nice,
		permission_time_to_live,
		permission_time_to_touch,
		process_permission_time_to_live,
		process_permission_time_to_touch,
		processes: section,
		request_timeout,
		shutdown_timeout,
		status_wakeup_interval,
		time_to_live,
	}
	super::SandboxCgroup { cleanup_interval, cleanup_timeout }
	super::SandboxProcesses { default_page_size, wakeup_interval }
	super::SandboxNetwork { dns, firewall, ip_ranges, startup_timeout }
	super::SyncOptions {
		channel_capacity,
		get: section,
		max_frame_size,
		message_channel_capacity,
		metadata_poll_interval,
		permission_time_to_live,
		permission_time_to_touch,
		progress_interval,
		push_channel_capacity,
		put: section,
		service: section,
	}
	super::Service {
		attempt_time_to_live,
		heartbeat_interval,
		idle_timeout,
		request_ack_timeout,
		retry: section,
	}
	super::SyncGet {
		channel_capacity,
		checkout: section,
		checkout_pointers,
		database: section,
		index: section,
		queue: section,
		root_linger: section,
		store: section,
	}
	super::SyncGetRootLinger { capacity, duration }
	super::SyncGetCheckout { batch_size, channel_capacity, max_read_handles, max_write_handles }
	super::SyncGetDatabase { batch_size }
	super::SyncGetIndex {
		object_batch_size,
		object_batch_timeout,
		object_concurrency,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
	}
	super::SyncGetQueue {
		checkout_batch_size,
		object_batch_size,
		object_batch_timeout,
		object_concurrency,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
	}
	super::SyncGetStore {
		fjall: section,
		lmdb: section,
		memory: section,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
		rocksdb: section,
		scylla: section,
	}
	super::SyncGetStoreObject { object_concurrency, object_max_batch, object_max_bytes }
	super::SyncPut {
		channel_capacity,
		index: section,
		queue: section,
		resolve: section,
		store: section,
	}
	super::SyncPutIndex {
		object_batch_size,
		object_batch_timeout,
		object_concurrency,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
	}
	super::SyncPutQueue {
		object_batch_size,
		object_batch_timeout,
		object_concurrency,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
	}
	super::SyncPutResolve { batch_size, batch_timeout }
	super::SyncPutStore {
		object_batch_size,
		object_batch_timeout,
		object_concurrency,
		process_batch_size,
		process_batch_timeout,
		process_concurrency,
	}
	super::Write { checkout_pointers }
	super::Client {
		http: section,
		pool: section,
		process: section,
		progress: section,
		request_retry: section,
		sandbox: section,
		start,
		stream_retry: section,
		sync: section,
		url,
		value: section,
	}
	super::ClientHttp {
		coalescing_target_size,
		connect_timeout,
		http2: section,
		keep_alive_interval,
		keep_alive_timeout,
		max_header_length,
		request_timeout,
	}
	super::ClientProcess { attach: section }
	super::ClientProcessAttach {
		event_capacity,
		input_capacity,
		max_messages,
		max_requests,
		message_capacity,
	}
	super::ClientProcessControl {
		event_capacity,
		inbox_time_to_live,
		max_deliveries,
		max_untracked_messages,
		message_capacity,
		resend_interval,
	}
	super::ClientProgress { interval }
	super::ClientSandbox { time_to_live, time_to_stop }
	super::ClientSync { max_frame_size }
	super::ClientValue { load_concurrency }
	super::Pool { max, min, shared, time_to_live }
	super::Shell { directories }
	super::BuiltinOptions { progress_interval }
	super::PublishOptions { build_concurrency, tag_concurrency }
	super::ReplOptions { history_size }
	super::ServerOptions { access, directory, kill_timeout, manager, start_timeout, stop_timeout }
	super::ViewerOptions {
		blob_length_limit,
		layout,
		loading_delay,
		log_page_size,
		process_log_line_limit,
		render_interval,
	}
	super::Telemetry { endpoint, service_name }
	tangram_billing_stripe::config::Options {
		secret_key,
		url,
		webhook_secret,
		webhook_tolerance,
	}
}

fn merge_section<T: Merge>(base: Option<T>, config: Option<T>) -> Option<T> {
	match (base, config) {
		(Some(base), Some(config)) => Some(base.merge(config)),
		(base, config) => config.or(base),
	}
}

impl<T: Merge> Merge for super::BoolOr<T> {
	fn merge(self, config: Self) -> Self {
		match (self, config) {
			(Self::Value(base), Self::Value(value)) => Self::Value(base.merge(value)),
			(_, config) => config,
		}
	}
}
