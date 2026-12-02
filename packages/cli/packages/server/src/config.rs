use {
	std::collections::BTreeMap,
	tangram_cli_core::{
		Cli,
		config::{
			Advanced, Archive, ArchiveQueue, Authentication, AuthenticationCache,
			AuthenticationProviders, AuthenticationTokens, Authorization, Billing, BoolOr, Cache,
			CapacityThreshold, CapacityThresholdDirection, Checkin, CheckinBlob, CheckinCheckout,
			CheckinCopy, CheckinSolve, Checkout, ClientProcessControl, CloudHypervisorBackend,
			Config, Control, Database, DatabaseIndexQueue, DatabasePool, Dax, FdbIndex,
			FdbIndexVerification, FilesystemProjectIds, FjallCache, Github, Http, HttpListener,
			HttpTls, IdMap, Index, IndexQueue, Indexer, IndexerBillingCleanup, IndexerCache,
			IndexerCleaning, IndexerDatabaseIndexQueue, IndexerEnqueue, IndexerLogCache,
			IndexerPartitions, IndexerPermissionCapture, IndexerQueue, IndexerRequest,
			IndexerUpdate, IndexerUpdates, IndexerUsage, IndexerUsageAggregation,
			IndexerUsageExpiration, IndexerWriter, Insecure, JavaScript, JavaScriptEngine,
			LmdbCache, LmdbIndex, MemoryMessenger, Messenger, NatsMessenger, Object, ObjectCache,
			Pagination, PermissionSearch, PermissionSearches, PermissionSubtree, Pool,
			PostgresDatabase, PostgresDatabaseConnection, Process, Progress, Read, Reconnect,
			Region, Remote, RemoteCache, Retry, RocksdbCache, Role, RootAuthentication, Runner,
			RunnerBackend, RunnerRemote, RunnerRemotes, RunnerResources, S3Archive, Sandbox,
			SandboxNetwork, SandboxNetworkFirewall, Scheduler, SchedulerCache, SchedulerRequest,
			ScyllaCache, ScyllaCacheCapacity, ScyllaCachePercentileSpeculativeExecution,
			ScyllaCacheSimpleSpeculativeExecution, ScyllaCacheSpeculativeExecution, SecretKey,
			Secrets, ServerClient, Service, Spawn, SqliteDatabase, SyncGet, SyncGetCheckout,
			SyncGetDatabase, SyncGetIndex, SyncGetQueue, SyncGetStore, SyncGetStoreObject,
			SyncOptions, SyncPut, SyncPutIndex, SyncPutQueue, SyncPutResolve, SyncPutStore,
			TokenPreviousSecret, TokenSecret, TokenSecrets, TursoDatabase, Usage,
			UserAuthentication, Verification, VerificationIndex, VerificationPermissions, Vfs,
			VfsFuse, VfsIo, VfsKind, VfsNfs, VfsPassthrough, Watch, Write,
		},
	},
	tangram_client::prelude::*,
	tangram_server::config as server,
};

/// Resolve the server configuration from the CLI configuration.
pub fn resolve_config(cli: &Cli) -> tg::Result<server::Config> {
	let config = match cli.config.as_ref() {
		Some(config) => resolve_server_config(config)?,
		None => server::Config::default(),
	};

	Ok(config)
}

pub fn resolve_server_config(source: &Config) -> tg::Result<server::Config> {
	// Create the default server configuration.
	let source = source.clone();
	let mut target = server::Config::default();

	// Apply the configured server settings.
	if let Some(source) = source.advanced {
		target.advanced = resolve_advanced(source)?;
	}
	if let Some(source) = source.archive {
		target.archive = Some(resolve_archive(source)?);
	}
	if let Some(source) = source.authentication {
		target.authentication = resolve_authentication(source)?;
	}
	if let Some(source) = source.authorization {
		target.authorization = resolve_authorization(source)?;
	}
	if let Some(source) = source.verification {
		target.verification = resolve_verification(source)?;
	}
	if let Some(source) = source.billing {
		target.billing = Some(resolve_billing(source)?);
	}
	if let Some(source) = source.checkin {
		target.checkin = resolve_checkin(source);
	}
	if let Some(source) = source.checkout {
		target.checkout = resolve_checkout(source);
	}
	if let Some(checkouts) = source.checkouts {
		target.checkouts = checkouts;
	}
	if let Some(source) = &source.control {
		target.control = resolve_control(source);
	}
	if let Some(source) = source.database {
		target.database = resolve_database(source);
	}
	if let Some(directory) = source.directory {
		target.directory = Some(directory);
	}
	if let Some(source) = source.http {
		target.http = resolve_http(source)?;
	}
	if let Some(source) = source.index {
		target.index = resolve_index(source);
	}
	if let Some(source) = source.indexer {
		target.indexer = resolve_indexer(&source);
	}
	if let Some(instance) = source.instance {
		target.instance = Some(instance);
	}
	if let Some(manager) = source.manager {
		target.manager = Some(manager);
	}
	if let Some(source) = source.messenger {
		target.messenger = resolve_messenger(source)?;
	}
	if let Some(source) = source.object {
		target.object = resolve_object(&source);
	}
	if let Some(primary_region) = source.primary_region {
		target.primary_region = Some(primary_region);
	}
	if let Some(source) = source.pagination {
		target.pagination = resolve_pagination(source);
	}
	if let Some(source) = source.process {
		target.process = resolve_process(source);
	}
	if let Some(source) = source.progress {
		target.progress = resolve_progress(source);
	}
	if let Some(source) = source.read {
		target.read = resolve_read(source);
	}
	if let Some(region) = source.region {
		target.region = Some(region);
	}
	if let Some(regions) = source.regions {
		target.regions = Some(
			regions
				.into_iter()
				.map(resolve_region)
				.collect::<tg::Result<_>>()?,
		);
	}
	if let Some(source) = &source.region_client {
		target.region_client = resolve_server_client(source);
	}
	if let Some(source) = source.remote_cache {
		target.remote_cache = resolve_remote_cache(source);
	}
	if let Some(source) = &source.remote_client {
		target.remote_client = resolve_server_client(source);
	}
	if let Some(remotes) = source.remotes {
		target.remotes = Some(
			remotes
				.into_iter()
				.map(|(name, source)| Ok((name, resolve_remote(source)?)))
				.collect::<tg::Result<_>>()?,
		);
	}
	if let Some(roles) = source.roles {
		target.roles = roles.into_iter().map(resolve_role).collect();
	}
	if let Some(source) = source.runner {
		target.runner = resolve_runner(source)?;
	}
	if let Some(source) = source.sandbox {
		target.sandbox = resolve_sandbox(source)?;
	}
	if let Some(source) = source.scheduler {
		target.scheduler = resolve_scheduler(&source);
	}
	if let Some(source) = source.secrets {
		target.secrets = resolve_secrets(source)?;
	}
	if let Some(source) = source.cache {
		target.cache = resolve_cache(source)?;
	}
	if let Some(source) = source.sync {
		target.sync = resolve_sync(&source);
	}
	if let Some(source) = source.usage {
		target.usage = resolve_usage(source)?;
	}
	if let Some(version) = source.version {
		target.version = Some(version);
	}
	if let Some(source) = source.vfs {
		target.vfs = resolve_bool_or(source, |source| Ok(resolve_vfs(source)))?;
	}
	if let Some(source) = source.watch {
		target.watch = resolve_bool_or(source, |source| Ok(resolve_watch(source)))?;
	}
	if let Some(source) = source.write {
		target.write = resolve_write(source);
	}

	Ok(target)
}

fn resolve_role(source: Role) -> server::Role {
	match source {
		Role::Api => server::Role::Api,
		Role::Indexer => server::Role::Indexer,
		Role::Runner => server::Role::Runner,
		Role::Scheduler => server::Role::Scheduler,
	}
}

fn resolve_archive(source: Archive) -> tg::Result<server::Archive> {
	let target = match source {
		Archive::S3(source) => server::Archive::S3(resolve_s3_archive(source)?),
	};

	Ok(target)
}

fn resolve_s3_archive(source: S3Archive) -> tg::Result<server::S3Archive> {
	let access_key = required(source.access_key, "archive.access_key")?;
	let bucket = required(source.bucket, "archive.bucket")?;
	let endpoint = required(source.endpoint, "archive.endpoint")?;
	let express = required(source.express, "archive.express")?;
	let path_style = source.path_style.unwrap_or_default();
	let mut pool = server::ArchivePool::default();
	if let Some(source) = source.pool {
		if let Some(value) = source.max {
			pool.max = value;
		}
		if let Some(value) = source.min {
			pool.min = value;
		}
		if let Some(value) = source.time_to_live {
			pool.time_to_live = Some(value);
		}
	}
	let reconnect = source.reconnect.map_or_default(|source| {
		resolve_reconnect_with_default(source, server::Reconnect::default())
	});
	let region = required(source.region, "archive.region")?;
	let secret_key = required(source.secret_key, "archive.secret_key")?;
	let mut target = server::S3Archive {
		access_key,
		bucket,
		endpoint,
		express,
		path_style,
		pool,
		reconnect,
		region,
		secret_key,
		..server::S3Archive::default()
	};
	if let Some(value) = source.connect_timeout {
		target.connect_timeout = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.session_refresh_buffer {
		target.session_refresh_buffer = value;
	}

	Ok(target)
}

fn resolve_advanced(source: Advanced) -> tg::Result<server::Advanced> {
	let mut target = server::Advanced::default();
	if let Some(value) = source.checkpoints {
		target.checkpoints = value;
	}
	if let Some(clock) = source.clock {
		let start = required(clock.start, "advanced.clock.start")?;
		target.clock = Some(server::Clock { start });
	}
	if let Some(value) = source.disable_version_check {
		target.disable_version_check = value;
	}
	if let Some(value) = source.internal_error_locations {
		target.internal_error_locations = value;
	}
	if let Some(value) = source.multi_server {
		target.multi_server = value;
	}
	if let Some(value) = source.preserve_temp_directories {
		target.preserve_temp_directories = value;
	}
	if let Some(value) = source.version_check_interval {
		target.version_check_interval = value;
	}
	Ok(target)
}

fn resolve_authentication(source: Authentication) -> tg::Result<server::Authentication> {
	let mut target = server::Authentication::default();
	if let Some(source) = source.cache {
		target.cache = resolve_authentication_cache(source);
	}
	if let Some(source) = source.root {
		target.root = resolve_root_authentication(source);
	}
	if let Some(source) = source.tokens {
		target.tokens = resolve_authentication_tokens(source)?;
	}
	if let Some(source) = source.users {
		target.users = resolve_bool_or(source, resolve_user_authentication)?;
	}

	Ok(target)
}

fn resolve_authentication_cache(source: AuthenticationCache) -> server::AuthenticationCache {
	let mut target = server::AuthenticationCache::default();
	if let Some(value) = source.capacity {
		target.capacity = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	target
}

fn resolve_root_authentication(source: RootAuthentication) -> server::RootAuthentication {
	server::RootAuthentication {
		token: source.token,
	}
}

fn resolve_authentication_tokens(
	source: AuthenticationTokens,
) -> tg::Result<server::AuthenticationTokens> {
	let mut target = server::AuthenticationTokens::default();
	if let Some(previous_secrets) = source.previous_secrets {
		target.secrets.previous_secrets = previous_secrets
			.into_iter()
			.map(resolve_token_previous_secret)
			.collect::<tg::Result<_>>()?;
	}
	if let Some(source) = source.secret {
		target.secrets.secret = resolve_bool_or(source, resolve_token_secret)?;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}

	Ok(target)
}

fn resolve_user_authentication(
	source: UserAuthentication,
) -> tg::Result<server::UserAuthentication> {
	let mut target = server::UserAuthentication::default();
	if let Some(source) = source.providers {
		target.providers = resolve_authentication_providers(source)?;
	}
	if let Some(value) = source.interval {
		target.interval = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	if let Some(value) = source.web_url {
		target.web_url = Some(value);
	}

	Ok(target)
}

fn resolve_authentication_providers(
	source: AuthenticationProviders,
) -> tg::Result<server::AuthenticationProviders> {
	let mut target = server::AuthenticationProviders::default();
	if let Some(source) = source.github {
		target.github = Some(resolve_github(source)?);
	}
	if let Some(source) = source.insecure {
		target.insecure = resolve_bool_or(source, |_: Insecure| Ok(server::Insecure {}))?;
	}

	Ok(target)
}

fn resolve_github(source: Github) -> tg::Result<server::Github> {
	let target = server::Github {
		auth_url: required(
			source.auth_url,
			"authentication.users.providers.github.auth_url",
		)?,
		client_id: required(
			source.client_id,
			"authentication.users.providers.github.client_id",
		)?,
		client_secret: required(
			source.client_secret,
			"authentication.users.providers.github.client_secret",
		)?,
		redirect_url: required(
			source.redirect_url,
			"authentication.users.providers.github.redirect_url",
		)?,
		token_url: required(
			source.token_url,
			"authentication.users.providers.github.token_url",
		)?,
	};

	Ok(target)
}

fn resolve_authorization(source: Authorization) -> tg::Result<server::Authorization> {
	let mut target = server::Authorization::default();
	if let Some(source) = source.tokens {
		target.tokens = resolve_bool_or(source, resolve_token_secrets)?;
	}

	Ok(target)
}

fn resolve_secrets(source: Secrets) -> tg::Result<server::Secrets> {
	let mut target = server::Secrets::default();
	if let Some(keys) = source.keys {
		target.keys = keys
			.into_iter()
			.map(resolve_secret_key)
			.collect::<tg::Result<_>>()?;
	}

	Ok(target)
}

fn resolve_secret_key(source: SecretKey) -> tg::Result<server::SecretKey> {
	let id = required(source.id, "secrets.keys[].id")?;
	let path = required(source.path, "secrets.keys[].path")?;
	let target = server::SecretKey { id, path };

	Ok(target)
}

fn resolve_billing(source: Billing) -> tg::Result<server::Billing> {
	let source = required(source.stripe, "billing.stripe")?;
	let stripe = source.try_into()?;
	let target = server::Billing { stripe };

	Ok(target)
}

fn resolve_verification(source: Verification) -> tg::Result<server::Verification> {
	let mut target = server::Verification::default();
	if let Some(source) = source.index {
		target.index = resolve_verification_index(source);
	}
	if let Some(source) = source.permissions {
		target.permissions = resolve_verification_permissions(&source)?;
	}
	if let Some(source) = source.write_retry {
		target.write_retry = resolve_retry_with_default(source, target.write_retry);
	}

	Ok(target)
}

fn resolve_verification_permissions(
	source: &VerificationPermissions,
) -> tg::Result<server::VerificationPermissions> {
	let mut target = server::VerificationPermissions::default();
	if let Some(source) = source.final_ {
		target.final_ = resolve_permission_searches_bool_or(source, target.final_)?;
	}
	if let Some(source) = source.initial {
		target.initial = resolve_permission_searches_bool_or(source, target.initial)?;
	}

	Ok(target)
}

fn resolve_permission_searches_bool_or(
	source: BoolOr<PermissionSearches>,
	target: server::PermissionSearches,
) -> tg::Result<server::PermissionSearches> {
	let target = resolve_bool_or(source, |source| {
		Ok(resolve_permission_searches(source, target))
	})?
	.unwrap_or_else(disabled_permission_searches);

	Ok(target)
}

fn disabled_permission_searches() -> server::PermissionSearches {
	let page_size = server::PermissionSearch::default().page_size;
	let ancestor = server::PermissionSearch {
		max_depth: 0,
		max_edges: 0,
		max_nodes: 0,
		page_size,
	};
	let descendant = ancestor.clone();
	let subtree = server::PermissionSubtree {
		max_depth: 0,
		max_objects: 0,
		max_processes: 0,
	};

	server::PermissionSearches {
		ancestor,
		descendant,
		subtree,
	}
}

fn resolve_verification_index(source: VerificationIndex) -> server::VerificationIndex {
	let mut target = server::VerificationIndex::default();
	if let Some(delay) = source.delay {
		target.delay = delay.into_option().map(|delay| delay.0);
	}
	target
}

fn resolve_permission_searches(
	source: PermissionSearches,
	mut target: server::PermissionSearches,
) -> server::PermissionSearches {
	if let Some(source) = source.ancestor {
		target.ancestor = resolve_permission_search(source);
	}
	if let Some(source) = source.descendant {
		target.descendant = resolve_permission_search(source);
	}
	if let Some(source) = source.subtree {
		target.subtree = resolve_permission_subtree(source);
	}
	target
}

fn resolve_permission_search(source: PermissionSearch) -> server::PermissionSearch {
	let mut target = server::PermissionSearch::default();
	if let Some(value) = source.max_depth {
		target.max_depth = value;
	}
	if let Some(value) = source.max_edges {
		target.max_edges = value;
	}
	if let Some(value) = source.max_nodes {
		target.max_nodes = value;
	}
	if let Some(value) = source.page_size {
		target.page_size = value;
	}
	target
}

fn resolve_permission_subtree(source: PermissionSubtree) -> server::PermissionSubtree {
	let mut target = server::PermissionSubtree::default();
	if let Some(value) = source.max_depth {
		target.max_depth = value;
	}
	if let Some(value) = source.max_objects {
		target.max_objects = value;
	}
	if let Some(value) = source.max_processes {
		target.max_processes = value;
	}
	target
}

fn resolve_token_secrets(source: TokenSecrets) -> tg::Result<server::TokenSecrets> {
	let mut target = server::TokenSecrets::default();
	if let Some(previous_secrets) = source.previous_secrets {
		target.previous_secrets = previous_secrets
			.into_iter()
			.map(resolve_token_previous_secret)
			.collect::<tg::Result<_>>()?;
	}
	if let Some(source) = source.secret {
		target.secret = resolve_bool_or(source, resolve_token_secret)?;
	}

	Ok(target)
}

fn resolve_token_secret(source: TokenSecret) -> tg::Result<server::TokenSecret> {
	let algorithm = required(source.algorithm, "secret.algorithm")?;
	let id = required(source.id, "secret.id")?;
	let path = source.path;
	let target = server::TokenSecret {
		algorithm,
		id,
		path,
	};

	Ok(target)
}

fn resolve_token_previous_secret(
	source: TokenPreviousSecret,
) -> tg::Result<server::TokenPreviousSecret> {
	let algorithm = required(source.algorithm, "previous_secrets[].algorithm")?;
	let id = required(source.id, "previous_secrets[].id")?;
	let path = required(source.path, "previous_secrets[].path")?;
	let target = server::TokenPreviousSecret {
		algorithm,
		id,
		path,
	};

	Ok(target)
}

fn resolve_checkin(source: Checkin) -> server::Checkin {
	let mut target = server::Checkin::default();
	if let Some(source) = source.blob {
		target.blob = resolve_checkin_blob(source);
	}
	if let Some(source) = source.checkout {
		target.checkout = resolve_checkin_checkout(source);
	}
	if let Some(source) = source.copy {
		target.copy = resolve_checkin_copy(source);
	}
	if let Some(source) = source.solve {
		target.solve = resolve_checkin_solve(source);
	}
	target
}

fn resolve_checkin_blob(source: CheckinBlob) -> server::CheckinBlob {
	let mut target = server::CheckinBlob::default();
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	target
}

fn resolve_checkin_checkout(source: CheckinCheckout) -> server::CheckinCheckout {
	let mut target = server::CheckinCheckout::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	target
}

fn resolve_checkin_copy(source: CheckinCopy) -> server::CheckinCopy {
	match source {
		CheckinCopy::Reflink => server::CheckinCopy::Reflink,
		CheckinCopy::Stream => server::CheckinCopy::Stream,
	}
}

fn resolve_checkin_solve(source: CheckinSolve) -> server::CheckinSolve {
	let mut target = server::CheckinSolve::default();
	if let Some(value) = source.prefetch_concurrency {
		target.prefetch_concurrency = value;
	}
	target
}

fn resolve_checkout(source: Checkout) -> server::Checkout {
	let mut target = server::Checkout::default();
	if let Some(value) = source.time_to_touch {
		target.time_to_touch = value;
	}
	target
}

fn resolve_control(source: &Control) -> server::Control {
	let mut target = server::Control::default();
	if let Some(source) = source.get_retry {
		target.get_retry = resolve_retry_with_default(source, target.get_retry);
	}
	if let Some(value) = source.read_timeout {
		target.read_timeout = value;
	}
	if let Some(value) = source.reply_capacity {
		target.reply_capacity = value;
	}
	if let Some(value) = source.reply_time_to_live {
		target.reply_time_to_live = value;
	}
	if let Some(source) = source.request_retry {
		target.request_retry = resolve_retry_with_default(source, target.request_retry);
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	if let Some(value) = source.stream_inbox_time_to_live {
		target.stream_inbox_time_to_live = value;
	}
	if let Some(source) = source.stream_retry {
		target.stream_retry = resolve_retry_with_default(source, target.stream_retry);
	}
	target
}

fn resolve_database(source: Database) -> server::Database {
	match source {
		Database::Postgres(source) => server::Database::Postgres(resolve_postgres_database(source)),
		Database::Sqlite(source) => server::Database::Sqlite(resolve_sqlite_database(source)),
		Database::Turso(source) => server::Database::Turso(resolve_turso_database(source)),
	}
}

fn resolve_postgres_database(source: PostgresDatabase) -> server::PostgresDatabase {
	let mut target = server::PostgresDatabase::default();
	if let Some(source) = source.index_queue {
		target.index_queue = resolve_database_index_queue(source);
	}
	if let Some(source) = source.read {
		target.read = resolve_postgres_database_connection(source, target.read);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(source) = source.write {
		target.write = resolve_postgres_database_connection(source, target.write);
	}
	target
}

fn resolve_postgres_database_connection(
	source: PostgresDatabaseConnection,
	mut target: server::PostgresDatabaseConnection,
) -> server::PostgresDatabaseConnection {
	if let Some(source) = source.pool {
		target.pool = resolve_database_pool(source);
	}
	if let Some(value) = source.url {
		target.url = value;
	}
	target
}

fn resolve_sqlite_database(source: SqliteDatabase) -> server::SqliteDatabase {
	let mut target = server::SqliteDatabase::default();
	if let Some(source) = source.index_queue {
		target.index_queue = resolve_database_index_queue(source);
	}
	if let Some(source) = source.pool {
		target.pool = resolve_database_pool(source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.path {
		target.path = value;
	}
	target
}

fn resolve_turso_database(source: TursoDatabase) -> server::TursoDatabase {
	let mut target = server::TursoDatabase::default();
	if let Some(value) = source.busy_timeout {
		target.busy_timeout = value;
	}
	if let Some(source) = source.index_queue {
		target.index_queue = resolve_database_index_queue(source);
	}
	if let Some(source) = source.pool {
		target.pool = resolve_database_pool(source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.path {
		target.path = value;
	}
	target
}

fn resolve_database_index_queue(source: DatabaseIndexQueue) -> server::DatabaseIndexQueue {
	let mut target = server::DatabaseIndexQueue::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.wakeup_interval {
		target.wakeup_interval = value;
	}
	target
}

fn resolve_database_pool(source: DatabasePool) -> server::DatabasePool {
	let mut target = server::DatabasePool::default();
	if let Some(value) = source.max {
		target.max = Some(value);
	}
	if let Some(value) = source.min {
		target.min = Some(value);
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = Some(value);
	}
	target
}

fn resolve_http(source: Http) -> tg::Result<server::Http> {
	let mut target = server::Http::default();
	if let Some(value) = source.http2 {
		let value = value.resolve();
		value
			.validate()
			.map_err(|error| tg::error!(source = error, "invalid HTTP/2 configuration"))?;
		target.http2 = value;
	}
	if let Some(value) = source.coalescing_target_size {
		if value == 0 {
			return Err(tg::error!(
				"expected http.coalescing_target_size to be greater than zero"
			));
		}
		target.coalescing_target_size = value;
	}
	if let Some(listeners) = source.listeners {
		target.listeners = listeners
			.into_iter()
			.map(resolve_http_listener)
			.collect::<tg::Result<_>>()?;
	}
	if let Some(value) = source.idle_timeout {
		target.idle_timeout = value;
	}
	if let Some(value) = source.max_arg_length {
		target.max_arg_length = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}

	Ok(target)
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

fn resolve_client_process_control(source: ClientProcessControl) -> tg::process::control::Config {
	let mut target = tg::process::control::Config::default();
	if let Some(value) = source.event_capacity {
		target.event_capacity = value;
	}
	if let Some(value) = source.inbox_time_to_live {
		target.inbox_time_to_live = value;
	}
	if let Some(value) = source.max_deliveries {
		target.max_deliveries = value;
	}
	if let Some(value) = source.max_untracked_messages {
		target.max_untracked_messages = value;
	}
	if let Some(value) = source.message_capacity {
		target.message_capacity = value;
	}
	if let Some(value) = source.resend_interval {
		target.resend_interval = value;
	}
	target
}

fn resolve_http_listener(source: HttpListener) -> tg::Result<server::HttpListener> {
	let tls = source.tls.map(resolve_http_tls).transpose()?;
	let url = required(source.url, "http.listeners[].url")?;
	let target = server::HttpListener { tls, url };

	Ok(target)
}

fn resolve_http_tls(source: HttpTls) -> tg::Result<server::HttpTls> {
	let certificate = required(source.certificate, "http.listeners[].tls.certificate")?;
	let key = required(source.key, "http.listeners[].tls.key")?;
	let target = server::HttpTls { certificate, key };

	Ok(target)
}

fn resolve_index(source: Index) -> server::Index {
	match source {
		Index::Fdb(source) => server::Index::Fdb(resolve_fdb_index(source)),
		Index::Lmdb(source) => server::Index::Lmdb(resolve_lmdb_index(source)),
	}
}

fn resolve_fdb_index(source: FdbIndex) -> server::FdbIndex {
	let mut target = server::FdbIndex::default();
	if let Some(source) = &source.verification {
		target.verification = resolve_fdb_index_verification(source);
	}
	if let Some(value) = source.cleaning_partition_total {
		target.cleaning_partition_total = value;
	}
	if let Some(value) = source.cluster {
		target.cluster = value;
	}
	if let Some(value) = source.permission_update_partition_total {
		target.permission_update_partition_total = value;
	}
	if let Some(value) = source.process_data_fragment_size {
		target.process_data_fragment_size = value;
	}
	if let Some(value) = source.instance {
		target.instance = Some(value);
	}
	if let Some(value) = source.storage_and_metadata_update_partition_total {
		target.storage_and_metadata_update_partition_total = value;
	}
	if let Some(value) = source.read_channel_capacity {
		target.read_channel_capacity = value;
	}
	if let Some(value) = source.read_request_batch_size {
		target.read_request_batch_size = value;
	}
	if let Some(value) = source.read_task_count {
		target.read_task_count = value;
	}
	if let Some(value) = source.read_task_concurrency {
		target.read_task_concurrency = value;
	}
	if let Some(value) = source.storage_relation_batch_size {
		target.storage_relation_batch_size = value;
	}
	if let Some(value) = source.usage_update_partition_total {
		target.usage_update_partition_total = value;
	}
	if let Some(value) = source.usage_partition_total {
		target.usage_partition_total = value;
	}
	if let Some(value) = source.max_write_operation_batch_size {
		target.max_write_operation_batch_size = value;
	}
	if let Some(value) = source.write_item_transaction_concurrency {
		target.write_item_transaction_concurrency = value;
	}
	if let Some(value) = source.write_operation_batch_size {
		target.write_operation_batch_size = value;
	}
	if let Some(value) = source.write_transaction_concurrency {
		target.write_transaction_concurrency = value;
	}
	target
}

fn resolve_fdb_index_verification(source: &FdbIndexVerification) -> server::FdbIndexVerification {
	let mut target = server::FdbIndexVerification::default();
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	target
}

fn resolve_lmdb_index(source: LmdbIndex) -> server::LmdbIndex {
	let mut target = server::LmdbIndex::default();
	if let Some(value) = source.map_size {
		target.map_size = value;
	}
	if let Some(value) = source.max_readers {
		target.max_readers = value;
	}
	if let Some(value) = source.path {
		target.path = value;
	}
	if let Some(value) = source.posix_sem_prefix {
		target.posix_sem_prefix = Some(value);
	}
	if let Some(value) = source.process_data_fragment_size {
		target.process_data_fragment_size = value;
	}
	if let Some(value) = source.read_channel_capacity {
		target.read_channel_capacity = value;
	}
	if let Some(value) = source.read_request_batch_size {
		target.read_request_batch_size = value;
	}
	if let Some(value) = source.read_transaction_concurrency {
		target.read_transaction_concurrency = value;
	}
	if let Some(value) = source.usage_partition_total {
		target.usage_partition_total = value;
	}
	if let Some(value) = source.write_channel_capacity {
		target.write_channel_capacity = value;
	}
	if let Some(value) = source.write_operation_batch_size {
		target.write_operation_batch_size = value;
	}
	target
}
fn resolve_indexer(source: &Indexer) -> server::Indexer {
	let mut target = server::Indexer::default();
	if let Some(source) = source.billing_cleanup {
		target.billing_cleanup = resolve_indexer_billing_cleanup(source);
	}
	if let Some(source) = source.cache {
		target.cache = resolve_indexer_cache(source);
	}
	if let Some(source) = source.permission_capture {
		target.permission_capture = resolve_indexer_permission_capture(source);
	}
	if let Some(source) = source.cleaning {
		target.cleaning = resolve_indexer_cleaning(source);
	}
	if let Some(source) = source.database_index_queue {
		target.database_index_queue = resolve_indexer_database_index_queue(source);
	}
	if let Some(source) = source.enqueue {
		target.enqueue = resolve_indexer_enqueue(source);
	}
	if let Some(id) = &source.id {
		target.id = Some(id.clone());
	}
	if let Some(source) = source.log_cache {
		target.log_cache = resolve_indexer_log_cache(source);
	}
	if let Some(source) = source.object_cache_partitions {
		target.object_cache_partitions = resolve_indexer_partitions(source);
	}
	if let Some(source) = source.queue {
		target.queue = resolve_indexer_queue(source);
	}
	if let Some(source) = source.request {
		target.request = resolve_indexer_request(source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(source) = source.updates {
		target.updates = resolve_indexer_updates(source);
	}
	if let Some(source) = source.usage {
		target.usage = resolve_indexer_usage(source);
	}
	if let Some(source) = source.usage_partitions {
		target.usage_partitions = resolve_indexer_partitions(source);
	}
	if let Some(source) = source.writer {
		target.writer = resolve_indexer_writer(source);
	}

	target
}

fn resolve_indexer_enqueue(source: IndexerEnqueue) -> server::IndexerEnqueue {
	let mut target = server::IndexerEnqueue::default();
	if let Some(value) = source.request_size {
		target.request_size = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}

	target
}

fn resolve_indexer_billing_cleanup(source: IndexerBillingCleanup) -> server::IndexerBillingCleanup {
	let mut target = server::IndexerBillingCleanup::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(value) = source.webhook_time_to_live {
		target.webhook_time_to_live = value;
	}

	target
}

fn resolve_indexer_cache(source: IndexerCache) -> server::IndexerCache {
	let mut target = server::IndexerCache::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}

	target
}

fn resolve_indexer_permission_capture(
	source: BoolOr<IndexerPermissionCapture>,
) -> server::IndexerPermissionCapture {
	let mut target = server::IndexerPermissionCapture::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(value) = source.delegation_time_to_live {
			target.delegation_time_to_live = value;
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
		if let Some(value) = source.retry_delay {
			target.retry_delay = value;
		}
	}

	target
}

fn resolve_indexer_cleaning(source: BoolOr<IndexerCleaning>) -> server::IndexerCleaning {
	let mut target = server::IndexerCleaning::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(source) = source.capacity {
			target.capacity = Some(resolve_capacity_threshold(source));
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(source) = source.partitions {
			target.partitions = resolve_indexer_partitions(source);
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}

	target
}

fn resolve_indexer_database_index_queue(
	source: BoolOr<IndexerDatabaseIndexQueue>,
) -> server::IndexerDatabaseIndexQueue {
	let enabled = match source {
		BoolOr::Bool(enabled) => enabled,
		BoolOr::Value(IndexerDatabaseIndexQueue {}) => true,
	};
	server::IndexerDatabaseIndexQueue { enabled }
}

fn resolve_indexer_partitions(source: IndexerPartitions) -> server::IndexerPartitions {
	let mut target = server::IndexerPartitions::default();
	if let Some(value) = source.end {
		target.end = value;
	}
	if let Some(value) = source.start {
		target.start = value;
	}
	target
}

fn resolve_indexer_queue(source: IndexerQueue) -> server::IndexerQueue {
	let mut target = server::IndexerQueue::default();
	if let Some(value) = source.memory {
		target.memory = value;
	}
	target
}

fn resolve_indexer_request(source: IndexerRequest) -> server::IndexerRequest {
	let mut target = server::IndexerRequest::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.wait_concurrency {
		target.wait_concurrency = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(value) = source.response_time_to_live {
		target.response_time_to_live = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.timeout {
		target.timeout = value;
	}
	target
}

fn resolve_indexer_writer(source: IndexerWriter) -> server::IndexerWriter {
	let mut target = server::IndexerWriter::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	target
}

fn resolve_capacity_threshold(source: CapacityThreshold) -> server::CapacityThreshold {
	match source {
		CapacityThreshold::Bytes(source) => {
			server::CapacityThreshold::Bytes(resolve_capacity_threshold_direction(source))
		},
		CapacityThreshold::Ratio(source) => {
			server::CapacityThreshold::Ratio(resolve_capacity_threshold_direction(source))
		},
	}
}

fn resolve_capacity_threshold_direction<T>(
	source: CapacityThresholdDirection<T>,
) -> server::CapacityThresholdDirection<T> {
	match source {
		CapacityThresholdDirection::Above(source) => {
			let threshold = server::CapacityThresholdAbove {
				start_above: source.start_above,
				stop_at: source.stop_at,
			};
			server::CapacityThresholdDirection::Above(threshold)
		},
		CapacityThresholdDirection::Below(source) => {
			let threshold = server::CapacityThresholdBelow {
				start_below: source.start_below,
				stop_at: source.stop_at,
			};
			server::CapacityThresholdDirection::Below(threshold)
		},
	}
}

fn resolve_indexer_log_cache(source: BoolOr<IndexerLogCache>) -> server::IndexerLogCache {
	let mut target = server::IndexerLogCache::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(source) = source.partitions {
			target.partitions = resolve_indexer_partitions(source);
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}
	target
}

fn resolve_indexer_updates(source: IndexerUpdates) -> server::IndexerUpdates {
	let mut target = server::IndexerUpdates::default();
	if let Some(source) = source.permissions {
		target.permissions = resolve_indexer_update(source);
	}
	if let Some(value) = source.max_process_depth {
		target.max_process_depth = value;
	}
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}
	if let Some(source) = source.storage_and_metadata {
		target.storage_and_metadata = resolve_indexer_update(source);
	}
	if let Some(source) = source.usage {
		target.usage = resolve_indexer_update(source);
	}
	target
}

fn resolve_indexer_usage(source: IndexerUsage) -> server::IndexerUsage {
	let mut target = server::IndexerUsage::default();
	if let Some(source) = source.aggregation {
		target.aggregation = resolve_indexer_usage_aggregation(source);
	}
	if let Some(source) = source.expiration {
		target.expiration = resolve_indexer_usage_expiration(source);
	}
	target
}

fn resolve_indexer_usage_aggregation(
	source: BoolOr<IndexerUsageAggregation>,
) -> server::IndexerUsageAggregation {
	let mut target = server::IndexerUsageAggregation::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.concurrency {
			target.concurrency = value;
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}
	target
}

fn resolve_indexer_usage_expiration(
	source: BoolOr<IndexerUsageExpiration>,
) -> server::IndexerUsageExpiration {
	let mut target = server::IndexerUsageExpiration::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.batch_size {
			target.batch_size = value;
		}
		if let Some(value) = source.poll_interval {
			target.poll_interval = value;
		}
	}
	target
}

fn resolve_indexer_update(source: IndexerUpdate) -> server::IndexerUpdate {
	let mut target = server::IndexerUpdate::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(source) = source.partitions {
		target.partitions = resolve_indexer_partitions(source);
	}
	target
}

fn resolve_messenger(source: Messenger) -> tg::Result<server::Messenger> {
	let messenger = match source {
		Messenger::Memory(source) => server::Messenger::Memory(resolve_memory_messenger(source)),
		Messenger::Nats(source) => server::Messenger::Nats(resolve_nats_messenger(source)?),
	};

	Ok(messenger)
}

fn resolve_memory_messenger(source: MemoryMessenger) -> server::MemoryMessenger {
	let mut target = server::MemoryMessenger::default();
	if let Some(value) = source.subscription_capacity {
		target.subscription_capacity = value;
	}
	target
}

fn resolve_nats_messenger(source: NatsMessenger) -> tg::Result<server::NatsMessenger> {
	if source.username.is_some() != source.password.is_some() {
		return Err(tg::error!(
			"the NATS username and password must be provided together"
		));
	}
	let mut target = server::NatsMessenger::default();
	if let Some(value) = source.url {
		target.url = value;
	}
	if let Some(value) = source.credentials {
		target.credentials = Some(value);
	}
	target.password = source.password;
	target.username = source.username;

	Ok(target)
}

fn resolve_object(source: &Object) -> server::Object {
	let mut target = server::Object::default();
	if let Some(source) = source.archive_queue {
		target.archive_queue = resolve_archive_queue(source);
	}
	if let Some(source) = source.cache {
		target.cache = Some(resolve_object_cache(source));
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(source) = source.index_queue {
		target.index_queue = resolve_index_queue(source);
	}
	if let Some(value) = source.put_timeout {
		target.put_timeout = value;
	}
	if let Some(value) = source.queue_checkpoint_interval {
		target.queue_checkpoint_interval = value;
	}
	if let Some(value) = source.queue_recovery_batch_size {
		target.queue_recovery_batch_size = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	if let Some(value) = source.time_to_touch {
		target.time_to_touch = value;
	}

	target
}

fn resolve_object_cache(source: ObjectCache) -> server::ObjectCache {
	let mut target = server::ObjectCache::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(source) = source.capacity {
		target.capacity = resolve_capacity_threshold(source);
	}
	if let Some(value) = source.partition_total {
		target.partition_total = value;
	}
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}

	target
}

fn resolve_archive_queue(source: ArchiveQueue) -> server::ArchiveQueue {
	let mut target = server::ArchiveQueue::default();
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.sequence_reservation_size {
		target.sequence_reservation_size = value;
	}
	target
}

fn resolve_index_queue(source: IndexQueue) -> server::IndexQueue {
	let mut target = server::IndexQueue::default();
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.sequence_reservation_size {
		target.sequence_reservation_size = value;
	}
	target
}

fn resolve_cache(source: Cache) -> tg::Result<server::Cache> {
	let target = match source {
		Cache::Fjall(source) => server::Cache::Fjall(resolve_fjall_cache(source)),
		Cache::Lmdb(source) => server::Cache::Lmdb(resolve_lmdb_cache(source)),
		Cache::Memory(_) => server::Cache::Memory(server::MemoryCache {}),
		Cache::Rocksdb(source) => server::Cache::Rocksdb(resolve_rocksdb_cache(source)),
		Cache::Scylla(source) => server::Cache::Scylla(resolve_scylla_cache(source)?),
	};

	Ok(target)
}

fn resolve_fjall_cache(source: FjallCache) -> server::FjallCache {
	let mut target = server::FjallCache::default();
	if let Some(value) = source.path {
		target.path = value;
	}
	if let Some(value) = source.read_batch_size {
		target.read_batch_size = value;
	}
	if let Some(value) = source.read_channel_capacity {
		target.read_channel_capacity = value;
	}
	if let Some(value) = source.read_concurrency {
		target.read_concurrency = value;
	}
	if let Some(value) = source.write_batch_size {
		target.write_batch_size = value;
	}
	if let Some(value) = source.write_channel_capacity {
		target.write_channel_capacity = value;
	}
	target
}

fn resolve_lmdb_cache(source: LmdbCache) -> server::LmdbCache {
	let mut target = server::LmdbCache::default();
	if let Some(value) = source.map_size {
		target.map_size = value;
	}
	if let Some(value) = source.max_readers {
		target.max_readers = value;
	}
	if let Some(value) = source.path {
		target.path = value;
	}
	if let Some(value) = source.posix_sem_prefix {
		target.posix_sem_prefix = Some(value);
	}
	if let Some(value) = source.read_batch_size {
		target.read_batch_size = value;
	}
	if let Some(value) = source.read_channel_capacity {
		target.read_channel_capacity = value;
	}
	if let Some(value) = source.read_concurrency {
		target.read_concurrency = value;
	}
	if let Some(value) = source.write_batch_size {
		target.write_batch_size = value;
	}
	if let Some(value) = source.write_channel_capacity {
		target.write_channel_capacity = value;
	}
	target
}

fn resolve_rocksdb_cache(source: RocksdbCache) -> server::RocksdbCache {
	let mut target = server::RocksdbCache::default();
	if let Some(value) = source.path {
		target.path = value;
	}
	if let Some(value) = source.read_batch_size {
		target.read_batch_size = value;
	}
	if let Some(value) = source.read_channel_capacity {
		target.read_channel_capacity = value;
	}
	if let Some(value) = source.read_concurrency {
		target.read_concurrency = value;
	}
	if let Some(value) = source.write_batch_size {
		target.write_batch_size = value;
	}
	if let Some(value) = source.write_channel_capacity {
		target.write_channel_capacity = value;
	}
	target
}

fn resolve_scylla_cache(source: ScyllaCache) -> tg::Result<server::ScyllaCache> {
	let addr = required(source.addr, "cache.addr")?;
	let capacity = source
		.capacity
		.map(resolve_scylla_cache_capacity)
		.transpose()?;
	let keyspace = required(source.keyspace, "cache.keyspace")?;
	let speculative_execution = source
		.speculative_execution
		.map(resolve_scylla_cache_speculative_execution)
		.transpose()?;
	let mut target = server::ScyllaCache {
		addr,
		capacity,
		connections: source.connections,
		keyspace,
		password: source.password,
		speculative_execution,
		username: source.username,
		..server::ScyllaCache::default()
	};
	if let Some(value) = source.get_by_positions_batch_size {
		target.get_by_positions_batch_size = value;
	}
	if let Some(value) = source.keepalive {
		target.keepalive = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.partition_offset {
		target.partition_offset = value;
	}

	Ok(target)
}

fn resolve_scylla_cache_capacity(
	source: ScyllaCacheCapacity,
) -> tg::Result<server::ScyllaCacheCapacity> {
	let target = match source {
		ScyllaCacheCapacity::Prometheus(source) => {
			let available_query =
				required(source.available_query, "cache.capacity.available_query")?;
			let total_query = required(source.total_query, "cache.capacity.total_query")?;
			let url = required(source.url, "cache.capacity.url")?;
			let mut target = server::ScyllaCachePrometheusCapacity {
				available_query,
				total_query,
				url,
				..server::ScyllaCachePrometheusCapacity::default()
			};
			if let Some(value) = source.time_to_live {
				target.time_to_live = value;
			}
			server::ScyllaCacheCapacity::Prometheus(target)
		},
	};

	Ok(target)
}

fn resolve_scylla_cache_speculative_execution(
	source: ScyllaCacheSpeculativeExecution,
) -> tg::Result<server::ScyllaCacheSpeculativeExecution> {
	let target = match source {
		ScyllaCacheSpeculativeExecution::Percentile(source) => {
			let source = resolve_scylla_cache_percentile_speculative_execution(source)?;
			server::ScyllaCacheSpeculativeExecution::Percentile(source)
		},
		ScyllaCacheSpeculativeExecution::Simple(source) => {
			let source = resolve_scylla_cache_simple_speculative_execution(source)?;
			server::ScyllaCacheSpeculativeExecution::Simple(source)
		},
	};

	Ok(target)
}

fn resolve_scylla_cache_percentile_speculative_execution(
	source: ScyllaCachePercentileSpeculativeExecution,
) -> tg::Result<server::ScyllaCachePercentileSpeculativeExecution> {
	let max_retry_count = required(
		source.max_retry_count,
		"cache.speculative_execution.max_retry_count",
	)?;
	let percentile = required(source.percentile, "cache.speculative_execution.percentile")?;
	let target = server::ScyllaCachePercentileSpeculativeExecution {
		max_retry_count,
		percentile,
	};

	Ok(target)
}

fn resolve_scylla_cache_simple_speculative_execution(
	source: ScyllaCacheSimpleSpeculativeExecution,
) -> tg::Result<server::ScyllaCacheSimpleSpeculativeExecution> {
	let max_retry_count = required(
		source.max_retry_count,
		"cache.speculative_execution.max_retry_count",
	)?;
	let retry_interval = required(
		source.retry_interval,
		"cache.speculative_execution.retry_interval",
	)?;
	let target = server::ScyllaCacheSimpleSpeculativeExecution {
		max_retry_count,
		retry_interval,
	};

	Ok(target)
}

fn resolve_process(source: Process) -> server::Process {
	let mut target = server::Process::default();
	if let Some(value) = source.children_wakeup_interval {
		target.children_wakeup_interval = value;
	}
	if let Some(value) = source.control_channel_capacity {
		target.control_channel_capacity = value;
	}
	if let Some(source) = source.control_service {
		resolve_service(source, &mut target.control_service);
	}
	if let Some(value) = source.default_children_page_size {
		target.default_children_page_size = value;
	}
	if let Some(value) = source.default_log_read_size {
		target.default_log_read_size = value;
	}
	if let Some(value) = source.id_proof_window {
		target.id_proof_window = value;
	}
	if let Some(value) = source.local_control_channel_capacity {
		target.local_control_channel_capacity = value;
	}
	if let Some(value) = source.sync_channel_capacity {
		target.sync_channel_capacity = value;
	}
	if let Some(source) = source.attach {
		if let Some(value) = source.high_priority_channel_capacity {
			target.attach.high_priority_channel_capacity = value;
		}
		if let Some(value) = source.low_priority_channel_capacity {
			target.attach.low_priority_channel_capacity = value;
		}
		if let Some(value) = source.max_operations {
			target.attach.max_operations = value;
		}
		if let Some(value) = source.spawn_channel_capacity {
			target.attach.spawn_channel_capacity = value;
		}
		if let Some(value) = source.max_pending_messages {
			target.attach.max_pending_messages = value;
		}
		if let Some(value) = source.max_unacknowledged_responses {
			target.attach.max_unacknowledged_responses = value;
		}
		if let Some(source) = source.service {
			resolve_service(source, &mut target.attach.service);
		}
	}
	if let Some(source) = source.control {
		target.control = resolve_client_process_control(source);
	}
	if let Some(value) = source.log_cache_partition_total {
		target.log_cache_partition_total = value;
	}
	if let Some(value) = source.log_time_to_live {
		target.log_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(source) = source.push_retry {
		target.push_retry = resolve_retry_with_default(source, target.push_retry);
	}
	if let Some(source) = source.spawn {
		target.spawn = resolve_spawn(source);
	}
	if let Some(value) = source.status_wakeup_interval {
		target.status_wakeup_interval = value;
	}
	if let Some(source) = source.stdio_log_batch {
		if let Some(value) = source.channel_capacity {
			target.stdio_log_batch.channel_capacity = value;
		}
		if let Some(value) = source.max_chunks {
			target.stdio_log_batch.max_chunks = value;
		}
		if let Some(value) = source.max_size {
			target.stdio_log_batch.max_size = value;
		}
	}
	if let Some(source) = source.stdio_open_retry {
		target.stdio_open_retry = resolve_retry_with_default(source, target.stdio_open_retry);
	}
	if let Some(value) = source.stdio_open_timeout {
		target.stdio_open_timeout = value;
	}
	if let Some(source) = source.stdio_relay {
		if let Some(value) = source.ack_delay {
			target.stdio_relay.ack_delay = value;
		}
		if let Some(value) = source.ack_threshold {
			target.stdio_relay.ack_threshold = value;
		}
		if let Some(value) = source.max_retransmits {
			target.stdio_relay.max_retransmits = value;
		}
		if let Some(value) = source.message_overhead {
			target.stdio_relay.message_overhead = value;
		}
		if let Some(value) = source.timeout {
			target.stdio_relay.timeout = value;
		}
		if let Some(value) = source.window {
			target.stdio_relay.window = value;
		}
	}
	if let Some(source) = source.stdio_relay_retry {
		target.stdio_relay_retry = resolve_retry_with_default(source, target.stdio_relay_retry);
	}
	if let Some(value) = source.stdio_retire_timeout {
		target.stdio_retire_timeout = value;
	}
	if let Some(value) = source.stdio_wakeup_interval {
		target.stdio_wakeup_interval = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	if let Some(value) = source.time_to_touch {
		target.time_to_touch = value;
	}
	target
}

fn resolve_spawn(source: Spawn) -> server::Spawn {
	let mut target = server::Spawn::default();
	if let Some(value) = source.authorization_batch_size {
		target.authorization_batch_size = value;
	}
	if let Some(value) = source.create_delay {
		target.create_delay = value;
	}
	target.host = source.host;
	target
}

fn resolve_pagination(source: Pagination) -> server::Pagination {
	let mut target = server::Pagination::default();
	if let Some(value) = source.default_limit {
		target.default_limit = value;
	}
	if let Some(value) = source.max_limit {
		target.max_limit = value;
	}
	target
}

pub(crate) fn resolve_progress(source: Progress) -> server::Progress {
	let mut target = server::Progress::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.interval {
		target.interval = value;
	}
	target
}

fn resolve_read(source: Read) -> server::Read {
	let mut target = server::Read::default();
	if let Some(value) = source.default_size {
		target.default_size = value;
	}
	if let Some(value) = source.index_batch_size {
		target.index_batch_size = value;
	}
	target
}

fn resolve_region(source: Region) -> tg::Result<server::Region> {
	let name = required(source.name, "regions[].name")?;
	let reconnect = source.reconnect.map(resolve_reconnect).transpose()?;
	let retry = source.retry.map(resolve_retry).transpose()?;
	let url = required(source.url, "regions[].url")?;
	let target = server::Region {
		name,
		reconnect,
		retry,
		url,
	};

	Ok(target)
}

pub(crate) fn resolve_reconnect(source: Reconnect) -> tg::Result<server::Reconnect> {
	let backoff = required(source.backoff, "reconnect.backoff")?;
	let jitter = required(source.jitter, "reconnect.jitter")?;
	let max_delay = required(source.max_delay, "reconnect.max_delay")?;
	let max_retries = required(source.max_retries, "reconnect.max_retries")?;
	let target = server::Reconnect {
		backoff,
		jitter,
		max_delay,
		max_retries,
	};

	Ok(target)
}

fn resolve_reconnect_with_default(
	source: Reconnect,
	mut target: server::Reconnect,
) -> server::Reconnect {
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

pub(crate) fn resolve_retry(source: Retry) -> tg::Result<server::Retry> {
	let backoff = required(source.backoff, "retry.backoff")?;
	let jitter = required(source.jitter, "retry.jitter")?;
	let max_delay = required(source.max_delay, "retry.max_delay")?;
	let max_retries = required(source.max_retries, "retry.max_retries")?;
	let target = server::Retry {
		backoff,
		jitter,
		max_delay,
		max_retries,
	};

	Ok(target)
}

fn resolve_service(source: Service, target: &mut tangram_messenger::service::Options) {
	if let Some(value) = source.attempt_time_to_live {
		target.attempt_time_to_live = value;
	}
	if let Some(value) = source.heartbeat_interval {
		target.heartbeat_interval = value;
	}
	if let Some(value) = source.idle_timeout {
		target.idle_timeout = value;
	}
	if let Some(value) = source.recovery_timeout {
		target.recovery_timeout = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	if let Some(value) = source.retry_interval {
		target.retry_interval = value;
	}
}

fn resolve_retry_with_default(source: Retry, mut target: server::Retry) -> server::Retry {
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

fn resolve_remote(source: Remote) -> tg::Result<server::Remote> {
	let token = source.token;
	let trusted = source.trusted.unwrap_or_default();
	let url = required(source.url, "remotes.*.url")?;
	let target = server::Remote {
		token,
		trusted,
		url,
	};

	Ok(target)
}

fn resolve_server_client(source: &ServerClient) -> server::Client {
	let mut target = server::Client::default();
	if let Some(pool) = &source.pool {
		target.pool = resolve_client_pool(pool);
	}
	target
}

fn resolve_remote_cache(source: RemoteCache) -> server::RemoteCache {
	let mut target = server::RemoteCache::default();
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	target
}

fn resolve_runner(source: Runner) -> tg::Result<server::Runner> {
	// Create the default runner configuration.
	let mut target = server::Runner::default();

	// Apply the capacity and channel settings.
	if let Some(value) = source.cpu_affinity {
		target.cpu_affinity = value;
	}
	if let Some(value) = source.control_channel_capacity {
		target.control_channel_capacity = value;
	}
	if let Some(value) = source.storage {
		target.storage = Some(value);
	}
	if let Some(value) = source.overcommit {
		target.overcommit = value;
	}
	if let Some(value) = source.log_buffer_size {
		target.log_buffer_size = value;
	}
	if let Some(value) = source.log_channel_capacity {
		target.log_channel_capacity = value;
	}
	if let Some(value) = source.process_control_channel_capacity {
		target.process_control_channel_capacity = value;
	}
	if let Some(value) = source.progress_channel_capacity {
		target.progress_channel_capacity = value;
	}
	if let Some(value) = source.sandbox_channel_capacity {
		target.sandbox_channel_capacity = value;
	}
	if let Some(value) = source.memory_sampling_interval {
		target.memory_sampling_interval = value;
	}

	// Resolve the backend and resource settings.
	if let Some(source) = source.backend {
		target.backend = resolve_runner_backend(source)?;
	}
	if let Some(source) = source.resources {
		target.resources = resolve_runner_resources(&source)?;
	}
	if let Some(source) = source.javascript {
		target.javascript = resolve_javascript(source);
	}

	// Apply the runner lifecycle settings.
	if let Some(value) = source.heartbeat_interval {
		target.heartbeat_interval = value;
	}
	if let Some(value) = source.process_state_time_to_live {
		target.process_state_time_to_live = value;
	}
	if let Some(value) = source.progress_log_delay {
		target.progress_log_delay = value;
	}
	if let Some(value) = source.progress_log_interval {
		target.progress_log_interval = value;
	}
	if let Some(value) = source.progress_update_interval {
		target.progress_update_interval = value;
	}
	if let Some(value) = source.push_drain_timeout {
		target.push_drain_timeout = value;
	}
	if let Some(value) = source.restart_delay {
		target.restart_delay = value;
	}
	if let Some(value) = source.sandbox_pool_size {
		target.sandbox_pool_size = Some(value);
	}
	if let Some(value) = source.sandboxes {
		target.sandboxes = Some(value);
	}
	if let Some(value) = source.sandbox_state_time_to_live {
		target.sandbox_state_time_to_live = value;
	}
	if let Some(value) = source.scheduler_time_to_live {
		target.scheduler_time_to_live = value;
	}
	if let Some(value) = source.stdio_buffer_chunks {
		target.stdio_buffer_chunks = value;
	}
	if let Some(value) = source.stdio_buffer_size {
		target.stdio_buffer_size = value;
	}
	if let Some(value) = source.stdio_drain_timeout {
		target.stdio_drain_timeout = value;
	}
	if let Some(value) = source.stdio_drained_time_to_live {
		target.stdio_drained_time_to_live = value;
	}
	if let Some(value) = source.stopped_sandbox_interval {
		target.stopped_sandbox_interval = value;
	}
	if let Some(value) = source.stopped_sandbox_report_batch_size {
		target.stopped_sandbox_report_batch_size = value;
	}
	if let Some(value) = source.cpus {
		target.cpus = Some(value);
	}
	if let Some(value) = source.id {
		target.id = Some(value);
	}
	if let Some(value) = source.memory {
		target.memory = Some(value);
	}
	if let Some(value) = source.remotes {
		target.remotes = Some(resolve_runner_remotes(value)?);
	}
	if let Some(value) = source.token {
		target.token = Some(value);
	}

	Ok(target)
}

fn resolve_runner_remotes(
	source: RunnerRemotes,
) -> tg::Result<BTreeMap<String, server::RunnerRemote>> {
	let target = match source {
		RunnerRemotes::Bool(false) => BTreeMap::new(),
		RunnerRemotes::Bool(true) => {
			let remote = server::RunnerRemote::Name("default".to_owned());
			BTreeMap::from([("default".to_owned(), remote)])
		},
		RunnerRemotes::List(names) => names
			.into_iter()
			.map(|name| (name.clone(), server::RunnerRemote::Name(name)))
			.collect(),
		RunnerRemotes::Map(remotes) => remotes
			.into_iter()
			.map(|(name, remote)| {
				let remote = match remote {
					RunnerRemote::Name(source) => server::RunnerRemote::Name(source),
					RunnerRemote::Remote(remote) => {
						server::RunnerRemote::Remote(resolve_remote(remote)?)
					},
				};
				Ok((name, remote))
			})
			.collect::<tg::Result<_>>()?,
		RunnerRemotes::Name(name) => {
			let remote = server::RunnerRemote::Name(name);
			BTreeMap::from([("default".to_owned(), remote)])
		},
	};

	Ok(target)
}

fn resolve_runner_backend(source: RunnerBackend) -> tg::Result<server::RunnerBackend> {
	let backend = match source {
		RunnerBackend::Builtin(source) => {
			let ids = match (source.uid_map, source.gid_map) {
				(Some(uid), Some(gid)) => server::Ids::Mapped(server::IdMaps {
					gid: resolve_runner_id_map(gid, "/usr/bin/newgidmap"),
					uid: resolve_runner_id_map(uid, "/usr/bin/newuidmap"),
				}),
				(None, None) if source.subordinate_ids.unwrap_or(true) => server::Ids::Detect,
				(None, None) => server::Ids::Single,
				(Some(_), None) | (None, Some(_)) => {
					return Err(tg::error!(
						"builtin uid and gid maps must be configured together"
					));
				},
			};
			let config = server::BuiltinBackend {
				harden: source.harden.unwrap_or_default(),
				ids,
				max_filesystem_inodes: source.max_filesystem_inodes,
				max_filesystem_size: source.max_filesystem_size,
				max_open_files: source.max_open_files,
				seccomp: source.seccomp,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Builtin(config)
		},
		RunnerBackend::Bubblewrap(source) => {
			let config = server::BubblewrapBackend {
				harden: source.harden.unwrap_or_default(),
				max_filesystem_inodes: source.max_filesystem_inodes,
				max_filesystem_size: source.max_filesystem_size,
				max_open_files: source.max_open_files,
				path: source.path.unwrap_or_else(|| "bwrap".into()),
				seccomp: source.seccomp,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Bubblewrap(config)
		},
		RunnerBackend::CloudHypervisor(source) => {
			server::RunnerBackend::CloudHypervisor(resolve_cloud_hypervisor_backend(source)?)
		},
		RunnerBackend::Gvisor(source) => {
			let config = server::GvisorBackend {
				harden: source.harden.unwrap_or_default(),
				max_filesystem_inodes: source.max_filesystem_inodes,
				max_filesystem_size: source.max_filesystem_size,
				max_open_files: source.max_open_files,
				path: source.path.unwrap_or_else(|| "runsc".into()),
				platform: source.platform,
				storage_limits: source.storage_limits.unwrap_or_default(),
			};
			server::RunnerBackend::Gvisor(config)
		},
		RunnerBackend::Seatbelt {} => server::RunnerBackend::Seatbelt,
	};
	Ok(backend)
}

fn resolve_runner_resources(source: &RunnerResources) -> tg::Result<server::RunnerResources> {
	let filesystem_project_ids = source
		.filesystem_project_ids
		.map(resolve_filesystem_project_ids)
		.transpose()?
		.unwrap_or_default();
	let target = server::RunnerResources {
		filesystem_project_ids,
		max_duration: source.max_duration,
		max_pids: source.max_pids,
	};
	Ok(target)
}

fn resolve_runner_id_map(source: IdMap, helper: &str) -> server::IdMap {
	server::IdMap {
		count: source.count.unwrap_or(65_536),
		helper: source.helper.unwrap_or_else(|| helper.into()),
		host: source.host,
	}
}

fn resolve_filesystem_project_ids(
	source: FilesystemProjectIds,
) -> tg::Result<server::FilesystemProjectIds> {
	let count = required(
		source.count,
		"runner.resources.filesystem_project_ids.count",
	)?;
	let start = required(
		source.start,
		"runner.resources.filesystem_project_ids.start",
	)?;
	let target = server::FilesystemProjectIds { count, start };
	Ok(target)
}

fn resolve_javascript(source: JavaScript) -> server::JavaScript {
	let mut target = server::JavaScript::default();
	if let Some(value) = source.engine {
		target.engine = resolve_javascript_engine(value);
	}
	target
}

fn resolve_javascript_engine(source: JavaScriptEngine) -> server::JavaScriptEngine {
	match source {
		JavaScriptEngine::Auto => server::JavaScriptEngine::Auto,
		JavaScriptEngine::QuickJs => server::JavaScriptEngine::QuickJs,
		JavaScriptEngine::V8 => server::JavaScriptEngine::V8,
	}
}

fn resolve_scheduler(source: &Scheduler) -> server::Scheduler {
	let mut target = server::Scheduler::default();
	target.id.clone_from(&source.id);
	if let Some(value) = &source.hosts {
		target.hosts.clone_from(value);
	}
	if let Some(source) = source.cache {
		target.cache = resolve_scheduler_cache(source);
	}
	if let Some(source) = source.request {
		target.request = resolve_scheduler_request(source);
	}
	if let Some(value) = source.restart_delay {
		target.restart_delay = value;
	}
	if let Some(value) = source.queue_capacity {
		target.queue_capacity = value;
	}
	if let Some(source) = source.offer_retry {
		target.offer_retry = resolve_retry_with_default(source, target.offer_retry);
	}
	if let Some(value) = source.offer_timeout {
		target.offer_timeout = value;
	}
	if let Some(value) = source.default_cpu {
		target.default_cpu = value;
	}
	if let Some(value) = source.default_memory {
		target.default_memory = value;
	}
	if let Some(value) = source.default_storage {
		target.default_storage = value;
	}
	if let Some(value) = source.unplaceable_timeout {
		target.unplaceable_timeout = value.into_option().map(|value| value.0);
	}
	if let Some(value) = source.max_offer_failures {
		target.max_offer_failures = value;
	}
	if let Some(value) = source.max_offers {
		target.max_offers = value;
	}
	if let Some(value) = source.max_offers_per_runner {
		target.max_offers_per_runner = value;
	}
	if let Some(value) = source.owner_ancestors_time_to_live {
		target.owner_ancestors_time_to_live = value;
	}
	if let Some(value) = source.runner_time_to_live {
		target.runner_time_to_live = value;
	}
	target
}

fn resolve_scheduler_cache(source: SchedulerCache) -> server::SchedulerCache {
	let mut target = server::SchedulerCache::default();
	if let Some(value) = source.poll_interval {
		target.poll_interval = value;
	}

	target
}

fn resolve_scheduler_request(source: SchedulerRequest) -> server::SchedulerRequest {
	let mut target = server::SchedulerRequest::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.response_time_to_live {
		target.response_time_to_live = value;
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(value) = source.timeout {
		target.timeout = value;
	}

	target
}

fn resolve_sandbox(source: Sandbox) -> tg::Result<server::Sandbox> {
	// Create the default sandbox configuration.
	let mut target = server::Sandbox::default();

	// Apply the configured sandbox settings.
	if let Some(value) = source.build_attempts {
		target.build_attempts = value;
	}
	if let Some(value) = source.cgroup_cleanup_interval {
		target.cgroup_cleanup_interval = value;
	}
	if let Some(value) = source.cgroup_cleanup_timeout {
		target.cgroup_cleanup_timeout = value;
	}
	if let Some(value) = source.connect_timeout {
		target.connect_timeout = value;
	}
	if let Some(value) = source.control_channel_capacity {
		target.control_channel_capacity = value;
	}
	if let Some(source) = source.control_service {
		resolve_service(source, &mut target.control_service);
	}
	if let Some(value) = source.default_processes_page_size {
		target.default_processes_page_size = value;
	}
	if let Some(value) = source.http2 {
		let value = value.resolve();
		value
			.validate()
			.map_err(|error| tg::error!(source = error, "invalid sandbox HTTP/2 configuration"))?;
		target.http2 = value;
	}
	if let Some(value) = source.id_proof_window {
		target.id_proof_window = value;
	}
	if let Some(source) = source.network {
		target.network = resolve_sandbox_network(source);
	}
	if let Some(value) = source.nice {
		target.nice = value;
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(value) = source.process_permission_time_to_live {
		target.process_permission_time_to_live = value;
	}
	if let Some(value) = source.process_permission_time_to_touch {
		target.process_permission_time_to_touch = value;
	}
	if let Some(value) = source.processes_wakeup_interval {
		target.processes_wakeup_interval = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	if let Some(value) = source.shutdown_timeout {
		target.shutdown_timeout = value;
	}
	if let Some(value) = source.status_wakeup_interval {
		target.status_wakeup_interval = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}

	Ok(target)
}

fn resolve_cloud_hypervisor_backend(
	source: CloudHypervisorBackend,
) -> tg::Result<server::CloudHypervisorBackend> {
	let dax = match source.dax {
		Some(source) => resolve_bool_or(source, |source| Ok(resolve_dax(source)))?,
		None => Some(server::Dax::default()),
	};
	let kernel_path = required(source.kernel_path, "runner.backend.kernel_path")?;
	let default = server::CloudHypervisorBackend::default();
	let target = server::CloudHypervisorBackend {
		cloud_hypervisor_path: source.cloud_hypervisor_path,
		dax,
		kernel_path,
		listener_port: source.listener_port.unwrap_or(default.listener_port),
		max_cpu: source.max_cpu.unwrap_or(default.max_cpu),
		max_memory: source.max_memory.unwrap_or(default.max_memory),
		network_interface_timeout: source
			.network_interface_timeout
			.unwrap_or(default.network_interface_timeout),
		ready_timeout: source.ready_timeout.unwrap_or(default.ready_timeout),
		serial_connect_interval: source
			.serial_connect_interval
			.unwrap_or(default.serial_connect_interval),
		serial_connect_timeout: source
			.serial_connect_timeout
			.unwrap_or(default.serial_connect_timeout),
		snapshot: source.snapshot,
		snapshot_cpu: source.snapshot_cpu.unwrap_or(default.snapshot_cpu),
		snapshot_memory: source.snapshot_memory.unwrap_or(default.snapshot_memory),
	};

	Ok(target)
}

fn resolve_dax(source: Dax) -> server::Dax {
	let mut target = server::Dax::default();
	if let Some(value) = source.window_size {
		target.window_size = value;
	}
	target
}

fn resolve_sandbox_network(source: SandboxNetwork) -> server::SandboxNetwork {
	let mut target = server::SandboxNetwork::default();
	if let Some(value) = source.dns {
		target.dns = value;
	}
	if let Some(value) = source.firewall {
		target.firewall = resolve_sandbox_network_firewall(value);
	}
	if let Some(value) = source.ip_ranges {
		target.ip_ranges = value;
	}
	if let Some(value) = source.startup_timeout {
		target.startup_timeout = value;
	}
	target
}

fn resolve_sandbox_network_firewall(
	source: SandboxNetworkFirewall,
) -> server::SandboxNetworkFirewall {
	match source {
		SandboxNetworkFirewall::Iptables => server::SandboxNetworkFirewall::Iptables,
		SandboxNetworkFirewall::Nft => server::SandboxNetworkFirewall::Nft,
	}
}

fn resolve_sync(source: &SyncOptions) -> server::Sync {
	let mut target = server::Sync::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.message_channel_capacity {
		target.message_channel_capacity = value;
	}
	if let Some(value) = source.push_channel_capacity {
		target.push_channel_capacity = value;
	}
	if let Some(source) = source.get {
		target.get = resolve_sync_get(&source);
	}
	if let Some(source) = source.put {
		target.put = resolve_sync_put(&source);
	}
	if let Some(source) = source.retry {
		target.retry = resolve_retry_with_default(source, target.retry);
	}
	if let Some(source) = source.service {
		resolve_service(source, &mut target.service);
	}
	if let Some(value) = source.metadata_poll_interval {
		target.metadata_poll_interval = value;
	}
	if let Some(value) = source.progress_interval {
		target.progress_interval = value;
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(value) = source.max_frame_size {
		target.max_frame_size = value;
	}
	target
}

fn resolve_sync_get(source: &SyncGet) -> server::SyncGet {
	let mut target = server::SyncGet::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(source) = source.checkout {
		target.checkout = resolve_sync_get_checkout(source);
	}
	if let Some(value) = source.checkout_pointers {
		target.checkout_pointers = value;
	}
	if let Some(source) = source.database {
		target.database = resolve_sync_get_database(source);
	}
	if let Some(source) = source.index {
		target.index = resolve_sync_get_index(source);
	}
	if let Some(source) = source.queue {
		target.queue = resolve_sync_get_queue(source);
	}
	if let Some(source) = source.store {
		target.store = resolve_sync_get_store(&source);
	}
	target
}

fn resolve_sync_get_checkout(source: SyncGetCheckout) -> server::SyncGetCheckout {
	let mut target = server::SyncGetCheckout::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.max_read_handles {
		target.max_read_handles = value;
	}
	if let Some(value) = source.max_write_handles {
		target.max_write_handles = value;
	}
	target
}

fn resolve_sync_get_database(source: SyncGetDatabase) -> server::SyncGetDatabase {
	let mut target = server::SyncGetDatabase::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	target
}

fn resolve_sync_get_index(source: SyncGetIndex) -> server::SyncGetIndex {
	let mut target = server::SyncGetIndex::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_queue(source: SyncGetQueue) -> server::SyncGetQueue {
	let mut target = server::SyncGetQueue::default();
	if let Some(value) = source.checkout_batch_size {
		target.checkout_batch_size = value;
	}
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_store(source: &SyncGetStore) -> server::SyncGetStore {
	let mut target = server::SyncGetStore::default();
	if let Some(source) = source.fjall {
		target.fjall = resolve_sync_get_store_object(source, target.fjall);
	}
	if let Some(source) = source.lmdb {
		target.lmdb = resolve_sync_get_store_object(source, target.lmdb);
	}
	if let Some(source) = source.memory {
		target.memory = resolve_sync_get_store_object(source, target.memory);
	}
	if let Some(source) = source.rocksdb {
		target.rocksdb = resolve_sync_get_store_object(source, target.rocksdb);
	}
	if let Some(source) = source.scylla {
		target.scylla = resolve_sync_get_store_object(source, target.scylla);
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_get_store_object(
	source: SyncGetStoreObject,
	mut target: server::SyncGetStoreObject,
) -> server::SyncGetStoreObject {
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.object_max_batch {
		target.object_max_batch = value;
	}
	if let Some(value) = source.object_max_bytes {
		target.object_max_bytes = value;
	}
	target
}

fn resolve_sync_put(source: &SyncPut) -> server::SyncPut {
	let mut target = server::SyncPut::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(source) = source.index {
		target.index = resolve_sync_put_index(source);
	}
	if let Some(source) = source.queue {
		target.queue = resolve_sync_put_queue(source);
	}
	if let Some(source) = source.resolve {
		target.resolve = resolve_sync_put_resolve(source);
	}
	if let Some(source) = source.store {
		target.store = resolve_sync_put_store(source);
	}
	target
}

fn resolve_sync_put_index(source: SyncPutIndex) -> server::SyncPutIndex {
	let mut target = server::SyncPutIndex::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_put_queue(source: SyncPutQueue) -> server::SyncPutQueue {
	let mut target = server::SyncPutQueue::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_sync_put_resolve(source: SyncPutResolve) -> server::SyncPutResolve {
	let mut target = server::SyncPutResolve::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.batch_timeout {
		target.batch_timeout = value;
	}
	target
}

fn resolve_sync_put_store(source: SyncPutStore) -> server::SyncPutStore {
	let mut target = server::SyncPutStore::default();
	if let Some(value) = source.object_batch_size {
		target.object_batch_size = value;
	}
	if let Some(value) = source.object_batch_timeout {
		target.object_batch_timeout = value;
	}
	if let Some(value) = source.object_concurrency {
		target.object_concurrency = value;
	}
	if let Some(value) = source.process_batch_size {
		target.process_batch_size = value;
	}
	if let Some(value) = source.process_batch_timeout {
		target.process_batch_timeout = value;
	}
	if let Some(value) = source.process_concurrency {
		target.process_concurrency = value;
	}
	target
}

fn resolve_usage(source: BoolOr<Usage>) -> tg::Result<server::Usage> {
	let mut target = server::Usage::default();
	let (enabled, source) = match source {
		BoolOr::Bool(enabled) => (enabled, None),
		BoolOr::Value(source) => (true, Some(source)),
	};
	target.enabled = enabled;
	if let Some(source) = source {
		if let Some(value) = source.day_time_to_live {
			target.day_time_to_live = value;
		}
		if let Some(value) = source.delta_time_to_live {
			target.delta_time_to_live = value;
		}
		if let Some(value) = source.hour_time_to_live {
			target.hour_time_to_live = value;
		}
		if let Some(value) = source.month_time_to_live {
			target.month_time_to_live = value;
		}
		if let Some(value) = source.week_time_to_live {
			target.week_time_to_live = value;
		}
	}
	target.validate()?;

	Ok(target)
}

fn resolve_vfs(source: Vfs) -> server::Vfs {
	let mut target = server::Vfs::default();
	if let Some(value) = source.directory_snapshot_cache_capacity {
		target.directory_snapshot_cache_capacity = value;
	}
	if let Some(value) = source.directory_snapshot_read_entry_limit {
		target.directory_snapshot_read_entry_limit = value;
	}
	if let Some(source) = source.fuse {
		target.fuse = resolve_vfs_fuse(source);
	}
	if let Some(value) = source.io {
		target.io = resolve_vfs_io(value);
	}
	if let Some(value) = source.kind {
		target.kind = resolve_vfs_kind(value);
	}
	if let Some(source) = source.nfs {
		target.nfs = resolve_vfs_nfs(source);
	}
	if let Some(value) = source.passthrough {
		target.passthrough = resolve_vfs_passthrough(value);
	}
	if let Some(value) = source.sqpoll {
		target.sqpoll = value;
	}
	if let Some(value) = source.app_group_identifier {
		target.app_group_identifier = Some(value);
	}
	target
}

fn resolve_vfs_fuse(source: VfsFuse) -> server::VfsFuse {
	let mut target = server::VfsFuse::default();
	if let Some(value) = source.io_uring_completion_batch_size {
		target.io_uring_completion_batch_size = value;
	}
	if let Some(value) = source.io_uring_max_retired_slots_per_worker {
		target.io_uring_max_retired_slots_per_worker = value;
	}
	if let Some(value) = source.io_uring_max_slots_per_queue {
		target.io_uring_max_slots_per_queue = value;
	}
	if let Some(value) = source.io_uring_max_worker_count {
		target.io_uring_max_worker_count = value;
	}
	if let Some(value) = source.io_uring_payload_memory_budget {
		target.io_uring_payload_memory_budget = value;
	}
	if let Some(value) = source.io_uring_startup_timeout {
		target.io_uring_startup_timeout = value;
	}
	if let Some(value) = source.max_write {
		target.max_write = value;
	}
	if let Some(value) = source.mount_ready_timeout {
		target.mount_ready_timeout = value;
	}
	if let Some(value) = source.read_write_async_concurrency {
		target.read_write_async_concurrency = value;
	}
	if let Some(value) = source.read_write_async_queue_depth {
		target.read_write_async_queue_depth = value;
	}
	if let Some(value) = source.read_write_max_reader_count {
		target.read_write_max_reader_count = value;
	}
	if let Some(value) = source.sqpoll_entries {
		target.sqpoll_entries = value;
	}
	if let Some(value) = source.sqpoll_idle {
		target.sqpoll_idle = value;
	}
	target
}

fn resolve_vfs_io(source: VfsIo) -> server::VfsIo {
	match source {
		VfsIo::Auto => server::VfsIo::Auto,
		VfsIo::IoUring => server::VfsIo::IoUring,
		VfsIo::ReadWrite => server::VfsIo::ReadWrite,
	}
}

fn resolve_vfs_kind(source: VfsKind) -> server::VfsKind {
	match source {
		VfsKind::Auto => server::VfsKind::Auto,
		VfsKind::Fskit => server::VfsKind::Fskit,
		VfsKind::Fuse => server::VfsKind::Fuse,
		VfsKind::Nfs => server::VfsKind::Nfs,
	}
}

fn resolve_vfs_nfs(source: VfsNfs) -> server::VfsNfs {
	let mut target = server::VfsNfs::default();
	if let Some(value) = source.host {
		target.host = value;
	}
	if let Some(value) = source.lease_reaper_interval {
		target.lease_reaper_interval = value;
	}
	if let Some(value) = source.lease_time {
		target.lease_time = value;
	}
	if let Some(value) = source.max_array_length {
		target.max_array_length = value;
	}
	if let Some(value) = source.max_compound_operations {
		target.max_compound_operations = value;
	}
	if let Some(value) = source.max_connections {
		target.max_connections = value;
	}
	if let Some(value) = source.max_global_in_flight_requests {
		target.max_global_in_flight_requests = value;
	}
	if let Some(value) = source.max_in_flight_requests_per_connection {
		target.max_in_flight_requests_per_connection = value;
	}
	if let Some(value) = source.max_name_length {
		target.max_name_length = value;
	}
	if let Some(value) = source.max_pending_responses {
		target.max_pending_responses = value;
	}
	if let Some(value) = source.max_read_size {
		target.max_read_size = value;
	}
	if let Some(value) = source.max_record_size {
		target.max_record_size = value;
	}
	if let Some(value) = source.port {
		target.port = value;
	}
	if let Some(value) = source.readdir_concurrency {
		target.readdir_concurrency = value;
	}
	target
}

fn resolve_vfs_passthrough(source: VfsPassthrough) -> server::VfsPassthrough {
	match source {
		VfsPassthrough::Auto => server::VfsPassthrough::Auto,
		VfsPassthrough::Disabled => server::VfsPassthrough::Disabled,
		VfsPassthrough::Required => server::VfsPassthrough::Required,
	}
}

fn resolve_watch(source: Watch) -> server::Watch {
	let mut target = server::Watch::default();
	if let Some(value) = source.channel_capacity {
		target.channel_capacity = value;
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	target
}

fn resolve_write(source: Write) -> server::Write {
	let mut target = server::Write::default();
	if let Some(value) = source.checkout_pointers {
		target.checkout_pointers = value;
	}
	target
}

fn resolve_bool_or<T, U>(
	source: BoolOr<T>,
	resolve: impl FnOnce(T) -> tg::Result<U>,
) -> tg::Result<Option<U>>
where
	U: Default,
{
	let target = match source {
		BoolOr::Bool(false) => None,
		BoolOr::Bool(true) => Some(U::default()),
		BoolOr::Value(source) => Some(resolve(source)?),
	};

	Ok(target)
}

fn required<T>(value: Option<T>, field: &'static str) -> tg::Result<T> {
	let value = value.ok_or_else(|| tg::error!(%field, "a required config field is missing"))?;

	Ok(value)
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		std::{path::Path, time::Duration},
	};

	#[test]
	fn resolves_runner_remotes() {
		let resolve = |runner: serde_json::Value| {
			let source: Config = serde_json::from_value(serde_json::json!({
				"remotes": {
					"default": { "token": "default", "url": "http://default" },
					"foo": { "trusted": true, "url": "http://foo" },
				},
				"runner": runner,
			}))
			.unwrap();
			resolve_server_config(&source).unwrap()
		};
		let names = |config: &server::Config| {
			config.runner_remotes().unwrap().map(|remotes| {
				remotes
					.into_iter()
					.map(|(name, remote)| (name, remote.url.to_string()))
					.collect::<Vec<_>>()
			})
		};

		// Resolve each form of the runner's remotes.
		let config = resolve(serde_json::json!({}));
		assert_eq!(names(&config), None);
		let config = resolve(serde_json::json!({ "remotes": false }));
		assert_eq!(names(&config), Some(vec![]));
		let config = resolve(serde_json::json!({ "remotes": true }));
		assert_eq!(
			names(&config),
			Some(vec![("default".to_owned(), "http://default".to_owned())])
		);
		assert_eq!(
			config.runner_remotes().unwrap().unwrap()["default"]
				.token
				.as_deref(),
			Some("default")
		);
		let config = resolve(serde_json::json!({ "remote": "foo" }));
		assert_eq!(
			names(&config),
			Some(vec![("default".to_owned(), "http://foo".to_owned())])
		);
		assert!(config.runner_remotes().unwrap().unwrap()["default"].trusted);
		let config = resolve(serde_json::json!({ "remotes": ["default", "foo"] }));
		assert_eq!(
			names(&config),
			Some(vec![
				("default".to_owned(), "http://default".to_owned()),
				("foo".to_owned(), "http://foo".to_owned()),
			])
		);
		let config = resolve(serde_json::json!({
			"remotes": { "default": "foo", "mirror": { "url": "http://mirror" } },
		}));
		assert_eq!(
			names(&config),
			Some(vec![
				("default".to_owned(), "http://foo".to_owned()),
				("mirror".to_owned(), "http://mirror".to_owned()),
			])
		);
		config.validate().unwrap();

		// Reject a name that is not a configured remote.
		let config = resolve(serde_json::json!({ "remotes": ["missing"] }));
		assert!(config.runner_remotes().is_err());
		assert!(config.validate().is_err());
	}

	#[test]
	fn resolves_authentication_cache() {
		let source: Authentication = serde_json::from_value(serde_json::json!({
			"cache": { "capacity": 42, "time_to_live": 1.5 }
		}))
		.unwrap();
		let target = resolve_authentication(source).unwrap();
		assert_eq!(target.cache.capacity, 42);
		assert_eq!(target.cache.time_to_live, Duration::from_millis(1500));
		let target = resolve_authentication(Authentication::default()).unwrap();
		assert_eq!(target.cache.capacity, 10_000);
		assert_eq!(target.cache.time_to_live, Duration::from_secs(60));
	}

	#[test]
	fn parses_and_resolves_object_cache_and_scylla_capacity() {
		let source: Object = serde_json::from_value(serde_json::json!({
			"cache": {
				"batch_size": 128,
				"capacity": {
					"kind": "ratio",
					"start_below": 0.2,
					"stop_at": 0.3,
				},
				"partition_total": 16,
				"poll_interval": 5,
			},
		}))
		.unwrap();
		let target = resolve_object(&source);
		let cache = target.cache.unwrap();
		assert_eq!(cache.batch_size, 128);
		let server::CapacityThreshold::Ratio(threshold) = cache.capacity else {
			panic!("expected a ratio capacity threshold");
		};
		let server::CapacityThresholdDirection::Below(threshold) = threshold else {
			panic!("expected a start-below capacity threshold");
		};
		assert!((threshold.start_below - 0.2).abs() < f64::EPSILON);
		assert!((threshold.stop_at - 0.3).abs() < f64::EPSILON);
		assert_eq!(cache.partition_total, 16);
		assert_eq!(cache.poll_interval, Duration::from_secs(5));

		let source: ScyllaCache = serde_json::from_value(serde_json::json!({
			"addr": "127.0.0.1:9042",
			"capacity": {
				"kind": "prometheus",
				"available_query": "sum(kubelet_volume_stats_available_bytes)",
				"total_query": "sum(kubelet_volume_stats_capacity_bytes)",
				"time_to_live": 2.5,
				"url": "http://127.0.0.1:9090",
			},
			"keyspace": "cache",
		}))
		.unwrap();
		let target = resolve_scylla_cache(source).unwrap();
		let Some(server::ScyllaCacheCapacity::Prometheus(capacity)) = target.capacity else {
			panic!("expected Prometheus capacity");
		};
		assert_eq!(
			capacity.available_query,
			"sum(kubelet_volume_stats_available_bytes)"
		);
		assert_eq!(
			capacity.total_query,
			"sum(kubelet_volume_stats_capacity_bytes)"
		);
		assert_eq!(capacity.time_to_live, Duration::from_millis(2_500));
		assert_eq!(capacity.url.to_string(), "http://127.0.0.1:9090");
	}

	#[test]
	fn parses_capacity_threshold_variants() {
		let source: CapacityThreshold = serde_json::from_value(serde_json::json!({
			"kind": "ratio",
			"start_above": 0.9,
			"stop_at": 0.8,
		}))
		.unwrap();
		let server::CapacityThreshold::Ratio(threshold) = resolve_capacity_threshold(source) else {
			panic!("expected a ratio capacity threshold");
		};
		let server::CapacityThresholdDirection::Above(threshold) = threshold else {
			panic!("expected a start-above capacity threshold");
		};
		assert!((threshold.start_above - 0.9).abs() < f64::EPSILON);
		assert!((threshold.stop_at - 0.8).abs() < f64::EPSILON);

		let source: CapacityThreshold = serde_json::from_value(serde_json::json!({
			"kind": "bytes",
			"start_below": 100,
			"stop_at": 200,
		}))
		.unwrap();
		let server::CapacityThreshold::Bytes(threshold) = resolve_capacity_threshold(source) else {
			panic!("expected a bytes capacity threshold");
		};
		let server::CapacityThresholdDirection::Below(threshold) = threshold else {
			panic!("expected a start-below capacity threshold");
		};
		assert_eq!(threshold.start_below, 100);
		assert_eq!(threshold.stop_at, 200);

		let source = serde_json::json!({
			"kind": "ratio",
			"start_above": 0.9,
			"start_below": 0.1,
			"stop_at": 0.8,
		});
		assert!(serde_json::from_value::<CapacityThreshold>(source).is_err());
	}

	#[test]
	fn parses_and_resolves_an_s3_archive() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"archive": {
				"kind": "s3",
				"access_key": "access",
				"bucket": "bucket",
				"endpoint": "https://objects.example.com",
				"express": true,
				"pool": {
					"max": 32,
					"min": 4,
					"time_to_live": 30,
				},
				"reconnect": {
					"max_retries": 12,
				},
				"region": "us-east-1",
				"secret_key": "secret",
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		let server::Archive::S3(target) = target.archive.unwrap();

		assert_eq!(target.access_key, "access");
		assert_eq!(target.bucket, "bucket");
		assert_eq!(target.endpoint.as_str(), "https://objects.example.com");
		assert!(target.express);
		assert!(!target.path_style);
		assert_eq!(target.pool.max, 32);
		assert_eq!(target.pool.min, 4);
		assert_eq!(target.pool.time_to_live, Some(Duration::from_secs(30)));
		assert_eq!(target.reconnect.max_retries, 12);
		assert_eq!(target.region, "us-east-1");
		assert_eq!(target.secret_key, "secret");
	}

	#[test]
	fn resolves_s3_archive_path_style() {
		for path_style in [false, true] {
			let source: S3Archive = serde_json::from_value(serde_json::json!({
				"access_key": "access",
				"bucket": "bucket",
				"endpoint": "https://objects.example.com",
				"express": false,
				"path_style": path_style,
				"region": "ash",
				"secret_key": "secret",
			}))
			.unwrap();
			let target = resolve_s3_archive(source).unwrap();
			assert_eq!(target.path_style, path_style);
		}
	}

	#[test]
	fn rejects_an_incomplete_s3_archive() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"archive": {
				"kind": "s3",
			},
		}))
		.unwrap();
		let error = resolve_server_config(&source).unwrap_err();

		assert_eq!(error.to_string(), "a required config field is missing");
	}

	#[test]
	fn rejects_an_s3_archive_without_an_explicit_express_setting() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"archive": {
				"kind": "s3",
				"access_key": "access",
				"bucket": "bucket",
				"endpoint": "https://objects.example.com",
				"region": "us-east-1",
				"secret_key": "secret",
			},
		}))
		.unwrap();
		let error = resolve_server_config(&source).unwrap_err();

		assert_eq!(error.to_string(), "a required config field is missing");
	}

	#[test]
	fn parses_primary_region() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"primary_region": "ash0",
			"region": "ewr0",
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(target.primary_region.as_deref(), Some("ash0"));
		assert_eq!(target.region.as_deref(), Some("ewr0"));
	}

	#[test]
	fn parses_and_resolves_verification() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"index": { "kind": "lmdb" },
			"verification": {
				"index": { "delay": 0.025 },
				"permissions": {
					"final": {
						"ancestor": { "max_edges": 2 },
						"descendant": { "max_edges": 3 },
						"subtree": { "max_objects": 4 },
					},
					"initial": { "ancestor": { "max_edges": 1 } },
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		let verification = target.verification;
		assert_eq!(verification.permissions.final_.ancestor.max_edges, 2);
		assert_eq!(verification.permissions.final_.descendant.max_edges, 3);
		assert_eq!(verification.permissions.final_.subtree.max_objects, 4);
		assert_eq!(verification.permissions.initial.ancestor.max_edges, 1);
		assert_eq!(
			verification.permissions.initial.descendant,
			server::PermissionSearch::default()
		);
		assert_eq!(verification.permissions.initial.subtree.max_depth, 0);
		assert_eq!(verification.permissions.initial.subtree.max_objects, 0);
		assert_eq!(verification.permissions.initial.subtree.max_processes, 0);
		assert_eq!(verification.index.delay, Some(Duration::from_millis(25)));

		let source: Verification = serde_json::from_value(serde_json::json!({
			"index": {
				"delay": null,
			},
		}))
		.unwrap();
		let target = resolve_verification(source).unwrap();
		assert_eq!(target.index.delay, None);
		assert_eq!(
			server::VerificationIndex::default().delay,
			Some(Duration::from_millis(10))
		);
	}

	#[test]
	fn resolves_request_concurrency() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": {
				"request": {
					"concurrency": 3,
					"wait_concurrency": 5,
				},
				"writer": { "concurrency": 4 },
			},
			"scheduler": { "request": { "concurrency": 6 } },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert_eq!(target.indexer.request.concurrency, 3);
		assert_eq!(target.indexer.request.wait_concurrency, 5);
		assert_eq!(target.indexer.writer.concurrency, 4);
		assert_eq!(target.scheduler.request.concurrency, 6);
	}

	#[test]
	fn parses_and_resolves_verification_permission_search_booleans() {
		let source: VerificationPermissions = serde_json::from_value(serde_json::json!({
			"final": false,
			"initial": false,
		}))
		.unwrap();
		let target = resolve_verification_permissions(&source).unwrap();
		let disabled = disabled_permission_searches();
		assert_eq!(target.final_, disabled);
		assert_eq!(target.initial, disabled);

		let source: VerificationPermissions = serde_json::from_value(serde_json::json!({
			"final": true,
			"initial": true,
		}))
		.unwrap();
		let target = resolve_verification_permissions(&source).unwrap();
		let enabled = server::PermissionSearches::default();
		assert_eq!(target.final_, enabled);
		assert_eq!(target.initial, enabled);
	}

	#[test]
	fn parses_postgres_read_and_write_connections() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"database": {
				"kind": "postgres",
				"read": {
					"pool": { "max": 8 },
					"url": "postgres://read.local:5432/tangram",
				},
				"write": {
					"pool": { "max": 4 },
					"url": "postgres://write.primary:5432/tangram",
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		let server::Database::Postgres(database) = target.database else {
			panic!("expected postgres");
		};

		assert_eq!(database.read.pool.max, Some(8));
		assert_eq!(database.read.url.host(), Some("read.local"));
		assert_eq!(database.write.pool.max, Some(4));
		assert_eq!(database.write.url.host(), Some("write.primary"));
	}

	#[test]
	fn parses_bool_or_configs() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"checkouts": false,
			"indexer": {
				"log_cache": false,
				"usage": { "aggregation": true },
			},
			"usage": true,
		}))
		.unwrap();
		assert_eq!(source.checkouts, Some(false));
		assert!(matches!(source.usage, Some(BoolOr::Bool(true))));
		let target = resolve_server_config(&source).unwrap();
		assert!(!target.checkouts);
		assert!(server::Config::default().checkouts);
		let indexer = source.indexer.unwrap();
		assert!(matches!(indexer.log_cache, Some(BoolOr::Bool(false))));
		let usage = indexer.usage.unwrap();
		assert!(matches!(usage.aggregation, Some(BoolOr::Bool(true))));
	}

	#[test]
	fn selects_a_single_runner_backend() {
		for platform in ["kvm", "systrap"] {
			let source = serde_json::from_value(
				serde_json::json!({ "backend": { "kind": "gvisor", "platform": platform } }),
			)
			.unwrap();
			let target = resolve_runner(source).unwrap();
			let server::RunnerBackend::Gvisor(config) = target.backend else {
				panic!("expected gvisor");
			};
			assert_eq!(config.path, Path::new("runsc"));
			assert_eq!(config.platform.name(), platform);
		}
		assert!(
			serde_json::from_value::<Runner>(
				serde_json::json!({ "backend": { "kind": "gvisor", "platform": "unknown" } })
			)
			.is_err()
		);
	}

	#[test]
	fn runner_backend_settings_apply_only_to_supported_backends() {
		// Verify the host seccomp settings.
		for kind in ["builtin", "bubblewrap"] {
			let source: Runner = serde_json::from_value(serde_json::json!({
				"backend": { "kind": kind, "max_open_files": 512, "seccomp": "default" }
			}))
			.unwrap();
			let target = resolve_runner(source).unwrap();
			let resources = target.backend.resources(&target.resources);
			assert_eq!(resources.max_open_files, Some(512));
			assert_eq!(
				resources.seccomp,
				Some(tangram_sandbox::SeccompPolicy::Default)
			);
		}

		// Verify the gVisor resource settings.
		let source: Runner = serde_json::from_value(serde_json::json!({
			"backend": { "kind": "gvisor", "max_open_files": 256, "harden": true }
		}))
		.unwrap();
		let target = resolve_runner(source).unwrap();
		let resources = target.backend.resources(&target.resources);
		assert_eq!(resources.max_open_files, Some(256));
		assert_eq!(resources.seccomp, None);
		assert_eq!(resources.max_filesystem_size, None);

		// Reject seccomp settings for unsupported backends.
		for kind in ["gvisor", "seatbelt", "cloud-hypervisor"] {
			assert!(
				serde_json::from_value::<Runner>(serde_json::json!({
					"backend": { "kind": kind, "seccomp": "default" }
				}))
				.is_err()
			);
		}

		// Reject subordinate identity maps for external runtimes.
		for kind in ["bubblewrap", "gvisor"] {
			assert!(
				serde_json::from_value::<Runner>(serde_json::json!({
					"backend": { "kind": kind, "uid_map": { "host": 100_000 } }
				}))
				.is_err()
			);
		}
		assert!(
			serde_json::from_value::<Runner>(serde_json::json!({
				"resources": { "seccomp": "default" }
			}))
			.is_err()
		);
	}

	#[test]
	fn parses_and_resolves_runner_resources() {
		// Resolve the runner configuration.
		let source: Runner = serde_json::from_value(serde_json::json!({
			"backend": {
				"kind": "builtin",
				"gid_map": { "host": 200_000 },
				"harden": true,
				"max_open_files": 2048,
				"seccomp": "default",
				"uid_map": { "count": 1000, "helper": "/opt/newuidmap", "host": 100_000 }
			},
			"resources": {
				"filesystem_project_ids": { "count": 10_000, "start": 20_000 },
				"max_duration": 123.5,
				"max_pids": 1234
			},
		}))
		.unwrap();
		let target = resolve_runner(source).unwrap();
		let container = target.backend.resources(&target.resources);

		// Verify the resolved resource settings.
		assert_eq!(target.resources.filesystem_project_ids.count, 10_000);
		assert_eq!(target.resources.filesystem_project_ids.start, 20_000);
		let tangram_sandbox::Ids::Mapped(maps) = &container.ids else {
			panic!("expected the mapped identity layout");
		};
		assert_eq!(maps.gid.count, 65_536);
		assert_eq!(maps.gid.helper, Path::new("/usr/bin/newgidmap"));
		assert_eq!(maps.gid.host, 200_000);
		assert!(target.backend.harden());
		assert_eq!(container.max_duration, Some(Duration::from_millis(123_500)));
		assert_eq!(container.max_open_files, Some(2048));
		assert_eq!(container.max_pids, Some(1234));
		assert_eq!(
			container.seccomp,
			Some(tangram_sandbox::SeccompPolicy::Default)
		);
		assert_eq!(maps.uid.count, 1000);
		assert_eq!(maps.uid.helper, Path::new("/opt/newuidmap"));
		assert_eq!(maps.uid.host, 100_000);
	}

	#[test]
	fn resolves_runner_resources_as_optional() {
		let source: Runner = serde_json::from_value(serde_json::json!({
			"resources": {},
		}))
		.unwrap();
		let target = resolve_runner(source).unwrap();
		let container = target.backend.resources(&target.resources);

		assert!(!target.backend.harden());
		assert_eq!(
			target.resources.filesystem_project_ids.count,
			i32::MAX.cast_unsigned()
		);
		assert_eq!(target.resources.filesystem_project_ids.start, 1);
		assert_eq!(container.ids, tangram_sandbox::Ids::Single);
		assert_eq!(container.max_pids, None);
	}

	#[test]
	fn parses_and_resolves_spawn_create_delay() {
		let source: Spawn = serde_json::from_value(serde_json::json!({
			"create_delay": 0.25,
		}))
		.unwrap();
		let target = resolve_spawn(source);

		assert_eq!(target.create_delay, Duration::from_millis(250));
		assert_eq!(server::Spawn::default().create_delay, Duration::ZERO);
	}

	#[test]
	fn parses_and_resolves_http_coalescing_target_size() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"http": { "coalescing_target_size": 32768 },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(target.http.coalescing_target_size, 32 * 1024);
	}

	#[test]
	fn rejects_zero_http_coalescing_target_size() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"http": { "coalescing_target_size": 0 },
		}))
		.unwrap();
		let error = resolve_server_config(&source).unwrap_err();

		assert_eq!(
			error.to_string(),
			"expected http.coalescing_target_size to be greater than zero"
		);
	}

	#[test]
	fn parses_and_resolves_queue_configuration() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"database": {
				"kind": "sqlite",
				"index_queue": { "wakeup_interval": 0.1 },
			},
			"object": {
				"archive_queue": {
					"concurrency": 41,
					"retry": {
						"max_retries": 4,
					},
					"sequence_reservation_size": 200,
				},
				"index_queue": {
					"concurrency": 42,
					"retry": {
						"backoff": 0.04,
						"jitter": 0.05,
						"max_delay": 0.06,
						"max_retries": 7,
					},
					"sequence_reservation_size": 300,
				},
				"put_timeout": 0.15,
				"queue_checkpoint_interval": 0.2,
			},
			"process": {
				"children_wakeup_interval": 0.4,
				"log_cache_partition_total": 16,
				"log_time_to_live": 1800,
				"status_wakeup_interval": 0.5,
				"stdio_wakeup_interval": 0.6,
			},
			"sandbox": {
				"processes_wakeup_interval": 0.7,
				"status_wakeup_interval": 0.8,
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(
			target.database.index_queue().wakeup_interval,
			Duration::from_millis(100)
		);
		assert_eq!(target.object.archive_queue.concurrency, 41);
		assert_eq!(target.object.archive_queue.sequence_reservation_size, 200);
		assert_eq!(
			target.object.archive_queue.retry.backoff,
			Duration::from_millis(25)
		);
		assert_eq!(
			target.object.archive_queue.retry.jitter,
			Duration::from_millis(25)
		);
		assert_eq!(
			target.object.archive_queue.retry.max_delay,
			Duration::from_secs(1)
		);
		assert_eq!(target.object.archive_queue.retry.max_retries, 4);
		assert_eq!(target.object.index_queue.concurrency, 42);
		assert_eq!(target.object.index_queue.sequence_reservation_size, 300);
		assert_eq!(
			target.object.index_queue.retry.backoff,
			Duration::from_millis(40)
		);
		assert_eq!(
			target.object.index_queue.retry.jitter,
			Duration::from_millis(50)
		);
		assert_eq!(
			target.object.index_queue.retry.max_delay,
			Duration::from_millis(60)
		);
		assert_eq!(target.object.index_queue.retry.max_retries, 7);
		assert_eq!(target.object.put_timeout, Duration::from_millis(150));
		assert_eq!(
			target.object.queue_checkpoint_interval,
			Duration::from_millis(200)
		);
		assert_eq!(
			target.process.children_wakeup_interval,
			Duration::from_millis(400)
		);
		assert_eq!(target.process.log_cache_partition_total, 16);
		assert_eq!(target.process.log_time_to_live, Duration::from_mins(30));

		assert_eq!(
			target.process.status_wakeup_interval,
			Duration::from_millis(500)
		);
		assert_eq!(
			target.process.stdio_wakeup_interval,
			Duration::from_millis(600)
		);
		assert_eq!(
			target.sandbox.processes_wakeup_interval,
			Duration::from_millis(700)
		);
		assert_eq!(
			target.sandbox.status_wakeup_interval,
			Duration::from_millis(800)
		);
	}

	#[test]
	fn parses_and_resolves_indexer_groups() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": {
				"enqueue": {
					"retry": {
						"backoff": 0.01,
						"jitter": 0.02,
						"max_delay": 0.03,
						"max_retries": 4,
					},
				},
				"cache": { "poll_interval": 0.125 },
				"cleaning": {
					"partitions": {
						"end": 9,
						"start": 3,
					},
				},
				"id": "idx_0000000000000000000000000000",
				"log_cache": {
					"partitions": {
						"end": 10,
						"start": 4,
					},
				},
				"object_cache_partitions": {
					"end": 8,
					"start": 2,
				},
				"request": {
					"concurrency": 43,
					"poll_interval": 0.25,
					"response_time_to_live": 90,
					"retry": {
						"backoff": 0.11,
						"jitter": 0.12,
						"max_delay": 0.13,
						"max_retries": 5,
					},
					"timeout": 2,
				},
				"updates": {
					"permissions": { "partitions": { "end": 11, "start": 5 } },
					"max_process_depth": 64,
					"storage_and_metadata": { "partitions": { "end": 12, "start": 6 } },
					"usage": { "partitions": { "end": 13, "start": 7 } },
				},
				"usage_partitions": {
					"end": 7,
					"start": 1,
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(
			target.indexer.enqueue.retry.backoff,
			Duration::from_millis(10)
		);
		assert_eq!(
			target.indexer.enqueue.retry.jitter,
			Duration::from_millis(20)
		);
		assert_eq!(
			target.indexer.enqueue.retry.max_delay,
			Duration::from_millis(30)
		);
		assert_eq!(target.indexer.enqueue.retry.max_retries, 4);
		assert_eq!(
			target.indexer.cache.poll_interval,
			Duration::from_millis(125)
		);
		assert_eq!(
			target.indexer.id.unwrap().to_string(),
			"idx_0000000000000000000000000000"
		);
		assert_eq!(target.indexer.cleaning.partitions.end, 9);
		assert_eq!(target.indexer.cleaning.partitions.start, 3);
		assert_eq!(target.indexer.log_cache.partitions.end, 10);
		assert_eq!(target.indexer.log_cache.partitions.start, 4);
		assert_eq!(target.indexer.object_cache_partitions.end, 8);
		assert_eq!(target.indexer.object_cache_partitions.start, 2);
		assert_eq!(target.indexer.request.concurrency, 43);
		assert_eq!(
			target.indexer.request.poll_interval,
			Duration::from_millis(250)
		);
		assert_eq!(
			target.indexer.request.retry.backoff,
			Duration::from_millis(110)
		);
		assert_eq!(
			target.indexer.request.retry.jitter,
			Duration::from_millis(120)
		);
		assert_eq!(
			target.indexer.request.retry.max_delay,
			Duration::from_millis(130)
		);
		assert_eq!(target.indexer.request.retry.max_retries, 5);
		assert_eq!(target.indexer.request.timeout, Duration::from_secs(2));
		assert_eq!(
			target.indexer.request.response_time_to_live,
			Duration::from_secs(90)
		);
		assert_eq!(target.indexer.updates.permissions.partitions.end, 11);
		assert_eq!(target.indexer.updates.permissions.partitions.start, 5);
		assert_eq!(target.indexer.updates.max_process_depth, 64);
		assert_eq!(
			target.indexer.updates.storage_and_metadata.partitions.end,
			12
		);
		assert_eq!(
			target.indexer.updates.storage_and_metadata.partitions.start,
			6
		);
		assert_eq!(target.indexer.updates.usage.partitions.end, 13);
		assert_eq!(target.indexer.updates.usage.partitions.start, 7);
		assert_eq!(target.indexer.usage_partitions.end, 7);
		assert_eq!(target.indexer.usage_partitions.start, 1);
	}

	#[test]
	fn parses_and_resolves_indexer_cleaning() {
		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": {
				"cleaning": {
					"batch_size": 11,
					"capacity": {
						"kind": "ratio",
						"start_below": 0.15,
						"stop_at": 0.25,
					},
					"concurrency": 2,
					"partitions": { "end": 9, "start": 3 },
					"poll_interval": 0.5,
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		let cleaning = target.indexer.cleaning;

		assert_eq!(cleaning.batch_size, 11);
		assert_eq!(cleaning.concurrency, 2);
		assert!(cleaning.enabled);
		assert_eq!(cleaning.partitions.end, 9);
		assert_eq!(cleaning.partitions.start, 3);
		assert_eq!(cleaning.poll_interval, Duration::from_millis(500));
		let Some(server::CapacityThreshold::Ratio(capacity)) = cleaning.capacity else {
			panic!("expected a ratio capacity threshold");
		};
		let server::CapacityThresholdDirection::Below(capacity) = capacity else {
			panic!("expected a start-below capacity threshold");
		};
		assert!((capacity.start_below - 0.15).abs() < f64::EPSILON);
		assert!((capacity.stop_at - 0.25).abs() < f64::EPSILON);

		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": {
				"cleaning": {
					"capacity": {
						"kind": "bytes",
						"start_above": 1000,
						"stop_at": 900,
					},
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		let Some(server::CapacityThreshold::Bytes(capacity)) = target.indexer.cleaning.capacity
		else {
			panic!("expected a bytes capacity threshold");
		};
		let server::CapacityThresholdDirection::Above(capacity) = capacity else {
			panic!("expected a start-above capacity threshold");
		};
		assert_eq!(capacity.start_above, 1000);
		assert_eq!(capacity.stop_at, 900);

		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": { "cleaning": false },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(!target.indexer.cleaning.enabled);
	}

	#[test]
	fn resolves_indexer_database_index_queue() {
		let source: Config = serde_json::from_value(serde_json::json!({})).unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(target.indexer.database_index_queue.enabled);

		let source: Config = serde_json::from_value(serde_json::json!({
			"indexer": { "database_index_queue": false },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(!target.indexer.database_index_queue.enabled);
	}

	#[test]
	fn resolves_indexer_log_cache() {
		let source = Indexer {
			log_cache: Some(BoolOr::Value(IndexerLogCache {
				batch_size: Some(11),
				concurrency: Some(2),
				partitions: Some(IndexerPartitions {
					end: Some(9),
					start: Some(3),
				}),
				poll_interval: Some(Duration::from_millis(250)),
			})),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);

		assert_eq!(target.log_cache.batch_size, 11);
		assert_eq!(target.log_cache.concurrency, 2);
		assert!(target.log_cache.enabled);
		assert_eq!(target.log_cache.partitions.end, 9);
		assert_eq!(target.log_cache.partitions.start, 3);
		assert_eq!(target.log_cache.poll_interval, Duration::from_millis(250));

		let source = Indexer {
			log_cache: Some(BoolOr::Bool(false)),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);
		assert!(!target.log_cache.enabled);
	}

	#[test]
	fn resolves_indexer_update_queues() {
		let source = Indexer {
			updates: Some(IndexerUpdates {
				max_process_depth: Some(55),
				permissions: Some(IndexerUpdate {
					batch_size: Some(11),
					concurrency: Some(2),
					partitions: Some(IndexerPartitions {
						end: Some(9),
						start: Some(3),
					}),
				}),
				poll_interval: None,
				storage_and_metadata: Some(IndexerUpdate {
					batch_size: Some(22),
					concurrency: Some(3),
					partitions: Some(IndexerPartitions {
						end: Some(10),
						start: Some(4),
					}),
				}),
				usage: Some(IndexerUpdate {
					batch_size: Some(33),
					concurrency: Some(4),
					partitions: Some(IndexerPartitions {
						end: Some(11),
						start: Some(5),
					}),
				}),
			}),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);

		assert_eq!(target.updates.permissions.batch_size, 11);
		assert_eq!(target.updates.permissions.concurrency, 2);
		assert_eq!(target.updates.permissions.partitions.end, 9);
		assert_eq!(target.updates.permissions.partitions.start, 3);
		assert_eq!(target.updates.max_process_depth, 55);
		assert_eq!(target.updates.storage_and_metadata.batch_size, 22);
		assert_eq!(target.updates.storage_and_metadata.concurrency, 3);
		assert_eq!(target.updates.storage_and_metadata.partitions.end, 10);
		assert_eq!(target.updates.storage_and_metadata.partitions.start, 4);
		assert_eq!(target.updates.usage.batch_size, 33);
		assert_eq!(target.updates.usage.concurrency, 4);
		assert_eq!(target.updates.usage.partitions.end, 11);
		assert_eq!(target.updates.usage.partitions.start, 5);
	}

	#[test]
	fn resolves_indexer_usage_aggregation() {
		let source = Indexer {
			usage: Some(IndexerUsage {
				aggregation: Some(BoolOr::Value(IndexerUsageAggregation {
					batch_size: Some(11),
					concurrency: Some(2),
					poll_interval: Some(Duration::from_millis(250)),
				})),
				..IndexerUsage::default()
			}),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);

		assert_eq!(target.usage.aggregation.batch_size, 11);
		assert_eq!(target.usage.aggregation.concurrency, 2);
		assert!(target.usage.aggregation.enabled);
		assert_eq!(
			target.usage.aggregation.poll_interval,
			Duration::from_millis(250)
		);

		let source = Indexer {
			usage: Some(IndexerUsage {
				aggregation: Some(BoolOr::Bool(false)),
				..IndexerUsage::default()
			}),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);
		assert!(!target.usage.aggregation.enabled);
	}

	#[test]
	fn resolves_indexer_usage_expiration() {
		let source = Indexer {
			usage: Some(IndexerUsage {
				expiration: Some(BoolOr::Value(IndexerUsageExpiration {
					batch_size: Some(11),
					poll_interval: Some(Duration::from_millis(250)),
				})),
				..IndexerUsage::default()
			}),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);

		assert_eq!(target.usage.expiration.batch_size, 11);
		assert!(target.usage.expiration.enabled);
		assert_eq!(
			target.usage.expiration.poll_interval,
			Duration::from_millis(250)
		);

		let source = Indexer {
			usage: Some(IndexerUsage {
				expiration: Some(BoolOr::Bool(false)),
				..IndexerUsage::default()
			}),
			..Indexer::default()
		};
		let target = resolve_indexer(&source);
		assert!(!target.usage.expiration.enabled);
	}

	#[test]
	fn resolves_fdb_read_concurrency() {
		let source = FdbIndex {
			read_task_concurrency: Some(7),
			read_task_count: Some(3),
			..FdbIndex::default()
		};
		let target = resolve_fdb_index(source);

		assert_eq!(target.read_task_concurrency, 7);
		assert_eq!(target.read_task_count, 3);
	}

	#[test]
	fn resolves_index_partition_totals() {
		let fdb = resolve_fdb_index(FdbIndex {
			cleaning_partition_total: Some(128),
			permission_update_partition_total: Some(256),
			storage_and_metadata_update_partition_total: Some(512),
			usage_update_partition_total: Some(1_024),
			usage_partition_total: Some(512),
			..FdbIndex::default()
		});
		let lmdb = resolve_lmdb_index(LmdbIndex {
			usage_partition_total: Some(2),
			..LmdbIndex::default()
		});

		assert_eq!(fdb.cleaning_partition_total, 128);
		assert_eq!(fdb.permission_update_partition_total, 256);
		assert_eq!(fdb.storage_and_metadata_update_partition_total, 512);
		assert_eq!(fdb.usage_update_partition_total, 1_024);
		assert_eq!(fdb.usage_partition_total, 512);
		assert_eq!(lmdb.usage_partition_total, 2);
	}

	#[test]
	fn resolves_nats_username_and_password() {
		let source = NatsMessenger {
			password: Some("password".to_owned()),
			username: Some("user".to_owned()),
			..NatsMessenger::default()
		};
		let target = resolve_nats_messenger(source).unwrap();

		assert_eq!(target.password.as_deref(), Some("password"));
		assert_eq!(target.username.as_deref(), Some("user"));
	}

	#[test]
	fn rejects_incomplete_nats_username_and_password() {
		let source = NatsMessenger {
			username: Some("user".to_owned()),
			..NatsMessenger::default()
		};
		let error = resolve_nats_messenger(source).unwrap_err();

		assert!(
			error
				.to_string()
				.contains("the NATS username and password must be provided together")
		);
	}

	#[test]
	fn resolves_usage_defaults() {
		let target = resolve_usage(BoolOr::Bool(true)).unwrap();

		assert_eq!(target.day_time_to_live, Duration::from_hours(45 * 24));
		assert_eq!(target.delta_time_to_live, Duration::from_hours(2));
		assert!(target.enabled);
		assert_eq!(target.hour_time_to_live, Duration::from_hours(36));
		assert_eq!(target.month_time_to_live, Duration::from_hours(365 * 24));
		assert_eq!(target.week_time_to_live, Duration::from_hours(6 * 7 * 24));

		let target = resolve_usage(BoolOr::Bool(false)).unwrap();
		assert!(!target.enabled);
	}

	#[test]
	fn rejects_usage_time_to_live_below_aggregation_minimums() {
		let cases = [
			(
				Usage {
					delta_time_to_live: Some(Duration::from_mins(59)),
					..Usage::default()
				},
				"the usage delta ttl must be at least one hour",
			),
			(
				Usage {
					hour_time_to_live: Some(Duration::from_hours(23)),
					..Usage::default()
				},
				"the usage hour ttl must be at least 24 hours",
			),
			(
				Usage {
					day_time_to_live: Some(Duration::from_hours(31 * 24 - 1)),
					..Usage::default()
				},
				"the usage day ttl must be at least 31 days",
			),
		];

		for (source, message) in cases {
			let error = resolve_usage(BoolOr::Value(source)).unwrap_err();
			assert!(error.to_string().contains(message));
		}
	}
}
