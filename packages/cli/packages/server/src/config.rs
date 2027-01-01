use {
	self::{
		indexer::resolve_indexer, process::resolve_process, runner::resolve_runner,
		scheduler::resolve_scheduler, sync::resolve_sync,
	},
	tangram_cli_core::{
		Cli,
		config::{
			Archive, Authentication, AuthenticationCache, AuthenticationProviders,
			AuthenticationSecret, Billing, BoolOr, Cache, CapacityThreshold,
			CapacityThresholdDirection, Checkin, CheckinBlob, CheckinCheckout, CheckinCopy,
			CheckinHash, CheckinSolve, Checkout, Config, Control, Database, DatabaseIndexQueue,
			DatabasePool, FdbIndex, FdbIndexRead, FdbIndexVerification, FdbIndexWrite, FjallCache,
			Github, Http, HttpListener, HttpTls, Index, IndexWriteBatch, Insecure, LmdbCache,
			LmdbIndex, MemoryMessenger, Messenger, NatsMessenger, Object, ObjectCache, ObjectPut,
			Pagination, PermissionSearch, PermissionSearchPhases, PermissionSearchSettings,
			PermissionSearches, PermissionSubtree, Pool, PostgresDatabase,
			PostgresDatabaseConnection, PreviousAuthenticationSecret, Progress, Read, Region,
			Remote, Responses, Retry, RocksdbCache, Role, RootAuthentication, S3Archive, Sandbox,
			SandboxNetwork, SandboxNetworkFirewall, ScyllaCache, ScyllaCacheCapacity,
			ScyllaCachePercentileSpeculativeExecution, ScyllaCacheSimpleSpeculativeExecution,
			ScyllaCacheSpeculativeExecution, SecretAlgorithm, SecretKey, Secrets, ServerClient,
			Service, SqliteDatabase, TokenStrings, TursoDatabase, Usage, UserAuthentication,
			Verification, VerificationPermissions, Vfs, VfsFuse, VfsIo, VfsKind, VfsNfs,
			VfsPassthrough, Watch, WatchBarrier, Write,
		},
	},
	tangram_client::prelude::*,
	tangram_server::config as server,
};

mod indexer;
mod process;
mod runner;
mod scheduler;
mod sync;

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
	if let Some(source) = source.archive {
		target.archive = Some(resolve_archive(source)?);
	}
	if let Some(source) = source.authentication {
		target.authentication = resolve_authentication(source)?;
	}
	if let Some(source) = source.verification {
		target.verification = resolve_verification(source);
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
	if let Some(value) = source.checkpoints {
		target.checkpoints = value;
	}
	if let Some(clock) = source.clock {
		let start = required(clock.start, "clock.start")?;
		target.clock = Some(server::Clock { start });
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
	if let Some(error) = source.error {
		target.error.internal_locations = error.internal_locations.unwrap_or_default();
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
	if let Some(manager) = source.server.and_then(|server| server.manager) {
		target.manager = Some(manager);
	}
	if let Some(source) = source.messenger {
		target.messenger = resolve_messenger(source)?;
	}
	if let Some(value) = source.multi_server {
		target.multi_server = value;
	}
	if let Some(node) = source.node {
		if let Some(value) = node.index_batch_size {
			target.node.index_batch_size = value;
		}
		if let Some(retry) = node.write_retry {
			target.node.write_retry = resolve_retry_with_default(retry, target.node.write_retry);
		}
	}
	if let Some(source) = source.object {
		target.object = resolve_object(&source);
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
		if let Some(client) = &regions.client {
			target.regions.client = resolve_server_client(client);
		}
		if let Some(entries) = regions.entries {
			target.regions.entries = Some(
				entries
					.into_iter()
					.map(|region| resolve_region(region, target.regions.client.clone()))
					.collect::<tg::Result<_>>()?,
			);
		}
		target.regions.primary = regions.primary;
		target.regions.secret = regions.secret;
	}
	if let Some(remotes) = source.remotes {
		if let Some(client) = &remotes.client {
			target.remotes.client = resolve_server_client(client);
		}
		if let Some(entries) = remotes.entries {
			target.remotes.entries = Some(
				entries
					.into_iter()
					.map(|(name, source)| Ok((name, resolve_remote(source)?)))
					.collect::<tg::Result<_>>()?,
			);
		}
	}
	if let Some(responses) = source.responses {
		target.responses = resolve_responses(responses);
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
	if let Some(temp) = source.temp {
		target.temp.preserve = temp.preserve.unwrap_or_default();
	}
	if let Some(source) = source.usage {
		target.usage = resolve_usage(source)?;
	}
	if let Some(version) = source.version {
		target.version = Some(version);
	}
	if let Some(check) = source.version_check {
		if let Some(enabled) = check.enabled {
			target.version_check.enabled = enabled;
		}
		if let Some(interval) = check.interval {
			target.version_check.interval = interval;
		}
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
			pool.max = value.finite().unwrap_or(usize::MAX);
		}
		if let Some(value) = source.min {
			pool.min = value;
		}
		if let Some(value) = source.time_to_live {
			pool.time_to_live = Some(value);
		}
	}
	let region = required(source.region, "archive.region")?;
	let secret_key = required(source.secret_key, "archive.secret_key")?;
	let mut target = server::S3Archive {
		access_key,
		bucket,
		endpoint,
		express,
		path_style,
		pool,
		region,
		secret_key,
		..server::S3Archive::default()
	};
	if let Some(source) = source.connect_retry {
		target.connect_retry = resolve_retry_with_default(source, target.connect_retry);
	}
	if let Some(value) = source.connect_timeout {
		target.connect_timeout = value;
	}
	if let Some(value) = source.request_timeout {
		target.request_timeout = value;
	}
	if let Some(source) = source.request_retry {
		target.request_retry = resolve_retry_with_default(source, target.request_retry);
	}
	if let Some(value) = source.session_refresh_buffer {
		target.session_refresh_buffer = value;
	}

	Ok(target)
}

fn resolve_authentication(source: Authentication) -> tg::Result<server::Authentication> {
	let mut target = server::Authentication {
		anonymous_ownership: source.anonymous_ownership,
		..Default::default()
	};
	if let Some(source) = source.cache {
		target.cache = resolve_authentication_cache(source);
	}
	if let Some(source) = source.root {
		target.root = resolve_root_authentication(source);
	}
	if let Some(source) = source.tokens {
		target.tokens = resolve_token_strings(source)?;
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

fn resolve_token_strings(source: TokenStrings) -> tg::Result<server::TokenStrings> {
	let mut target = server::TokenStrings::default();
	if let Some(previous_secrets) = source.previous_secrets {
		target.secrets.previous_secrets = previous_secrets
			.into_iter()
			.map(resolve_previous_authentication_secret)
			.collect::<tg::Result<_>>()?;
	}
	if let Some(source) = source.secret {
		target.secrets.secret = resolve_bool_or(source, resolve_authentication_secret)?;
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
	let algorithm = source
		.algorithm
		.map_or_else(server::SecretAlgorithm::default, resolve_secret_algorithm);
	let id = required(source.id, "secrets.keys[].id")?;
	let path = required(source.path, "secrets.keys[].path")?;
	let target = server::SecretKey {
		algorithm,
		id,
		path,
	};

	Ok(target)
}

fn resolve_secret_algorithm(source: SecretAlgorithm) -> server::SecretAlgorithm {
	match source {
		SecretAlgorithm::Aes256Gcm => server::SecretAlgorithm::Aes256Gcm,
	}
}

fn resolve_billing(source: Billing) -> tg::Result<server::Billing> {
	let source = required(source.stripe, "billing.stripe")?;
	let stripe = source.try_into()?;
	let target = server::Billing { stripe };

	Ok(target)
}

fn resolve_verification(source: Verification) -> server::Verification {
	let mut target = server::Verification::default();
	if let Some(search_delay) = source.search_delay {
		target.search_delay = search_delay;
	}
	if let Some(source) = source.permissions {
		target.permissions = resolve_verification_permissions(&source);
	}

	target
}

fn resolve_verification_permissions(
	source: &VerificationPermissions,
) -> server::VerificationPermissions {
	let mut target = server::VerificationPermissions::default();
	if let Some(value) = source.unnamed {
		target.unnamed = value;
	}
	if let Some(cache) = &source.cache {
		if let Some(value) = cache.batch_size {
			target.cache.batch_size = value;
		}
		if let Some(value) = cache.batch_timeout {
			target.cache.batch_timeout = value;
		}
		if let Some(value) = cache.channel_capacity {
			target.cache.channel_capacity = value;
		}
		target.cache.enabled = cache.enabled;
		if let Some(value) = cache.named_time_to_live {
			target.cache.named_time_to_live = value;
		}
		if let Some(value) = cache.near_cache_capacity {
			target.cache.near_cache_capacity = value;
		}
		if let Some(value) = cache.time_to_live {
			target.cache.time_to_live = value;
		}
	}
	if let Some(max_ancestor_hints) = source.max_ancestor_hints {
		target.max_ancestor_hints = max_ancestor_hints.finite().unwrap_or(usize::MAX);
	}
	if let Some(max_ancestor_retries) = source.max_ancestor_retries {
		target.max_ancestor_retries = max_ancestor_retries.finite().unwrap_or(usize::MAX);
	}
	if let Some(max_ancestor_visits) = source.max_ancestor_visits {
		target.max_ancestor_visits = max_ancestor_visits.finite().unwrap_or(usize::MAX);
	}
	if let Some(max_tag_read_attempts) = source.max_tag_read_attempts {
		target.max_tag_read_attempts = max_tag_read_attempts.finite().unwrap_or(usize::MAX);
	}
	if let Some(searches) = source.searches {
		let settings = match searches {
			BoolOr::Bool(enabled) => PermissionSearchSettings {
				named: Some(BoolOr::Bool(enabled)),
				unnamed: Some(BoolOr::Bool(enabled)),
			},
			BoolOr::Value(settings) => settings,
		};
		if let Some(named) = settings.named {
			target.searches.named =
				resolve_permission_phases(&named, server::PermissionSearchPhases::named());
		}
		if let Some(unnamed) = settings.unnamed {
			target.searches.unnamed =
				resolve_permission_phases(&unnamed, server::PermissionSearchPhases::unnamed());
		}
	}
	target
}

fn resolve_permission_phases(
	source: &BoolOr<PermissionSearchPhases>,
	mut target: server::PermissionSearchPhases,
) -> server::PermissionSearchPhases {
	let source = match source {
		BoolOr::Bool(false) => return server::PermissionSearchPhases::disabled(),
		BoolOr::Bool(true) => return target,
		BoolOr::Value(source) => source,
	};
	if let Some(initial) = source.initial {
		target.initial = resolve_permission_searches(initial, target.initial);
	}
	if let Some(final_) = source.final_ {
		target.final_ = resolve_permission_searches(final_, target.final_);
	}
	target
}

fn resolve_permission_searches(
	source: BoolOr<PermissionSearches>,
	mut target: server::PermissionSearches,
) -> server::PermissionSearches {
	let source = match source {
		BoolOr::Bool(false) => return server::PermissionSearches::disabled(),
		BoolOr::Bool(true) => return target,
		BoolOr::Value(source) => source,
	};
	if let Some(source) = source.ancestor {
		target.ancestor = resolve_permission_search(source, target.ancestor);
	}
	if let Some(source) = source.descendant {
		target.descendant = resolve_permission_search(source, target.descendant);
	}
	if let Some(source) = source.subtree {
		target.subtree = match source {
			BoolOr::Bool(false) => server::PermissionSearches::disabled().subtree,
			BoolOr::Bool(true) => server::PermissionSubtree::default(),
			BoolOr::Value(source) => resolve_permission_subtree(source),
		};
	}
	target
}

fn resolve_permission_search(
	source: BoolOr<PermissionSearch>,
	mut target: server::PermissionSearch,
) -> server::PermissionSearch {
	if target.max_nodes == 0 {
		target = server::PermissionSearch::default();
	}
	let source = match source {
		BoolOr::Bool(false) => return server::PermissionSearches::disabled().ancestor,
		BoolOr::Bool(true) => return target,
		BoolOr::Value(source) => source,
	};
	if let Some(value) = source.max_depth {
		target.max_depth = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.max_edges {
		target.max_edges = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.max_nodes {
		target.max_nodes = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.page_size {
		target.page_size = value;
	}
	target
}

fn resolve_permission_subtree(source: PermissionSubtree) -> server::PermissionSubtree {
	let mut target = server::PermissionSubtree::default();
	if let Some(value) = source.max_depth {
		target.max_depth = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.max_objects {
		target.max_objects = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.max_processes {
		target.max_processes = value.finite().unwrap_or(usize::MAX);
	}
	target
}

fn resolve_authentication_secret(
	source: AuthenticationSecret,
) -> tg::Result<server::AuthenticationSecret> {
	let algorithm = required(source.algorithm, "secret.algorithm")?;
	let id = required(source.id, "secret.id")?;
	let path = source.path;
	let target = server::AuthenticationSecret {
		algorithm,
		id,
		path,
	};

	Ok(target)
}

fn resolve_previous_authentication_secret(
	source: PreviousAuthenticationSecret,
) -> tg::Result<server::PreviousAuthenticationSecret> {
	let algorithm = required(source.algorithm, "previous_secrets[].algorithm")?;
	let id = required(source.id, "previous_secrets[].id")?;
	let path = required(source.path, "previous_secrets[].path")?;
	let target = server::PreviousAuthenticationSecret {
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
	if let Some(source) = source.hash {
		target.hash = resolve_checkin_hash(source);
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

fn resolve_checkin_hash(source: CheckinHash) -> server::CheckinHash {
	match source {
		CheckinHash::Copy => server::CheckinHash::Copy,
		CheckinHash::Source => server::CheckinHash::Source,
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
	if let Some(value) = source.enabled {
		target.enabled = value;
	}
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
		target.max = Some(value.finite().unwrap_or(usize::MAX));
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
		target.max = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.min {
		target.min = value;
	}
	if let Some(value) = source.shared {
		target.shared = value.finite().unwrap_or(usize::MAX);
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = Some(value);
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
	if let Some(value) = source.permissions_partition_total {
		target.permissions_partition_total = value;
	}
	if let Some(value) = source.fragment_size {
		target.fragment_size = value;
	}
	if let Some(value) = source.instance {
		target.instance = Some(value);
	}
	if let Some(value) = source.storage_and_metadata_partition_total {
		target.storage_and_metadata_partition_total = value;
	}
	if let Some(source) = &source.read {
		target.read = resolve_fdb_index_read(source);
	}
	if let Some(value) = source.storage_relation_batch_size {
		target.storage_relation_batch_size = value;
	}
	if let Some(value) = source.transaction_size_limit {
		target.transaction_size_limit = Some(value);
	}
	if let Some(value) = source.usage_propagation_partition_total {
		target.usage_propagation_partition_total = value;
	}
	if let Some(value) = source.usage_aggregation_partition_total {
		target.usage_aggregation_partition_total = value;
	}
	if let Some(source) = &source.write {
		target.write = resolve_fdb_index_write(source);
	}
	target
}

fn resolve_fdb_index_read(source: &FdbIndexRead) -> server::FdbIndexRead {
	let mut target = server::FdbIndexRead::default();
	if let Some(value) = source.batch_size {
		target.batch_size = value;
	}
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.queue_size {
		target.queue_size = value;
	}
	target
}

fn resolve_index_write_batch(
	target: &mut server::IndexWriteBatch,
	source: Option<IndexWriteBatch>,
) {
	let Some(source) = source else {
		return;
	};
	if let Some(value) = source.batch_size {
		target.batch_size = value.finite();
	}
	if let Some(value) = source.batch_bytes {
		target.batch_bytes = value.finite();
	}
}

fn resolve_fdb_index_write(source: &FdbIndexWrite) -> server::FdbIndexWrite {
	let mut target = server::FdbIndexWrite::default();
	if let Some(value) = source.concurrency {
		target.concurrency = value;
	}
	if let Some(value) = source.queue_size {
		target.queue_size = value;
	}
	resolve_index_write_batch(&mut target.default, source.default);
	resolve_index_write_batch(&mut target.priority, source.priority);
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
	if let Some(value) = source.usage_aggregation_partition_total {
		target.usage_aggregation_partition_total = value;
	}
	if let Some(write) = source.write {
		if let Some(value) = write.channel_capacity {
			target.write.channel_capacity = value;
		}
		resolve_index_write_batch(&mut target.write.default, write.default);
		resolve_index_write_batch(&mut target.write.priority, write.priority);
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
	if let Some(source) = source.cache {
		target.cache = Some(resolve_object_cache(source));
	}
	if let Some(value) = source.permission_time_to_live {
		target.permission_time_to_live = value;
	}
	if let Some(value) = source.permission_time_to_touch {
		target.permission_time_to_touch = value;
	}
	if let Some(source) = source.put {
		target.put = resolve_object_put(source);
	}
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
	}
	if let Some(value) = source.time_to_touch {
		target.time_to_touch = value;
	}

	target
}

fn resolve_object_put(source: ObjectPut) -> server::ObjectPut {
	let mut target = server::ObjectPut::default();
	if let Some(value) = source.timeout {
		target.timeout = value;
	}
	if let Some(value) = source.concurrent {
		target.concurrent = value;
	}
	if let Some(source) = source.concurrent_cache_retry {
		target.concurrent_cache_retry =
			resolve_retry_with_default(source, target.concurrent_cache_retry);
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
	target
}

fn resolve_region(source: Region, mut client: server::Client) -> tg::Result<server::Region> {
	let name = required(source.name, "regions.entries[].name")?;
	let url = required(source.url, "regions.entries[].url")?;
	resolve_client_retries(&mut client, source.request_retry, source.stream_retry);
	let target = server::Region { client, name, url };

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
	if let Some(value) = source.request_ack_timeout {
		target.request_ack_timeout = value;
	}
	if let Some(value) = source.retry {
		target.retry = resolve_retry_with_default(value, target.retry.clone().into()).into();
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
		target.max_retries = value.finite().unwrap_or(u64::MAX);
	}
	target
}

fn resolve_remote(source: Remote) -> tg::Result<server::Remote> {
	let token = source.token;
	let trusted = source.trusted.unwrap_or_default();
	let url = required(source.url, "remotes.entries.*.url")?;
	let target = server::Remote {
		token,
		trusted,
		url,
	};

	Ok(target)
}

fn resolve_server_client(source: &ServerClient) -> server::Client {
	let mut target = server::Client::default();
	resolve_client_retries(&mut target, source.request_retry, source.stream_retry);
	if let Some(pool) = &source.pool {
		target.pool = resolve_client_pool(pool);
	}
	target
}

fn resolve_client_retries(
	client: &mut server::Client,
	request: Option<Retry>,
	stream: Option<Retry>,
) {
	for (source, target) in [
		(request, &mut client.request_retry),
		(stream, &mut client.stream_retry),
	] {
		if let Some(source) = source {
			*target = resolve_retry_with_default(source, target.clone());
		}
	}
}

fn resolve_responses(source: Responses) -> server::Responses {
	let mut target = server::Responses::default();
	if let Some(value) = source.time_to_live {
		target.time_to_live = value;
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
	if let Some(source) = source.cgroup {
		if let Some(value) = source.cleanup_interval {
			target.cgroup.cleanup_interval = value;
		}
		if let Some(value) = source.cleanup_timeout {
			target.cgroup.cleanup_timeout = value;
		}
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
	if let Some(source) = source.processes {
		if let Some(value) = source.default_page_size {
			target.processes.default_page_size = value;
		}
		if let Some(value) = source.wakeup_interval {
			target.processes.wakeup_interval = value;
		}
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
	if let Some(source) = source.io_uring {
		if let Some(value) = source.completion_batch_size {
			target.io_uring.completion_batch_size = value;
		}
		if let Some(value) = source.max_retired_slots_per_worker {
			target.io_uring.max_retired_slots_per_worker = value;
		}
		if let Some(value) = source.max_slots_per_queue {
			target.io_uring.max_slots_per_queue = value;
		}
		if let Some(value) = source.max_worker_count {
			target.io_uring.max_worker_count = value;
		}
		if let Some(value) = source.payload_memory_budget {
			target.io_uring.payload_memory_budget = value;
		}
		if let Some(value) = source.startup_timeout {
			target.io_uring.startup_timeout = value;
		}
	}
	if let Some(value) = source.max_write {
		target.max_write = value;
	}
	if let Some(value) = source.mount_ready_timeout {
		target.mount_ready_timeout = value;
	}
	if let Some(source) = source.read_write {
		if let Some(value) = source.async_concurrency {
			target.read_write.async_concurrency = value;
		}
		if let Some(value) = source.async_queue_depth {
			target.read_write.async_queue_depth = value;
		}
		if let Some(value) = source.max_reader_count {
			target.read_write.max_reader_count = value;
		}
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
	if let Some(value) = source.barrier {
		target.barrier = match value {
			WatchBarrier::Scan => server::WatchBarrier::Scan,
			WatchBarrier::Sentinel(source) => {
				let mut sentinel = server::WatchBarrierSentinel::default();
				if let Some(value) = source.settle {
					sentinel.settle = value;
				}
				server::WatchBarrier::Sentinel(sentinel)
			},
		};
	}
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
		super::{process::resolve_spawn, *},
		std::{path::Path, time::Duration},
		tangram_cli_core::config::{
			Indexer, IndexerLogCache, IndexerPartitions, IndexerUpdate, IndexerUpdates, Runner,
			Spawn,
		},
	};

	#[test]
	fn resolves_secrets() {
		let source: Secrets = deser_value::from_value(&deser_value::value!({
			"keys": [
				{ "id": "a", "path": "/tmp/a" },
				{ "algorithm": "aes_256_gcm", "id": "b", "path": "/tmp/b" },
			]
		}))
		.unwrap();
		let serialized = deser_value::to_value(&source).unwrap();
		assert_eq!(serialized["keys"][0].get("algorithm"), None);
		assert_eq!(serialized["keys"][1]["algorithm"], "aes_256_gcm");
		let target = resolve_secrets(source).unwrap();
		assert_eq!(target.keys.len(), 2);
		assert_eq!(target.keys[0].algorithm, server::SecretAlgorithm::Aes256Gcm);
		assert_eq!(target.keys[0].id, "a");
		assert_eq!(target.keys[0].path, Path::new("/tmp/a"));
		assert_eq!(target.keys[1].algorithm, server::SecretAlgorithm::Aes256Gcm);
		assert_eq!(target.keys[1].id, "b");
		assert_eq!(target.keys[1].path, Path::new("/tmp/b"));
		assert!(
			deser_value::from_value::<Secrets>(&deser_value::value!({
				"keys": [{ "algorithm": "unknown", "id": "c", "path": "/tmp/c" }]
			}))
			.is_err()
		);
	}

	#[test]
	fn resolves_anonymous_ownership() {
		assert!(server::Authentication::default().anonymous_ownership());
		for (config, expected) in [
			(deser_value::value!({}), true),
			(deser_value::value!({ "users": false }), true),
			(deser_value::value!({ "users": true }), false),
			(
				deser_value::value!({ "users": { "providers": { "insecure": true } } }),
				false,
			),
			(deser_value::value!({ "anonymous_ownership": false }), false),
			(
				deser_value::value!({ "anonymous_ownership": true, "users": true }),
				true,
			),
		] {
			let source = deser_value::from_value(&config).unwrap();
			let target = resolve_authentication(source).unwrap();
			assert_eq!(target.anonymous_ownership(), expected);
		}
	}

	#[test]
	fn resolves_authentication_cache() {
		let source: Authentication = deser_value::from_value(&deser_value::value!({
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
		let source: Object = deser_value::from_value(&deser_value::value!({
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

		let source: ScyllaCache = deser_value::from_value(&deser_value::value!({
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
		let source: CapacityThreshold = deser_value::from_value(&deser_value::value!({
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

		let source: CapacityThreshold = deser_value::from_value(&deser_value::value!({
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

		let source = deser_value::value!({
			"kind": "ratio",
			"start_above": 0.9,
			"start_below": 0.1,
			"stop_at": 0.8,
		});
		assert!(deser_value::from_value::<CapacityThreshold>(&source).is_err());
	}

	#[test]
	fn parses_and_resolves_an_s3_archive() {
		let source: Config = deser_value::from_value(&deser_value::value!({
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
				"connect_retry": {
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
		assert_eq!(target.connect_retry.max_retries, 12);
		assert_eq!(target.region, "us-east-1");
		assert_eq!(target.secret_key, "secret");
	}

	#[test]
	fn resolves_s3_archive_path_style() {
		for path_style in [false, true] {
			let source: S3Archive = deser_value::from_value(&deser_value::value!({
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
		let source: Config = deser_value::from_value(&deser_value::value!({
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
		let source: Config = deser_value::from_value(&deser_value::value!({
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
	fn resolves_server_settings() {
		let defaults = resolve_server_config(&Config::default()).unwrap();
		assert!(defaults.version_check.enabled);
		assert!(defaults.remotes.entries.is_none());

		let source: Config = deser_value::from_value(&deser_value::value!({
			"checkpoints": true,
			"clock": { "start": "2026-01-01T00:00:00Z" },
			"error": { "internal_locations": true },
			"multi_server": true,
			"node": { "index_batch_size": 17 },
			"remotes": { "entries": {} },
			"responses": { "ttl": 42 },
			"runner": { "progress": { "log_delay": 3 }, "stdio": { "drained_ttl": 4 } },
			"scheduler": { "defaults": { "memory": 12345 } },
			"server": { "manager": "cli" },
			"temp": { "preserve": true },
			"version_check": { "enabled": false, "interval": 5 },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert!(target.checkpoints);
		assert!(target.clock.is_some());
		assert!(target.error.internal_locations);
		assert!(target.multi_server);
		assert_eq!(target.node.index_batch_size, 17);
		assert!(target.remotes.entries.unwrap().is_empty());
		assert_eq!(target.responses.time_to_live, Duration::from_secs(42));
		assert_eq!(target.runner.progress.log_delay, Duration::from_secs(3));
		assert_eq!(
			target.runner.stdio.drained_time_to_live,
			Duration::from_secs(4)
		);
		assert_eq!(target.scheduler.defaults.memory.max, Some(12345));
		assert!(target.manager.is_some());
		assert!(target.temp.preserve);
		assert!(!target.version_check.enabled);
		assert_eq!(target.version_check.interval, Duration::from_secs(5));
	}

	#[test]
	fn resolves_nested_limits_and_timeouts() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"process": {
				"children": { "default_page_size": 12 },
				"log": { "default_read_size": 8192, "ttl": 90 },
			},
			"runner": {
				"capacity": { "cpus": 2, "memory": 1024, "sandboxes": 3, "storage": 4096 },
				"log": { "buffer_size": 65536, "channel_capacity": 8 },
			},
			"sandbox": {
				"cgroup": { "cleanup_interval": 0.025, "cleanup_timeout": 4 },
				"processes": { "default_page_size": 13 },
			},
			"scheduler": {
				"offers": {
					"max_failures": 4,
					"max_pending": 7,
					"max_pending_per_runner": 2,
					"retry": { "backoff": 0.5 },
					"timeout": 6,
				},
			},
			"vfs": { "fuse": {
				"io_uring": { "max_worker_count": 5, "startup_timeout": 2 },
				"read_write": { "async_queue_depth": 32 },
			} },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(target.process.children.default_page_size, 12);
		assert_eq!(target.process.log.default_read_size, 8192);
		assert_eq!(target.process.log.time_to_live, Duration::from_secs(90));
		assert_eq!(target.runner.capacity.cpus, Some(2));
		assert_eq!(target.runner.capacity.memory, Some(1024));
		assert_eq!(target.runner.capacity.sandboxes, Some(3));
		assert_eq!(target.runner.capacity.storage, Some(4096));
		assert_eq!(target.runner.log.buffer_size, 65536);
		assert_eq!(target.runner.log.channel_capacity, 8);
		assert_eq!(
			target.sandbox.cgroup.cleanup_interval,
			Duration::from_millis(25)
		);
		assert_eq!(
			target.sandbox.cgroup.cleanup_timeout,
			Duration::from_secs(4)
		);
		assert_eq!(target.sandbox.processes.default_page_size, 13);
		let offers = target.scheduler.offers;
		assert_eq!(offers.max_failures, 4);
		assert_eq!(offers.max_pending, 7);
		assert_eq!(offers.max_pending_per_runner, 2);
		assert_eq!(offers.retry.backoff, Duration::from_millis(500));
		assert_eq!(offers.timeout, Duration::from_secs(6));
		let fuse = target.vfs.unwrap().fuse;
		assert_eq!(fuse.io_uring.max_worker_count, 5);
		assert_eq!(fuse.io_uring.startup_timeout, Duration::from_secs(2));
		assert_eq!(fuse.read_write.async_queue_depth, 32);
	}

	#[test]
	fn resolves_client_retries() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"regions": {
				"primary": "east",
				"client": { "request_retry": { "max_retries": 2 }, "stream_retry": { "max_retries": 0 } },
				"entries": [{ "name": "east", "url": "http://localhost", "request_retry": { "max_retries": 1 } }],
			},
			"remotes": { "client": { "stream_retry": { "max_retries": 4 } } },
		})).unwrap();
		let target = resolve_server_config(&source).unwrap();
		let regions = target.regions.entries.unwrap();
		let region = regions[0].client.arg();
		let remote = target.remotes.client.arg();

		assert_eq!(region.request_retry.max_retries, 1);
		assert_eq!(region.stream_retry.max_retries, 0);
		assert_eq!(remote.request_retry.max_retries, 5);
		assert_eq!(remote.stream_retry.max_retries, 4);
	}

	#[test]
	fn parses_primary_region() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"regions": { "primary": "ash0" },
			"region": "ewr0",
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(target.regions.primary.as_deref(), Some("ash0"));
		assert_eq!(target.region.as_deref(), Some("ewr0"));
	}

	#[test]
	fn parses_and_resolves_verification() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"index": { "kind": "lmdb" },
			"node": { "write_retry": { "max_retries": 7 } },
			"verification": {
				"search_delay": 0.025,
				"permissions": {
					"cache": { "enabled": true, "named_ttl": 5, "near_cache_capacity": 42, "ttl": 15 },
					"unnamed": false,
					"max_ancestor_hints": 7,
					"max_ancestor_retries": 2,
					"max_ancestor_visits": 100,
					"searches": { "unnamed": {
						"final": {
							"ancestor": { "max_edges": 2 },
							"descendant": { "max_edges": 3 },
							"subtree": { "max_objects": 4 },
						},
						"initial": { "ancestor": { "max_edges": 1 } },
					} },
				},
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(target.permission_cache_enabled());
		assert_eq!(target.node.write_retry.max_retries, 7);
		let verification = target.verification;
		assert_eq!(
			verification.permissions.cache.time_to_live,
			Duration::from_secs(15)
		);
		assert_eq!(
			verification.permissions.cache.named_time_to_live,
			Duration::from_secs(5)
		);
		assert_eq!(verification.permissions.cache.near_cache_capacity, 42);
		assert!(!verification.permissions.unnamed);
		assert_eq!(verification.permissions.max_ancestor_hints, 7);
		assert_eq!(verification.permissions.max_ancestor_retries, 2);
		assert_eq!(verification.permissions.max_ancestor_visits, 100);
		let searches = &verification.permissions.searches.unnamed;
		assert_eq!(searches.final_.ancestor.max_edges, 2);
		assert_eq!(searches.final_.descendant.max_edges, 3);
		assert_eq!(searches.final_.subtree.max_objects, 4);
		assert_eq!(searches.initial.ancestor.max_edges, 1);
		assert_eq!(
			searches.initial.descendant,
			server::PermissionSearch::default()
		);
		assert_eq!(
			searches.initial.subtree,
			server::PermissionSearches::disabled().subtree
		);
		assert_eq!(verification.search_delay, Duration::from_millis(25));
		assert_eq!(
			server::Verification::default().search_delay,
			Duration::from_millis(10)
		);
	}

	#[test]
	fn resolves_request_concurrency() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"indexer": {
				"request": {
					"concurrency": 3,
					"wait_batch_size": 123,
					"wait_concurrency": 5,
				},
				"archive_queue": { "concurrency": 4 },
				"index_queue": { "default": { "concurrency": 7 }, "priority": { "concurrency": 9 } },
			},
			"scheduler": { "request": { "concurrency": 6 } },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert_eq!(target.indexer.request.concurrency, 3);
		assert_eq!(target.indexer.request.wait_batch_size, 123);
		assert_eq!(target.indexer.request.wait_concurrency, 5);
		assert_eq!(target.indexer.archive_queue.concurrency, 4);
		assert_eq!(target.indexer.index_queue.default.concurrency, 7);
		assert_eq!(target.indexer.index_queue.priority.concurrency, 9);
		assert_eq!(target.scheduler.request.concurrency, 6);
	}

	#[test]
	fn parses_and_resolves_verification_permission_search_booleans() {
		let resolve = |searches| {
			let source =
				deser_value::from_value(&deser_value::value!({ "searches": searches })).unwrap();
			resolve_verification_permissions(&source).searches
		};
		let disabled = server::PermissionSearchPhases::disabled();
		let off = resolve(deser_value::value!(false));
		assert_eq!(off.named, disabled);
		assert_eq!(off.unnamed, disabled);
		let on = resolve(deser_value::value!(true));
		assert_eq!(on.named, server::PermissionSearchPhases::named());
		assert_eq!(on.unnamed, server::PermissionSearchPhases::unnamed());
		let defaults = resolve(deser_value::value!({"named":true, "unnamed": false}));
		assert_eq!(defaults, server::PermissionSearchSettings::default());
		for phase in [defaults.named.initial, defaults.named.final_] {
			assert_eq!(phase.ancestor.max_depth, 32);
			assert_eq!(phase.ancestor.max_edges, 4096);
			assert_eq!(phase.ancestor.max_nodes, 1024);
			assert_eq!(phase.ancestor.page_size, 64);
			assert_eq!(phase.descendant.max_nodes, 0);
			assert_eq!(phase.subtree.max_objects, 0);
		}
		let custom = resolve(
			deser_value::value!({"named":{"initial":false,"final":{"ancestor":{"max_nodes":5},"descendant":false,"subtree":false}}}),
		);
		assert_eq!(custom.named.initial, disabled.initial);
		assert_eq!(custom.named.final_.ancestor.max_nodes, 5);
		assert_eq!(custom.named.final_.ancestor.max_depth, 32);
	}

	#[test]
	fn parses_postgres_read_and_write_connections() {
		let source: Config = deser_value::from_value(&deser_value::value!({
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
		let source: Config = deser_value::from_value(&deser_value::value!({
			"checkout": { "enabled": false },
			"indexer": {
				"log_cache": false,
			},
			"usage": true,
		}))
		.unwrap();
		assert_eq!(source.checkout.unwrap().enabled, Some(false));
		assert!(matches!(source.usage, Some(BoolOr::Bool(true))));
		let target = resolve_server_config(&source).unwrap();
		assert!(!target.checkout.enabled);
		assert!(server::Config::default().checkout.enabled);
		let indexer = source.indexer.unwrap();
		assert!(matches!(indexer.log_cache, Some(BoolOr::Bool(false))));
	}

	#[test]
	fn selects_a_single_runner_backend() {
		for platform in ["kvm", "systrap"] {
			let source = deser_value::from_value(
				&deser_value::value!({ "backend": { "kind": "gvisor", "platform": platform } }),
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
			deser_value::from_value::<Runner>(
				&deser_value::value!({ "backend": { "kind": "gvisor", "platform": "unknown" } })
			)
			.is_err()
		);
	}

	#[test]
	fn runner_backend_settings_apply_only_to_supported_backends() {
		// Verify the host seccomp settings.
		for kind in ["builtin", "bubblewrap"] {
			let source: Runner = deser_value::from_value(&deser_value::value!({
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
		let source: Runner = deser_value::from_value(&deser_value::value!({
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
				deser_value::from_value::<Runner>(&deser_value::value!({
					"backend": { "kind": kind, "seccomp": "default" }
				}))
				.is_err()
			);
		}

		// Reject subordinate identity maps for external runtimes.
		for kind in ["bubblewrap", "gvisor"] {
			assert!(
				deser_value::from_value::<Runner>(&deser_value::value!({
					"backend": { "kind": kind, "uid_map": { "host": 100_000 } }
				}))
				.is_err()
			);
		}
		assert!(
			deser_value::from_value::<Runner>(&deser_value::value!({
				"resources": { "seccomp": "default" }
			}))
			.is_err()
		);
	}

	#[test]
	fn parses_and_resolves_runner_resources() {
		// Resolve the runner configuration.
		let source: Runner = deser_value::from_value(&deser_value::value!({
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
		let source: Runner = deser_value::from_value(&deser_value::value!({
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
		let source: Spawn = deser_value::from_value(&deser_value::value!({
			"create_delay": 0.25,
		}))
		.unwrap();
		let target = resolve_spawn(source);

		assert_eq!(target.create_delay, Duration::from_millis(250));
		assert_eq!(
			server::Spawn::default().create_delay,
			Duration::from_millis(10)
		);
	}

	#[test]
	fn parses_and_resolves_http_coalescing_target_size() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"http": { "coalescing_target_size": 32768 },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(target.http.coalescing_target_size, 32 * 1024);
	}

	#[test]
	fn rejects_zero_http_coalescing_target_size() {
		let source: Config = deser_value::from_value(&deser_value::value!({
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
		let source: Config = deser_value::from_value(&deser_value::value!({
			"database": {
				"kind": "sqlite",
				"index_queue": { "wakeup_interval": 0.1 },
			},
			"indexer": {
				"queue_checkpoint_interval": 0.2,
				"archive_queue": {
					"capacity": 11,
					"channel_capacity": 12,
					"concurrency": 13,
					"durable": true,
					"read_batch_size": 14,
					"sequence_reservation_size": 200,
					"write_concurrency": 41,
					"write_retry": {
						"max_retries": 4,
					},
				},
				"index_queue": {
					"default": {
						"capacity": 21,
						"channel_capacity": 22,
						"concurrency": 23,
						"durable": true,
						"read_batch_size": 24,
						"sequence_reservation_size": 300,
						"write_concurrency": 42,
					},
				},
			},
			"object": {
				"put": {
					"timeout": 0.15,
					"concurrent": true,
					"concurrent_cache_retry": {
						"backoff": 0.04,
						"jitter": 0.05,
						"max_delay": 0.06,
						"max_retries": 7,
					},
				},

			},
			"process": {
				"children": { "wakeup_interval": 0.4 },
				"log": { "cache_partition_total": 16, "time_to_live": 1800 },
				"status_wakeup_interval": 0.5,
				"stdio": { "wakeup_interval": 0.6 },
			},
			"sandbox": {
				"processes": { "wakeup_interval": 0.7 },
				"status_wakeup_interval": 0.8,
			},
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();

		assert_eq!(
			target.database.index_queue().wakeup_interval,
			Duration::from_millis(100)
		);
		let queue = &target.indexer.archive_queue;
		assert_eq!(queue.capacity, 11);
		assert_eq!(queue.channel_capacity, 12);
		assert_eq!(queue.concurrency, 13);
		assert!(queue.durable);
		assert_eq!(queue.read_batch_size, 14);
		assert_eq!(queue.sequence_reservation_size, 200);
		assert_eq!(queue.write_concurrency, 41);
		assert_eq!(queue.write_retry.backoff, Duration::from_millis(25));
		assert_eq!(queue.write_retry.jitter, Duration::from_millis(25));
		assert_eq!(queue.write_retry.max_delay, Duration::from_secs(1));
		assert_eq!(queue.write_retry.max_retries, 4);
		let queue = &target.indexer.index_queue.default;
		assert_eq!(queue.capacity, 21);
		assert_eq!(queue.channel_capacity, 22);
		assert_eq!(queue.concurrency, 23);
		assert!(queue.durable);
		assert_eq!(queue.read_batch_size, 24);
		assert_eq!(queue.sequence_reservation_size, 300);
		assert_eq!(queue.write_concurrency, 42);
		assert!(target.object.put.concurrent);
		assert_eq!(
			target.object.put.concurrent_cache_retry.backoff,
			Duration::from_millis(40)
		);
		assert_eq!(
			target.object.put.concurrent_cache_retry.jitter,
			Duration::from_millis(50)
		);
		assert_eq!(
			target.object.put.concurrent_cache_retry.max_delay,
			Duration::from_millis(60)
		);
		assert_eq!(target.object.put.concurrent_cache_retry.max_retries, 7);
		assert_eq!(target.object.put.timeout, Duration::from_millis(150));
		assert_eq!(
			target.indexer.queue_checkpoint_interval,
			Duration::from_millis(200)
		);
		assert_eq!(
			target.process.children.wakeup_interval,
			Duration::from_millis(400)
		);
		assert_eq!(target.process.log.cache_partition_total, 16);
		assert_eq!(target.process.log.time_to_live, Duration::from_mins(30));

		assert_eq!(
			target.process.status_wakeup_interval,
			Duration::from_millis(500)
		);
		assert_eq!(
			target.process.stdio.wakeup_interval,
			Duration::from_millis(600)
		);
		assert_eq!(
			target.sandbox.processes.wakeup_interval,
			Duration::from_millis(700)
		);
		assert_eq!(
			target.sandbox.status_wakeup_interval,
			Duration::from_millis(800)
		);
	}

	#[test]
	fn parses_and_resolves_indexer_groups() {
		let source: Config = deser_value::from_value(&deser_value::value!({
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
				"object_cache": {
					"partitions": {
						"end": 8,
						"start": 2,
					},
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
					"usage_aggregation": { "partitions": { "end": 7, "start": 1 } },
					"usage_propagation": { "partitions": { "end": 13, "start": 7 } },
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
		assert_eq!(target.indexer.object_cache.partitions.end, 8);
		assert_eq!(target.indexer.object_cache.partitions.start, 2);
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
		assert_eq!(target.indexer.updates.max_process_depth, Some(64));
		assert_eq!(
			target.indexer.updates.storage_and_metadata.partitions.end,
			12
		);
		assert_eq!(
			target.indexer.updates.storage_and_metadata.partitions.start,
			6
		);
		assert_eq!(target.indexer.updates.usage_propagation.partitions.end, 13);
		assert_eq!(target.indexer.updates.usage_propagation.partitions.start, 7);
		assert_eq!(target.indexer.updates.usage_aggregation.partitions.end, 7);
		assert_eq!(target.indexer.updates.usage_aggregation.partitions.start, 1);
	}

	#[test]
	fn parses_and_resolves_indexer_cleaning() {
		let source: Config = deser_value::from_value(&deser_value::value!({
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

		let source: Config = deser_value::from_value(&deser_value::value!({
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

		let source: Config = deser_value::from_value(&deser_value::value!({
			"indexer": { "cleaning": false },
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(!target.indexer.cleaning.enabled);
	}

	#[test]
	fn resolves_indexer_database_index_queue() {
		let source: Config = deser_value::from_value(&deser_value::value!({})).unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert!(target.indexer.database_index_queue.enabled);

		let source: Config = deser_value::from_value(&deser_value::value!({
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
				max_process_depth: Some(tangram_cli_core::config::Limit::Finite(55)),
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
				usage_aggregation: None,
				usage_propagation: Some(IndexerUpdate {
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
		assert_eq!(target.updates.max_process_depth, Some(55));
		assert_eq!(target.updates.storage_and_metadata.batch_size, 22);
		assert_eq!(target.updates.storage_and_metadata.concurrency, 3);
		assert_eq!(target.updates.storage_and_metadata.partitions.end, 10);
		assert_eq!(target.updates.storage_and_metadata.partitions.start, 4);
		assert_eq!(target.updates.usage_propagation.batch_size, 33);
		assert_eq!(target.updates.usage_propagation.concurrency, 4);
		assert_eq!(target.updates.usage_propagation.partitions.end, 11);
		assert_eq!(target.updates.usage_propagation.partitions.start, 5);
	}

	#[test]
	fn resolves_fdb_read_concurrency() {
		let read = FdbIndexRead {
			batch_size: Some(3),
			concurrency: Some(7),
			queue_size: None,
		};
		let source = FdbIndex {
			read: Some(read),
			..FdbIndex::default()
		};
		let target = resolve_fdb_index(source);

		assert_eq!(target.read.batch_size, 3);
		assert_eq!(target.read.concurrency, 7);
	}

	#[test]
	fn resolves_index_write_transaction_limits() {
		let fdb = resolve_fdb_index(FdbIndex::default());
		let lmdb = resolve_lmdb_index(LmdbIndex::default());
		assert_eq!(fdb.write.default.batch_size, None);
		assert_eq!(fdb.write.priority.batch_size, Some(1));
		assert_eq!(lmdb.write.default.batch_size, None);
		assert_eq!(lmdb.write.priority.batch_size, None);

		for kind in ["fdb", "lmdb"] {
			let source: Config = deser_value::from_value(&deser_value::value!({
				"index": {
					"kind": kind,
					"write": {
						"default": { "batch_size": 8, "batch_bytes": 4096 },
						"priority": { "batch_size": 2, "batch_bytes": 2048 }
					}
				}
			}))
			.unwrap();
			let target = resolve_server_config(&source).unwrap();
			let (default, priority) = match target.index {
				server::Index::Fdb(index) => (index.write.default, index.write.priority),
				server::Index::Lmdb(index) => (index.write.default, index.write.priority),
			};
			assert_eq!(default.batch_bytes, Some(4096));
			assert_eq!(default.batch_size, Some(8));
			assert_eq!(priority.batch_bytes, Some(2048));
			assert_eq!(priority.batch_size, Some(2));
		}
	}

	#[test]
	fn resolves_explicit_infinity_and_zero_retries() {
		let source: Config = deser_value::from_value(&deser_value::value!({
			"node": { "write_retry": { "max_retries": 0 } },
			"runner": { "resources": { "max_duration": "inf", "max_pids": "inf" } },
			"indexer": { "capture": { "max_nodes": "inf" } },
			"scheduler": { "offers": { "max_pending": "inf" } },
			"verification": { "permissions": { "max_ancestor_visits": "inf" } }
		}))
		.unwrap();
		let target = resolve_server_config(&source).unwrap();
		assert_eq!(target.node.write_retry.max_retries, 0);
		assert_eq!(target.runner.resources.max_duration, None);
		assert_eq!(target.runner.resources.max_pids, None);
		assert_eq!(target.indexer.capture.max_nodes, usize::MAX);
		assert_eq!(target.scheduler.offers.max_pending, usize::MAX);
		assert_eq!(
			target.verification.permissions.max_ancestor_visits,
			usize::MAX
		);
	}

	#[test]
	fn infinite_limits_override_finite_defaults() {
		for kind in ["fdb", "lmdb"] {
			let source: Config = deser_value::from_value(&deser_value::value!({
				"index": {"kind": kind, "write": {"priority": {"batch_size":"inf","batch_bytes":"inf"}}},
				"indexer": {"updates":{"max_process_depth":"inf"}}
			}))
			.unwrap();
			let target = resolve_server_config(&source).unwrap();
			let priority = match target.index {
				server::Index::Fdb(index) => index.write.priority,
				server::Index::Lmdb(index) => index.write.priority,
			};
			assert_eq!(priority.batch_size, None);
			assert_eq!(priority.batch_bytes, None);
			assert_eq!(target.indexer.updates.max_process_depth, None);
		}
	}

	#[test]
	fn resolves_fdb_transaction_size_limit() {
		let source = FdbIndex {
			transaction_size_limit: Some(65_536),
			..FdbIndex::default()
		};
		let target = resolve_fdb_index(source);
		assert_eq!(target.transaction_size_limit, Some(65_536));

		let target = resolve_fdb_index(FdbIndex::default());
		assert_eq!(target.transaction_size_limit, None);
	}

	#[test]
	fn resolves_index_partition_totals() {
		let fdb = resolve_fdb_index(FdbIndex {
			cleaning_partition_total: Some(128),
			permissions_partition_total: Some(256),
			storage_and_metadata_partition_total: Some(512),
			usage_aggregation_partition_total: Some(512),
			usage_propagation_partition_total: Some(1_024),
			..FdbIndex::default()
		});
		let lmdb = resolve_lmdb_index(LmdbIndex {
			usage_aggregation_partition_total: Some(2),
			..LmdbIndex::default()
		});

		assert_eq!(fdb.cleaning_partition_total, 128);
		assert_eq!(fdb.permissions_partition_total, 256);
		assert_eq!(fdb.storage_and_metadata_partition_total, 512);
		assert_eq!(fdb.usage_propagation_partition_total, 1_024);
		assert_eq!(fdb.usage_aggregation_partition_total, 512);
		assert_eq!(lmdb.usage_aggregation_partition_total, 2);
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
