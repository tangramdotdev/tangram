use {futures::FutureExt as _, indoc::indoc, tangram_client::prelude::*};

mod archive;
mod capacity;
mod error;
mod flush;
mod index;
mod log;
mod object;
mod permission;
mod queue;

#[derive(Clone, derive_more::Debug)]
pub struct Config {
	pub addr: String,

	pub capacity: Option<CapacityConfig>,

	pub connections: Option<usize>,

	pub get_by_positions_batch_size: usize,

	pub keepalive: bool,

	pub keyspace: String,

	pub object_concurrency: usize,

	pub partition_offset: u64,

	#[debug(skip)]
	pub password: Option<String>,

	pub speculative_execution: Option<SpeculativeExecution>,

	pub username: Option<String>,
}

#[derive(Clone, Debug)]
pub struct CapacityConfig {
	pub available_query: String,
	pub time_to_live: std::time::Duration,
	pub total_query: String,
	pub url: String,
}

#[derive(Clone, Debug)]
pub enum SpeculativeExecution {
	Percentile {
		max_retry_count: usize,
		percentile: f64,
	},
	Simple {
		max_retry_count: usize,
		retry_interval: std::time::Duration,
	},
}

pub struct Cache {
	capacity: Option<capacity::Client>,
	get_by_positions_batch_size: usize,
	object_concurrency: usize,
	partition_offset: u64,
	statements: Statements,
	session: scylla::client::session::Session,
}

struct Statements {
	archive: archive::Statements,
	contains_object: scylla::statement::prepared::PreparedStatement,
	delete_object: scylla::statement::prepared::PreparedStatement,
	delete_object_cache_entry: scylla::statement::prepared::PreparedStatement,
	delete_object_for_put: scylla::statement::prepared::PreparedStatement,
	get_object: scylla::statement::prepared::PreparedStatement,
	get_object_cache_entries: scylla::statement::prepared::PreparedStatement,
	get_object_for_put: scylla::statement::prepared::PreparedStatement,
	get_object_info: scylla::statement::prepared::PreparedStatement,
	get_object_info_for_put: scylla::statement::prepared::PreparedStatement,
	index: index::Statements,
	log: log::Statements,
	permission: permission::Statements,
	put_object: scylla::statement::prepared::PreparedStatement,
	put_object_cache_entry: scylla::statement::prepared::PreparedStatement,
}

impl Cache {
	pub async fn new(config: &Config) -> tg::Result<Self> {
		physical_partition(0, config.partition_offset)?;
		if config.get_by_positions_batch_size == 0 {
			return Err(tg::error!(
				"the Scylla cache get by positions batch size must be greater than zero"
			));
		}
		if config.object_concurrency == 0 {
			return Err(tg::error!(
				"the Scylla cache object concurrency must be greater than zero"
			));
		}

		let mut builder =
			scylla::client::session_builder::SessionBuilder::new().known_node(&config.addr);
		if !config.keepalive {
			builder.config.keepalive_interval = None;
			builder.config.keepalive_timeout = None;
		}
		if let (Some(username), Some(password)) = (&config.username, &config.password) {
			builder = builder.user(username, password);
		}
		let execution_profile = if let Some(speculative_execution) = &config.speculative_execution {
			let policy: std::sync::Arc<
				dyn scylla::policies::speculative_execution::SpeculativeExecutionPolicy,
			> = match speculative_execution {
				SpeculativeExecution::Percentile {
					max_retry_count,
					percentile,
				} => {
					let entry = scylla::policies::speculative_execution::PercentileSpeculativeExecutionPolicy {
						max_retry_count: *max_retry_count,
						percentile: *percentile,
					};
					std::sync::Arc::new(entry)
				},
				SpeculativeExecution::Simple {
					max_retry_count,
					retry_interval,
				} => {
					let entry =
						scylla::policies::speculative_execution::SimpleSpeculativeExecutionPolicy {
							max_retry_count: *max_retry_count,
							retry_interval: *retry_interval,
						};
					std::sync::Arc::new(entry)
				},
			};
			let handle = scylla::client::execution_profile::ExecutionProfile::builder()
				.speculative_execution_policy(Some(policy))
				.build()
				.into_handle();
			Some(handle)
		} else {
			None
		};
		if let Some(connections) = config.connections.and_then(std::num::NonZeroUsize::new) {
			builder = builder.pool_size(scylla::client::PoolSize::PerHost(connections));
		}
		let session = builder.build().boxed().await.map_err(
			|error| tg::error!(!error, addr = %config.addr, "failed to build the session"),
		)?;
		session.use_keyspace(&config.keyspace, true).await.map_err(
			|error| tg::error!(!error, keyspace = %config.keyspace, "failed to use the keyspace"),
		)?;

		// Delete the put and every earlier put, so that cleaning does not leave the rows of superseded puts behind.
		let statement = indoc!(
			"
				delete from objects
				where id = ? and put <= ?;
			"
		);
		let mut delete_object = session
			.prepare(statement)
			.await
			.map_err(|error| tg::error!(!error, "failed to prepare the delete statement"))?;
		delete_object.set_consistency(scylla::statement::Consistency::LocalQuorum);
		delete_object.set_is_idempotent(true);

		// Delete only the put, so that evicting or rolling back a put does not delete an earlier put whose index batch may be pending.
		let statement = indoc!(
			"
				delete from objects
				where id = ? and put = ?;
			"
		);
		let mut delete_object_for_put = session.prepare(statement).await.map_err(|error| {
			tg::error!(
				!error,
				"failed to prepare the delete object for put statement"
			)
		})?;
		delete_object_for_put.set_consistency(scylla::statement::Consistency::LocalQuorum);
		delete_object_for_put.set_is_idempotent(true);

		let statement = indoc!(
			"
				select bytes, put
				from objects
				where id = ?
				limit 1;
			"
		);
		let mut get_object = session
			.prepare(statement)
			.await
			.map_err(|error| tg::error!(!error, "failed to prepare the get statement"))?;
		get_object.set_consistency(scylla::statement::Consistency::One);
		get_object.set_is_idempotent(true);

		let statement = indoc!(
			"
				select bytes, put
				from objects
				where id = ? and put = ?;
			"
		);
		let mut get_object_for_put = session.prepare(statement).await.map_err(|error| {
			tg::error!(!error, "failed to prepare the get object for put statement")
		})?;
		get_object_for_put.set_consistency(scylla::statement::Consistency::One);
		get_object_for_put.set_is_idempotent(true);

		let mut get_object_info = session
			.prepare("select writetime(bytes), put from objects where id = ? limit 1;")
			.await
			.map_err(|error| tg::error!(!error, "failed to prepare the object info statement"))?;
		get_object_info.set_consistency(scylla::statement::Consistency::One);
		get_object_info.set_is_idempotent(true);
		let mut get_object_info_for_put = session
			.prepare("select writetime(bytes), put from objects where id = ? and put = ?;")
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					"failed to prepare the object info for put statement"
				)
			})?;
		get_object_info_for_put.set_consistency(scylla::statement::Consistency::One);
		get_object_info_for_put.set_is_idempotent(true);

		let statement = indoc!(
			"
				select put
				from objects
				where id = ? and put = ?;
			"
		);
		let mut contains_object = session.prepare(statement).await.map_err(|error| {
			tg::error!(!error, "failed to prepare the contains object statement")
		})?;
		contains_object.set_consistency(scylla::statement::Consistency::One);
		contains_object.set_is_idempotent(true);

		let statement = indoc!(
			"
				insert into objects (bytes, id, put)
				values (?, ?, ?);
			"
		);
		let mut put_object = session
			.prepare(statement)
			.await
			.map_err(|error| tg::error!(!error, "failed to prepare the put statement"))?;
		put_object.set_consistency(scylla::statement::Consistency::LocalQuorum);
		put_object.set_is_idempotent(true);

		let statement = indoc!(
			"
				delete from object_cache
				where partition = ? and cache = ?;
			"
		);
		let mut delete_object_cache_entry = session.prepare(statement).await.map_err(|error| {
			tg::error!(
				!error,
				"failed to prepare the delete object cache entry statement"
			)
		})?;
		delete_object_cache_entry.set_consistency(scylla::statement::Consistency::LocalQuorum);
		delete_object_cache_entry.set_is_idempotent(true);

		let statement = indoc!(
			"
				select cache, object, partition, put
				from object_cache
				where partition = ?
				limit ?;
			"
		);
		let mut get_object_cache_entries = session.prepare(statement).await.map_err(|error| {
			tg::error!(
				!error,
				"failed to prepare the get object cache entries statement"
			)
		})?;
		get_object_cache_entries.set_consistency(scylla::statement::Consistency::LocalQuorum);
		get_object_cache_entries.set_is_idempotent(true);

		let statement = indoc!(
			"
				insert into object_cache (cache, object, partition, put)
				values (?, ?, ?, ?);
			"
		);
		let mut put_object_cache_entry = session.prepare(statement).await.map_err(|error| {
			tg::error!(
				!error,
				"failed to prepare the put object cache entry statement"
			)
		})?;
		put_object_cache_entry.set_consistency(scylla::statement::Consistency::LocalQuorum);
		put_object_cache_entry.set_is_idempotent(true);

		if let Some(handle) = &execution_profile {
			for statement in [
				&mut contains_object,
				&mut delete_object,
				&mut delete_object_cache_entry,
				&mut delete_object_for_put,
				&mut get_object,
				&mut get_object_cache_entries,
				&mut get_object_for_put,
				&mut get_object_info,
				&mut get_object_info_for_put,
				&mut put_object,
				&mut put_object_cache_entry,
			] {
				statement.set_execution_profile_handle(Some(handle.clone()));
			}
		}
		let log = log::Statements::new(&session).await?;
		let archive = archive::Statements::new(&session, execution_profile.as_ref()).await?;
		let index = index::Statements::new(&session, execution_profile.as_ref()).await?;
		let permission = permission::Statements::new(&session, execution_profile.as_ref()).await?;

		let capacity = config
			.capacity
			.as_ref()
			.map(capacity::Client::new)
			.transpose()?;
		let scylla = Self {
			capacity,
			get_by_positions_batch_size: config.get_by_positions_batch_size,
			object_concurrency: config.object_concurrency,
			partition_offset: config.partition_offset,
			statements: Statements {
				archive,
				contains_object,
				delete_object,
				delete_object_cache_entry,
				delete_object_for_put,
				get_object,
				get_object_cache_entries,
				get_object_for_put,
				get_object_info,
				get_object_info_for_put,
				index,
				log,
				permission,
				put_object,
				put_object_cache_entry,
			},
			session,
		};

		Ok(scylla)
	}
}

impl tangram_cache::Cache for Cache {
	async fn flush(&self) -> tg::Result<()> {
		self.flush().await
	}

	async fn try_get_capacity(&self) -> tg::Result<Option<tangram_cache::capacity::Capacity>> {
		self.try_get_capacity().await
	}
}

fn logical_partition(partition: i64, offset: u64) -> tg::Result<u64> {
	let partition = u64::try_from(partition)
		.map_err(|_| tg::error!(%partition, "the physical object cache partition was negative"))?;
	let partition = partition.checked_sub(offset).ok_or_else(
		|| tg::error!(%offset, %partition, "the physical object cache partition preceded the configured offset"),
	)?;

	Ok(partition)
}

fn physical_partition(partition: u64, offset: u64) -> tg::Result<i64> {
	let partition = partition
		.checked_add(offset)
		.and_then(|partition| i64::try_from(partition).ok())
		.ok_or_else(
			|| tg::error!(%offset, %partition, "the physical object cache partition exceeded an i64"),
		)?;

	Ok(partition)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn partition_offset_round_trips() {
		let partition = physical_partition(7, 42).unwrap();
		assert_eq!(partition, 49);
		assert_eq!(logical_partition(partition, 42).unwrap(), 7);
	}

	#[test]
	fn partition_offset_rejects_overflow() {
		assert!(physical_partition(u64::MAX, 1).is_err());
		assert!(logical_partition(41, 42).is_err());
	}
}
