use {
	crate::request::{Clean, Request},
	crossbeam_channel as crossbeam, foundationdb_tuple as fdbt, heed as lmdb,
	std::{path::PathBuf, sync::Arc},
	tangram_client::prelude::*,
};

mod ancestor;
mod capture;
mod checkout;
mod clean;
mod delegation;
mod group;
mod indexer;
mod key;
mod node;
mod object;
mod organization;
mod page;
mod permission;
mod process;
mod reader;
mod request;
mod runner;
mod sandbox;
mod scheduler;
mod secret;
mod tag;
#[cfg(test)]
mod tests;
mod update;
mod usage;
mod user;
mod verify;
mod visible;
mod write;
mod writer;

pub(crate) use key::{Key, Kind};

#[derive(Clone, Debug)]
pub struct Config {
	pub map_size: usize,
	pub max_process_depth: Option<u64>,
	pub max_readers: u32,
	pub object_permission_time_to_touch: std::time::Duration,
	pub path: PathBuf,
	pub posix_sem_prefix: Option<String>,
	pub process_data_fragment_size: usize,
	pub process_permission_time_to_touch: std::time::Duration,
	pub read_channel_capacity: usize,
	pub read_request_batch_size: usize,
	pub read_transaction_concurrency: usize,
	pub write_batches: tangram_index::write::Batches,
	pub usage_aggregation_partition_total: u64,
	pub write_channel_capacity: usize,
}

pub struct Index {
	#[cfg_attr(not(test), allow(dead_code))]
	db: Db,
	env: lmdb::Env,
	reader_handles: Vec<std::thread::JoinHandle<()>>,
	reader_sender: Option<tangram_index::read::Sender>,
	#[cfg_attr(not(test), allow(dead_code))]
	subspace: fdbt::Subspace,
	usage_aggregation_partition_total: u64,
	writer_handle: Option<std::thread::JoinHandle<()>>,
	writer_sender_high: Option<writer::RequestSender>,
	writer_sender_low: Option<writer::RequestSender>,
	writer_sender_medium: Option<writer::RequestSender>,
}

type Db = lmdb::Database<'static, lmdb::types::Bytes, lmdb::types::Bytes>;

impl Index {
	pub fn new(config: &Config) -> tg::Result<Self> {
		Self::validate_config(config)?;

		std::fs::OpenOptions::new()
			.create(true)
			.truncate(false)
			.read(true)
			.write(true)
			.open(&config.path)
			.map_err(
				|error| tg::error!(!error, path = %config.path.display(), "failed to open the lmdb file"),
			)?;
		let mut options = lmdb::EnvOpenOptions::new();
		options
			.map_size(config.map_size)
			.max_dbs(3)
			.max_readers(config.max_readers);
		// SAFETY: The index writes to the mapped data only through LMDB transactions.
		unsafe {
			options.flags(
				lmdb::EnvFlags::NO_SUB_DIR | lmdb::EnvFlags::NO_SYNC | lmdb::EnvFlags::WRITE_MAP,
			);
		}
		if let Some(prefix) = &config.posix_sem_prefix {
			options.semaphore_name(prefix.clone());
		}
		// SAFETY: The index accesses the database and its lock file only through LMDB.
		let env = unsafe {
			options.open(&config.path).map_err(|error| {
				tg::error!(!error, path = %config.path.display(), "failed to open the lmdb environment")
			})?
		};
		let transaction = env.write_txn().unwrap();
		let db = env
			.create_databases_and_commit(transaction, |opener, transaction| {
				opener
					.create_database(transaction, None)
					.map(lmdb::CommitOrAbort::<_, ()>::Commit)
			})
			.map_err(|error| tg::error!(!error, "failed to create the database"))?
			.unwrap_commit();

		let (writer_sender_high, writer_receiver_high) =
			crossbeam::bounded(config.write_channel_capacity);
		let (writer_sender_medium, writer_receiver_medium) =
			crossbeam::bounded(config.write_channel_capacity);
		let (writer_sender_low, writer_receiver_low) =
			crossbeam::bounded(config.write_channel_capacity);

		let subspace = fdbt::Subspace::all();

		// Spawn the reader tasks.
		let (reader_sender, reader_receiver) =
			tokio::sync::mpsc::channel(config.read_channel_capacity);
		let reader_receiver = Arc::new(std::sync::Mutex::new(reader_receiver));
		let reader_handles = Vec::from_fn(config.read_transaction_concurrency, |_| {
			let env = env.clone();
			let reader_receiver = reader_receiver.clone();
			let subspace = subspace.clone();
			let read_request_batch_size = config.read_request_batch_size;
			std::thread::spawn(move || {
				Self::reader_task(&reader::Arg {
					db,
					env,
					read_request_batch_size,
					receiver: reader_receiver,
					subspace,
					#[cfg(test)]
					test_hook: None,
				});
			})
		});

		// Spawn the writer task.
		let writer_handle = std::thread::spawn({
			let env = env.clone();
			let subspace = subspace.clone();
			let max_process_depth = config.max_process_depth;
			let object_permission_time_to_touch = config.object_permission_time_to_touch;
			let process_data_fragment_size = config.process_data_fragment_size;
			let process_permission_time_to_touch = config.process_permission_time_to_touch;
			let usage_aggregation_partition_total = config.usage_aggregation_partition_total;
			let batches = config.write_batches;
			move || {
				Self::writer_task(writer::Arg {
					db: &db,
					env: &env,
					max_process_depth,
					object_permission_time_to_touch,
					process_data_fragment_size,
					process_permission_time_to_touch,
					receiver_high: &writer_receiver_high,
					receiver_low: &writer_receiver_low,
					receiver_medium: &writer_receiver_medium,
					subspace: &subspace,
					batches,
					usage_aggregation_partition_total,
				});
			}
		});

		Ok(Self {
			db,
			env,
			reader_handles,
			reader_sender: Some(reader_sender),
			subspace,
			usage_aggregation_partition_total: config.usage_aggregation_partition_total,
			writer_handle: Some(writer_handle),
			writer_sender_high: Some(writer_sender_high),
			writer_sender_low: Some(writer_sender_low),
			writer_sender_medium: Some(writer_sender_medium),
		})
	}

	fn validate_config(config: &Config) -> tg::Result<()> {
		if config.max_readers == 0 {
			return Err(tg::error!(
				"the LMDB index max readers must be greater than zero"
			));
		}
		if config.process_data_fragment_size == 0 {
			return Err(tg::error!(
				"the LMDB index process data fragment size must be greater than zero"
			));
		}
		if config.read_channel_capacity == 0 {
			return Err(tg::error!(
				"the LMDB index read channel capacity must be greater than zero"
			));
		}
		if config.read_request_batch_size == 0 {
			return Err(tg::error!(
				"the LMDB index read request batch size must be greater than zero"
			));
		}
		if config.read_transaction_concurrency == 0 {
			return Err(tg::error!(
				"the LMDB index read transaction concurrency must be greater than zero"
			));
		}
		if config.usage_aggregation_partition_total == 0 {
			return Err(tg::error!(
				"the LMDB index usage aggregation partition total must be greater than zero"
			));
		}
		if config.write_channel_capacity == 0 {
			return Err(tg::error!(
				"the LMDB index write channel capacity must be greater than zero"
			));
		}
		for batch in [config.write_batches.default, config.write_batches.priority] {
			if batch.batch_bytes == Some(0) || batch.batch_size == Some(0) {
				return Err(tg::error!(
					"index write batch limits must be greater than zero"
				));
			}
		}

		Ok(())
	}

	fn pack<T: fdbt::TuplePack>(subspace: &fdbt::Subspace, key: &T) -> Vec<u8> {
		subspace.pack(key)
	}

	fn unpack<'a, T: fdbt::TupleUnpack<'a>>(
		subspace: &fdbt::Subspace,
		bytes: &'a [u8],
	) -> tg::Result<T> {
		subspace
			.unpack(bytes)
			.map_err(|error| tg::error!(!error, "failed to unpack key"))
	}

	pub async fn get_transaction_id(&self) -> tg::Result<u64> {
		let response = self
			.send_read_request(tangram_index::read::Request::GetTransactionId)
			.await?;
		let tangram_index::read::Response::GetTransactionId(output) = response else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub async fn sync(&self) -> tg::Result<()> {
		tokio::task::spawn_blocking({
			let env = self.env.clone();
			move || {
				env.force_sync()
					.map_err(|error| tg::error!(!error, "failed to sync"))
			}
		})
		.await
		.map_err(|error| tg::error!(!error, "failed to join the task"))??;
		Ok(())
	}
}

impl Drop for Index {
	fn drop(&mut self) {
		drop(self.reader_sender.take());
		drop(self.writer_sender_high.take());
		drop(self.writer_sender_low.take());
		drop(self.writer_sender_medium.take());
		for handle in self.reader_handles.drain(..) {
			handle.join().ok();
		}
		if let Some(handle) = self.writer_handle.take() {
			handle.join().ok();
		}
	}
}

impl tangram_index::Index for Index {
	async fn advance_ancestor_paths(
		&self,
		paths: tangram_index::ancestors::Paths,
	) -> tg::Result<tangram_index::ancestors::Paths> {
		let request = tangram_index::read::Request::AncestorPaths(Box::new(paths));
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::AncestorPaths(paths) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(*paths)
	}

	async fn read_verification_facts(
		&self,
		requests: Vec<tangram_index::verify::facts::Request>,
	) -> tg::Result<Vec<tangram_index::verify::facts::Output>> {
		self.read_verification_facts(requests).await
	}

	async fn contains_ids(&self, ids: &[tg::Id]) -> tg::Result<Vec<bool>> {
		self.contains_ids(ids).await
	}

	async fn list_children(
		&self,
		args: Vec<tangram_index::list::Arg>,
		principal: &tg::Principal,
	) -> tg::Result<Vec<Vec<tangram_index::list::Node>>> {
		let request = tangram_index::read::Request::ListChildren {
			args,
			principal: principal.clone(),
		};
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::ListChildren(nodes) = response else {
			return Err(tg::error!("unexpected read response"));
		};
		Ok(nodes)
	}

	async fn visible(&self, ids: &[tg::Id], principal: &tg::Principal) -> tg::Result<Vec<bool>> {
		self.visible(ids, principal).await
	}

	async fn write(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tg::Result<Vec<tangram_index::write::Output>>> {
		self.write(arg).await
	}

	async fn try_get_ancestors(&self, id: &tg::Id) -> tg::Result<Option<Vec<tg::Id>>> {
		self.try_get_ancestors(id).await
	}

	async fn try_get_ids_for_specifiers(
		&self,
		specifiers: &[tg::Specifier],
	) -> tg::Result<Vec<Option<tg::Id>>> {
		self.try_get_ids_for_specifiers(specifiers).await
	}

	async fn get_subjects_for_principal(
		&self,
		principal: &tg::Principal,
	) -> tg::Result<Vec<tg::authorization::Subject>> {
		self.get_subjects_for_principal(principal).await
	}

	async fn try_get_specifiers_for_ids(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tg::Specifier>>> {
		self.try_get_specifiers_for_ids(ids).await
	}

	async fn try_get_oldest_update_transaction_id(
		&self,
		kind: tangram_index::update::Kind,
		now: jiff::Timestamp,
	) -> tg::Result<Option<u64>> {
		self.try_get_oldest_update_transaction_id(kind, now).await
	}

	async fn update(
		&self,
		arg: tangram_index::update::Arg,
	) -> tg::Result<tangram_index::update::Output> {
		self.update(arg).await
	}

	async fn clean(
		&self,
		arg: tangram_index::clean::Arg,
	) -> tg::Result<tangram_index::clean::Output> {
		self.clean(arg).await
	}

	async fn get_transaction_id(&self) -> tg::Result<u64> {
		self.get_transaction_id().await
	}

	async fn sync(&self) -> tg::Result<()> {
		self.sync().await
	}

	fn cleaning_partition_total(&self) -> u64 {
		1
	}

	fn permissions_partition_total(&self) -> u64 {
		1
	}

	fn storage_and_metadata_partition_total(&self) -> u64 {
		1
	}

	fn usage_propagation_partition_total(&self) -> u64 {
		1
	}
}
