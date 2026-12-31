use {
	crate::{Server, Session, database::Transaction},
	futures::{future::BoxFuture, stream::BoxStream},
	std::{collections::BTreeSet, ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// Queues whose acknowledged writes must be visible before a read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Writes {
	Priority,
	Indexers,
	Database,
	Both,
}

/// The indexer component.
pub trait Component: crate::Component {
	fn index<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::index::Arg,
	) -> BoxFuture<'a, tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<()>>>>>;

	fn wait_for_writes(
		&self,
		writes: Writes,
		updates: BTreeSet<tg::index::Update>,
	) -> BoxFuture<'_, tg::Result<()>>;

	fn wait_for_snapshot(
		&self,
		writes: Writes,
	) -> BoxFuture<'_, tg::Result<tangram_index::update::Snapshot>>;

	fn wait_for_updates(
		&self,
		snapshot: tangram_index::update::Snapshot,
		updates: BTreeSet<tg::index::Update>,
	) -> BoxFuture<'_, tg::Result<()>>;

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>>;

	fn clean_batch<'a>(
		&'a self,
		server: &'a Server,
		arg: CleanBatchArg,
	) -> BoxFuture<'a, tg::Result<tangram_index::clean::Output>>;

	fn enqueue_database_index_queue_with_transaction<'a>(
		&'a self,
		server: &'a Server,
		transaction: &'a Transaction<'_>,
		arg: &'a tangram_index::write::Arg,
	) -> BoxFuture<'a, tg::Result<ControlFlow<(), crate::database::Error>>>;

	fn enqueue<'a>(&'a self, server: &'a Server, arg: EnqueueArg) -> BoxFuture<'a, tg::Result<()>>;

	fn spawn_publish_database_index_queue_notification_task(&self, server: &Server);
}

pub struct CleanBatchArg {
	pub batch_size: usize,
	pub now: i64,
	pub object_time_to_live: Duration,
	pub partition_end: u64,
	pub partition_start: u64,
	pub process_time_to_live: Duration,
	pub sandbox_time_to_live: Duration,

	/// The margin before the creation of the oldest unfinished process, within which the clean keeps every item.
	pub time_to_touch: Duration,

	/// The usage to expire, if any.
	pub usage: Option<tangram_index::clean::Usage>,
}

/// The archive writes and the index writes to enqueue with an indexer.
#[derive(Clone, Debug, Default, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct EnqueueArg {
	#[tangram_serialize(id = 0)]
	pub archive: crate::archive::write::Arg,

	#[tangram_serialize(id = 1)]
	pub index: tangram_index::write::Arg,
}

/// Get the usage for a clean to expire in a range of usage partitions, if usage is enabled and the range is not empty.
#[must_use]
pub fn clean_usage(
	server: &Server,
	partition_start: u64,
	partition_end: u64,
) -> Option<tangram_index::clean::Usage> {
	let config = server.config.usage;
	if !config.enabled {
		return None;
	}
	let partition_total = server.index.usage_aggregation_partition_total();
	let partition_end = partition_end.min(partition_total);
	let partition_start = partition_start.min(partition_total);
	if partition_end <= partition_start {
		return None;
	}
	let usage = tangram_index::clean::Usage {
		day_time_to_live: config.day_time_to_live,
		delta_time_to_live: config.delta_time_to_live,
		hour_time_to_live: config.hour_time_to_live,
		month_time_to_live: config.month_time_to_live,
		partition_end,
		partition_start,
		week_time_to_live: config.week_time_to_live,
	};

	Some(usage)
}

impl EnqueueArg {
	/// Create an arg that enqueues index writes without archive writes.
	#[must_use]
	pub fn with_index(index: tangram_index::write::Arg) -> Self {
		Self {
			archive: crate::archive::write::Arg::default(),
			index,
		}
	}
}

impl Session {
	pub async fn wait_for_priority_index_writes(&self) -> tg::Result<()> {
		self.wait_for_index(Writes::Priority, BTreeSet::new()).await
	}

	pub async fn wait_for_index_writes(&self) -> tg::Result<()> {
		self.wait_for_index(Writes::Indexers, BTreeSet::new()).await
	}

	pub async fn wait_for_database_index_writes(&self) -> tg::Result<()> {
		self.wait_for_index(Writes::Database, BTreeSet::new()).await
	}

	pub async fn wait_for_index(
		&self,
		writes: Writes,
		updates: BTreeSet<tg::index::Update>,
	) -> tg::Result<()> {
		let wait = self
			.server
			.components
			.indexer
			.wait_for_writes(writes, updates);
		self.await_index_wait(wait).await
	}

	pub async fn wait_for_index_writes_with_snapshot(
		&self,
		writes: Writes,
	) -> tg::Result<tangram_index::update::Snapshot> {
		self.await_index_wait(self.server.components.indexer.wait_for_snapshot(writes))
			.await
	}

	pub async fn wait_for_index_updates(
		&self,
		snapshot: tangram_index::update::Snapshot,
		updates: BTreeSet<tg::index::Update>,
	) -> tg::Result<()> {
		if updates.is_empty() {
			return Ok(());
		}
		self.await_index_wait(
			self.server
				.components
				.indexer
				.wait_for_updates(snapshot, updates),
		)
		.await
	}

	async fn await_index_wait<T>(
		&self,
		wait: impl Future<Output = tg::Result<T>>,
	) -> tg::Result<T> {
		if let Some(stopper) = &self.context.stopper {
			tokio::select! {
				() = stopper.clone().wait() => Err(tg::error!("the index wait was canceled")),
				result = wait => result,
			}
		} else {
			wait.await
		}
	}
}
