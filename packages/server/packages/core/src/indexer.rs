use {
	crate::{Server, Session, database::Transaction},
	futures::{future::BoxFuture, stream::BoxStream},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_http::body::Boxed as BoxBody,
};

/// The indexer component.
pub trait Component: crate::component::Lifecycle {
	fn index<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::index::Arg,
	) -> BoxFuture<'a, tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<()>>>>>;

	fn write<'a>(
		&'a self,
		server: &'a Server,
		arg: tangram_index::write::Arg,
	) -> BoxFuture<'a, tg::Result<()>>;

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

	fn spawn_index_task(
		&self,
		task: BoxFuture<'static, tg::Result<()>>,
	) -> tangram_futures::task::Shared<tg::Result<()>>;

	fn spawn_publish_database_index_queue_notification_task(&self, server: &Server);

	fn wait_index_tasks(&self) -> BoxFuture<'_, ()>;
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

/// The archive items and the index writes to enqueue with an indexer.
#[derive(Clone, Debug, Default)]
pub struct EnqueueArg {
	pub archive: crate::archive::batch::Arg,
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
