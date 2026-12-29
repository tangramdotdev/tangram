use {
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream},
	num::ToPrimitive as _,
	std::{ops::ControlFlow, panic::AssertUnwindSafe, time::Duration},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_futures::{stream::Ext as _, task::Task},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_index::prelude::*,
	tangram_server_core::Session,
};

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn clean(
		&self,
		session: &Session,
	) -> tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::clean::Output>>>> {
		session.verify_request_from_host()?;
		if session.server.config.multi_server {
			return Err(tg::error!("cannot clean in multi-server mode"));
		}

		let progress = tg::progress::Handle::new();

		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();
			let progress = progress.clone();
			|_| async move {
				let result = AssertUnwindSafe(component.clean_task(&session, &progress))
					.catch_unwind()
					.await;
				match result {
					Ok(Ok(output)) => {
						progress.output(output);
					},
					Ok(Err(error)) => {
						progress.error(error);
					},
					Err(payload) => {
						let message = payload
							.downcast_ref::<String>()
							.map(String::as_str)
							.or(payload.downcast_ref::<&str>().copied());
						progress.error(tg::error!(?message, "the task panicked"));
					},
				}
			}
		});

		let stream = progress
			.stream(session.server.config.progress.interval)
			.attach(task)
			.with_stopper(session.context.stopper.clone())
			.boxed();

		Ok(stream)
	}

	async fn clean_task(
		&self,
		session: &Session,
		progress: &tg::progress::Handle<tg::clean::Output>,
	) -> tg::Result<tg::clean::Output> {
		let mut output = tg::clean::Output::default();
		let mut unfinished_cutoff: Option<i64> = None;
		let batch_size = session.server.config.indexer.cleaning.batch_size;
		let now = session.server.clock.unix_timestamp();
		let object_time_to_live = Duration::from_secs(0);
		let process_time_to_live = Duration::from_secs(0);
		let sandbox_time_to_live = Duration::from_secs(0);
		let time_to_touch = session.server.config.clean_time_to_touch();
		progress.start(
			"checkouts".into(),
			"checkouts".into(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			None,
		);
		progress.start(
			"objects".into(),
			"objects".into(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			None,
		);
		progress.start(
			"processes".into(),
			"processes".into(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			None,
		);
		progress.start(
			"sandboxes".into(),
			"sandboxes".into(),
			tg::progress::IndicatorFormat::Normal,
			Some(0),
			None,
		);

		// Drop expired checkout puts once for all batches at this cutoff.
		session
			.server
			.components
			.checkout
			.puts()
			.retain(now, session.server.config.checkout.time_to_touch);

		// For manual cleaning, process all partitions, and expire the usage.
		let partition_total = session.server.index.cleaning_partition_total();
		let usage_aggregation_partition_total =
			session.server.index.usage_aggregation_partition_total();
		let usage = tangram_server_core::indexer::clean_usage(
			&session.server,
			0,
			usage_aggregation_partition_total,
		);
		loop {
			let inner_output = match session
				.server
				.components
				.indexer
				.clean_batch(
					&session.server,
					tangram_server_core::indexer::CleanBatchArg {
						batch_size,
						now,
						object_time_to_live,
						partition_end: partition_total,
						partition_start: 0,
						process_time_to_live,
						sandbox_time_to_live,
						time_to_touch,
						usage: usage.clone(),
					},
				)
				.await
			{
				Ok(inner_output) => inner_output,
				Err(error) => {
					progress.error(error);
					break;
				},
			};

			// Get the number of nodes cleaned.
			let checkouts = inner_output.checkouts.len().to_u64().unwrap();
			let objects = inner_output.objects.len().to_u64().unwrap();
			let processes = inner_output.processes.len().to_u64().unwrap();
			let sandboxes = inner_output.sandboxes.len().to_u64().unwrap();
			output.checkouts.bytes += inner_output.checkout_bytes;
			output.checkouts.count += checkouts;
			output.objects.bytes += inner_output.object_bytes;
			output.objects.count += objects;
			output.processes += processes;
			output.sandboxes += sandboxes;
			unfinished_cutoff = match (unfinished_cutoff, inner_output.unfinished_cutoff) {
				(Some(existing), Some(cutoff)) => Some(existing.min(cutoff)),
				(existing, cutoff) => existing.or(cutoff),
			};
			progress.increment("checkouts", checkouts);
			progress.increment("objects", objects);
			progress.increment("processes", processes);
			progress.increment("sandboxes", sandboxes);
			if inner_output.done {
				break;
			}
		}

		// Delete the remote cache.
		output.responses = session
			.server
			.database
			.run(|transaction| {
				async move { Self::delete_remote_cache_with_transaction(transaction).await }.boxed()
			})
			.await?;

		// Report the limit when unfinished work restricted the clean.
		if let Some(cutoff) = unfinished_cutoff {
			let cutoff = jiff::Timestamp::from_second(cutoff)
				.map_or_else(|_| cutoff.to_string(), |cutoff| cutoff.to_string());
			let message =
				format!("kept the items touched after {cutoff} because work is still pending");
			progress.log(Some(tg::progress::Level::Info), message);
		}

		Ok::<_, tg::Error>(output)
	}

	async fn delete_remote_cache_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<u64, tangram_server_core::database::Error>> {
		let statement = "delete from remote_cache;";
		let result = transaction.execute(statement.into(), db::params![]).await;
		let count =
			tangram_server_core::database::retry!(result, "failed to delete the remote cache");
		Ok(ControlFlow::Break(count))
	}

	pub(crate) async fn clean_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Get the stream.
		let stream = self
			.clean(session)
			.await
			.map_err(|error| tg::error!(!error, "failed to start the clean task"))?;

		session.stream_response(accept.as_ref(), tg::clean::TANGRAM_CONTENT_TYPE, stream)
	}

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::POST, ["clean"]) => self.clean_request(session, request).await,
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::clean::Component for Component {
	fn clean<'a>(
		&'a self,
		session: &'a Session,
	) -> BoxFuture<
		'a,
		tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<tg::clean::Output>>>>,
	> {
		self.clean(session).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}
