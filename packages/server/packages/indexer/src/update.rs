use {
	super::{Indexer, partition},
	futures::future,
	std::ops::{ControlFlow, Range},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_index::prelude::*,
};

impl Indexer {
	/// Run the updates of a kind in this indexer's partitions, with one loop for each share of the partitions, so that a slow batch in one share does not delay the others.
	pub(super) async fn update_task(
		&self,
		kind: tangram_index::update::Kind,
		config: &tangram_server_core::config::IndexerUpdate,
		partition_start: u64,
		partition_end: u64,
		stopper: &Stopper,
	) -> tg::Result<()> {
		if partition_start == partition_end {
			stopper.wait().await;
			return Ok(());
		}
		let finish_tasks = tangram_futures::task::Map::<tg::process::Id, ()>::default();
		let futures = partition::ranges(partition_start, partition_end, config.concurrency).map(
			|partitions| {
				self.update_partitions(kind, config.batch_size, partitions, &finish_tasks, stopper)
			},
		);
		future::try_join_all(futures).await?;
		finish_tasks.wait().await;

		Ok(())
	}

	/// Update one batch after another in a range of partitions until the indexer stops, and wait for the poll interval when the partitions have no updates.
	async fn update_partitions(
		&self,
		kind: tangram_index::update::Kind,
		batch_size: usize,
		partitions: Range<u64>,
		finish_tasks: &tangram_futures::task::Map<tg::process::Id, ()>,
		stopper: &Stopper,
	) -> tg::Result<()> {
		let checkpoint = match kind {
			tangram_index::update::Kind::Permission => "indexer.update.permission.batch",
			tangram_index::update::Kind::StorageAndMetadata => {
				"indexer.update.storage_and_metadata.batch"
			},
			tangram_index::update::Kind::UsageAggregation => {
				"indexer.update.usage_aggregation.batch"
			},
			tangram_index::update::Kind::UsagePropagation => {
				"indexer.update.usage_propagation.batch"
			},
		};
		let poll_interval = self.server.config.indexer.updates.poll_interval;
		let retry = self.server.config.indexer.retry.clone().into();
		while !stopper.stopped() {
			tangram_server_core::checkpoint!(self.server, checkpoint).await;
			let arg = tangram_index::update::Arg {
				batch_size,
				delta_time_to_live: self.server.config.usage.delta_time_to_live,
				kind,
				now: self.server.clock.now(),
				partition_end: partitions.end,
				partition_start: partitions.start,
			};
			let output = tangram_futures::retry(&retry, || async {
				let result = self.server.index.update(arg.clone()).await;
				match result {
					Ok(output) => Ok(ControlFlow::Break(output)),
					Err(error) => {
						tracing::error!(error = %error.trace(), "failed to index");

						Ok(ControlFlow::Continue(error))
					},
				}
			})
			.await?;
			if output.count == 0 {
				tokio::select! {
					() = stopper.wait() => {},
					() = tokio::time::sleep(poll_interval) => {},
				}
				continue;
			}
			tracing::debug!(
				?kind,
				count = output.count,
				"processed an index update batch"
			);
			self.component.index_changed.notify_waiters();
			for process in output.processes_with_depth_exceeded {
				let indexer = self.clone();
				finish_tasks.get_or_spawn(process.clone(), |_| async move {
					if let Err(error) = indexer.finish_process_for_max_depth(&process).await {
						tracing::error!(error = %error.trace(), %process, "failed to finish the process that exceeded the maximum depth");
					}
				});
			}
		}

		Ok(())
	}

	async fn finish_process_for_max_depth(&self, id: &tg::process::Id) -> tg::Result<()> {
		let session = self.server.session(&self.server.context);
		let process = &session.server.components.process;

		// Subscribe before sending the request, so that the request is sent again to a new holder of the process.
		let mut wakeups = process
			.create_process_status_wakeup_stream(&session, id, None, None)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to subscribe to the process"))?;

		// Finish the process at its holder.
		let error = tg::error::Data {
			message: Some("maximum depth exceeded".into()),
			..Default::default()
		};
		let request = tg::process::control::ServerRequestArg::Finish(
			tg::process::control::FinishServerRequestArg {
				error: Some(error),
				exit: 1,
			},
		);
		let retry = self.server.config.control.request_retry.clone().into();
		let timeout = self.server.config.control.request_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		let arg = tangram_server_core::process::HolderArg {
			checkpoint: None,
			deadline: session.server.control_read_deadline(),
			exhaustive: true,
			id: tangram_server_core::control::id(),
			mode: tangram_server_core::holder::Mode::Write,
			options,
			request,
			wakeups: &mut wakeups,
		};
		let output = process
			.request_process_holder(&session, id, arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to finish the process"))?
			.ok_or_else(|| tg::error!(%id, "the process status wakeup stream ended"))?;

		// A finished process has nothing left to finish, and a process that neither the index nor a holder has does not exist.
		let finished = output
			.indexed
			.and_then(|(process, _)| process.status)
			.is_some_and(|status| status.is_finished());
		match output.response {
			Some(Ok(tg::process::control::ClientResponseOutput::Finish(_))) => Ok(()),
			Some(Ok(_)) => Err(tg::error!(%id, "expected a finish response")),
			Some(Err(_)) | None if finished => Ok(()),
			Some(Err(error)) => {
				Err(tg::error!(!error, %id, "the finish process control request failed"))
			},
			None => Err(tg::error!(%id, "failed to find the process")),
		}
	}
}
