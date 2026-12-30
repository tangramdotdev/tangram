use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, future, stream::FuturesUnordered},
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_futures::task::{Stopper, Task},
	tangram_index::{prelude::*, update::Snapshot},
	tangram_server_core::{Server, indexer::Writes},
};

#[cfg(test)]
mod tests;

pub(crate) type Receiver = tokio::sync::mpsc::Receiver<WaitArg>;

pub(crate) type Sender = tokio::sync::mpsc::Sender<WaitArg>;

type IndexerWaits =
	FuturesUnordered<futures::future::BoxFuture<'static, (Vec<String>, tg::Result<()>)>>;

struct Timing {
	span: tracing::Span,
	start: std::time::Instant,
}

impl Timing {
	fn new() -> Self {
		Self {
			span: tracing::Span::current(),
			start: std::time::Instant::now(),
		}
	}

	fn record(&self, name: &'static str) {
		self.span
			.record(name, self.start.elapsed().as_secs_f64() * 1000.);
	}
}

pub(crate) struct WaitArg {
	timing: Timing,
	want_snapshot: bool,
	sender: tokio::sync::oneshot::Sender<tg::Result<Option<Snapshot>>>,
	state: RequestState,
	updates: BTreeSet<tg::index::Update>,
}

struct State {
	database_index_queue_batch_id: Option<tangram_server_core::database::index::queue::BatchId>,
	indexer_waits: IndexerWaits,
	waits: BTreeMap<String, Request>,
}

pub(crate) struct Request {
	id: String,
	timing: Timing,
	want_snapshot: bool,
	sender: tokio::sync::oneshot::Sender<tg::Result<Option<Snapshot>>>,
	state: RequestState,
	updates: BTreeSet<tg::index::Update>,
}

#[derive(Clone, Copy, Debug)]
enum RequestState {
	Inputs {
		database_index_queue: Progress<()>,
		indexers: Progress<()>,
	},
	Updates {
		transaction_id: Option<u64>,
	},
}

#[derive(Clone, Copy, Debug)]
enum Progress<T> {
	Complete,
	Pending(T),
	Ready,
}

impl Component {
	pub(crate) async fn index_inner(&self, arg: &tg::index::Arg) -> tg::Result<()> {
		let mut updates = arg
			.updates
			.clone()
			.unwrap_or_else(|| tg::index::Update::ALL.into());
		if arg.usage {
			updates.extend([
				tg::index::Update::UsagePropagation,
				tg::index::Update::UsageAggregation,
			]);
		}
		let writes = if arg.database {
			Writes::Both
		} else {
			Writes::Indexers
		};
		self.wait_for_writes(writes, updates).await
	}

	pub(crate) async fn wait_for_writes(
		&self,
		writes: Writes,
		updates: BTreeSet<tg::index::Update>,
	) -> tg::Result<()> {
		self.wait_for_index_state(RequestState::new(writes), updates, false)
			.await?;
		Ok(())
	}

	pub(crate) async fn wait_for_snapshot(&self, writes: Writes) -> tg::Result<Snapshot> {
		let snapshot = self
			.wait_for_index_state(RequestState::new(writes), BTreeSet::new(), true)
			.await?;
		snapshot.ok_or_else(|| tg::error!("missing update snapshot"))
	}

	/// Wait for derived updates after the caller has already waited for writes.
	pub(crate) async fn wait_for_updates(
		&self,
		snapshot: tangram_index::update::Snapshot,
		updates: BTreeSet<tg::index::Update>,
	) -> tg::Result<()> {
		let state = RequestState::Updates {
			transaction_id: Some(snapshot.transaction_id),
		};
		self.wait_for_index_state(state, updates, false).await?;
		Ok(())
	}

	#[tracing::instrument(name = "index.wait", level = "info", skip(self), fields(admission_ms = tracing::field::Empty, indexers_ms = tracing::field::Empty, database_ms = tracing::field::Empty, snapshot_ms = tracing::field::Empty, updates_ms = tracing::field::Empty), err)]
	async fn wait_for_index_state(
		&self,
		state: RequestState,
		updates: BTreeSet<tg::index::Update>,
		want_snapshot: bool,
	) -> tg::Result<Option<Snapshot>> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let arg = WaitArg {
			timing: Timing::new(),
			want_snapshot,
			sender,
			state,
			updates,
		};
		self.index_wait_sender
			.send(arg)
			.await
			.map_err(|error| tg::error!(!error, "the index wait task stopped"))?;
		receiver
			.await
			.map_err(|error| tg::error!(!error, "the index wait task stopped"))?
	}

	pub(crate) async fn index_wait_task(
		&self,
		server: &Server,
		mut receiver: Receiver,
		stopper: Stopper,
	) {
		let mut state = State::new();
		let mut interval = tokio::time::interval(server.config.indexer.request.poll_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			// Register before reading progress so changes during the reads wake the next pass.
			let changed = self.index_changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();

			// Advance every request as far as the current index state allows.
			if !state.waits.is_empty() {
				state.remove_closed();
				state.start_indexer_wait({
					let component = self.clone();
					let server = server.clone();
					async move { component.wait_for_indexers(&server).await }
				});
				let result = tokio::select! {
					() = stopper.wait() => return,
					result = state.poll(server, &self.indexers) => result,
				};
				if let Err(error) = result {
					state.fail(&error);
				}
			}

			// Wake on new requests, indexer completion, index changes, or the fallback tick.
			tokio::select! {
				() = stopper.wait() => return,
				request = receiver.recv(), if state.waits.len() < server.config.indexer.request.wait_concurrency => {
					let Some(WaitArg { mut timing, want_snapshot, sender, state: request_state, updates }) = request else { return; };
					timing.record("admission_ms");
					timing.start = std::time::Instant::now();
					let request = Request {
						want_snapshot,
						timing,
						id: tangram_server_core::control::id(),
						sender,
						state: request_state,
						updates,
					};
					state.waits.insert(request.id.clone(), request);
				},
				Some((ids, result)) = state.indexer_waits.next(), if !state.indexer_waits.is_empty() => {
					state.handle_indexer_wait(ids, &result);
				},
				() = &mut changed, if !state.waits.is_empty() => {},
				_ = interval.tick(), if !state.waits.is_empty() => {},
			}
		}
	}

	async fn wait_for_indexers(&self, server: &Server) -> tg::Result<()> {
		let indexers = Component::get_indexers(server).await?;
		if indexers.is_empty() {
			return Err(tg::error!("no indexers are available"));
		}
		future::try_join_all(
			indexers
				.iter()
				.map(|indexer| self.wait_for_indexer(server, &indexer.id)),
		)
		.await?;
		Ok(())
	}

	async fn wait_for_indexer(&self, server: &Server, indexer: &tg::indexer::Id) -> tg::Result<()> {
		// Send the wait with one request ID until the indexer answers, so that a resend does not replace an active wait with a later barrier.
		let config = &server.config.indexer.request;
		let retry = config.retry.clone().into();
		let output = tangram_server_core::service::retry_to(
			&retry,
			config.response_time_to_live,
			|id| async move {
				self.send_indexer_request(server, indexer, &id, crate::request::RequestArg::Wait)
					.await
			},
		)
		.await?;
		output
			.map_err(|source| tg::error!(!source, %indexer, "the indexer failed to wait"))?
			.try_unwrap_wait()
			.map_err(|_| tg::error!("expected a wait response"))?;
		tangram_server_core::checkpoint!(server, "indexer.wait.complete", %indexer).await;

		Ok(())
	}
}

impl State {
	fn new() -> Self {
		Self {
			database_index_queue_batch_id: None,
			indexer_waits: IndexerWaits::new(),
			waits: BTreeMap::new(),
		}
	}

	fn fail(&mut self, error: &tg::Error) {
		self.database_index_queue_batch_id = None;
		self.indexer_waits.clear();
		for (_, request) in std::mem::take(&mut self.waits) {
			let error = error.clone();
			request
				.sender
				.send(Err(tg::error!(!error, "failed to await indexing")))
				.ok();
		}
	}

	fn remove_closed(&mut self) {
		self.waits.retain(|_, request| !request.sender.is_closed());
		if !self.waits.values().any(|request| {
			matches!(
				request.state,
				RequestState::Inputs {
					indexers: Progress::Pending(()),
					..
				}
			)
		}) {
			self.indexer_waits.clear();
		}
		if !self.waits.values().any(|request| {
			matches!(
				request.state,
				RequestState::Inputs {
					database_index_queue: Progress::Pending(()),
					..
				}
			)
		}) {
			self.database_index_queue_batch_id = None;
		}
	}

	fn start_indexer_wait(&mut self, wait: impl Future<Output = tg::Result<()>> + Send + 'static) {
		if !self.indexer_waits.is_empty() {
			return;
		}
		let ids = self
			.waits
			.iter_mut()
			.filter_map(|(id, request)| {
				let RequestState::Inputs {
					indexers: indexers @ Progress::Ready,
					..
				} = &mut request.state
				else {
					return None;
				};
				*indexers = Progress::Pending(());
				Some(id.clone())
			})
			.collect::<Vec<_>>();
		if ids.is_empty() {
			return;
		}
		// Keep the shared indexer requests running while the coordinator reads the databases.
		let task = Task::spawn(|_| wait);
		self.indexer_waits.push(
			async move {
				let result = task
					.wait()
					.await
					.map_err(|error| tg::error!(!error, "the indexer wait task failed"))
					.and_then(std::convert::identity);
				(ids, result)
			}
			.boxed(),
		);
	}

	fn handle_indexer_wait(&mut self, ids: Vec<String>, result: &tg::Result<()>) {
		for id in ids {
			if let Err(error) = result {
				if let Some(request) = self.waits.remove(&id) {
					request.sender.send(Err(error.clone())).ok();
				}
			} else if let Some(request) = self.waits.get_mut(&id)
				&& let RequestState::Inputs { indexers, .. } = &mut request.state
			{
				request.timing.record("indexers_ms");
				*indexers = Progress::Complete;
			}
		}
	}

	async fn poll(
		&mut self,
		server: &Server,
		indexers: &tangram_server_core::service::Cache<crate::request::Kind>,
	) -> tg::Result<()> {
		let region = server.config.region.clone().unwrap_or_default();
		self.poll_inputs(|batch| async move {
			tangram_server_core::checkpoint!(server, "index.wait.database_index_queue", ?batch)
				.await;
			let arg = tangram_server_core::database::index::queue::TryGetBatchArg { batch, region };
			server
				.database
				.try_get_index_queue_batch_at_or_before(arg)
				.await
		})
		.await?;

		// Share each global progress read across all active wait requests.
		self.set_update_target_transactions(server.index.get_transaction_id())
			.await?;
		self.poll_updates(|kind| async move {
			tangram_server_core::checkpoint!(server, "index.wait.updates", ?kind).await;
			server
				.index
				.try_get_oldest_update_transaction_id(kind, server.clock.now())
				.await
		})
		.await?;

		// Pending shared work needs a surviving indexer after the private waits finish.
		if self.waits.values().any(|request| {
			matches!(
				request.state,
				RequestState::Inputs {
					indexers: Progress::Complete,
					..
				} | RequestState::Updates { .. }
			)
		}) && indexers.is_empty()
			&& Component::get_indexers(server).await?.is_empty()
		{
			return Err(tg::error!("no indexers are available"));
		}

		Ok(())
	}

	async fn poll_inputs<F>(
		&mut self,
		read_database_index_queue: impl FnOnce(
			Option<tangram_server_core::database::index::queue::BatchId>,
		) -> F,
	) -> tg::Result<()>
	where
		F: Future<
			Output = tg::Result<Option<tangram_server_core::database::index::queue::BatchId>>,
		>,
	{
		// Share the queue target with the active batch, and give later requests a fresh snapshot.
		let database_index_queue = async {
			let poll = self.waits.values().any(|request| {
				matches!(
					request.state,
					RequestState::Inputs {
						database_index_queue: Progress::Ready | Progress::Pending(()),
						..
					}
				)
			});
			if !poll {
				return Ok::<_, tg::Error>(None);
			}
			let batch = read_database_index_queue(self.database_index_queue_batch_id)
				.await
				.map_err(|error| tg::error!(!error, "failed to read the database index queue"))?;
			Ok(Some(batch))
		};

		let database_index_queue = database_index_queue.await?;

		// Advance each input independently without admitting later requests to an older snapshot.
		if let Some(batch) = database_index_queue {
			let pending = self.database_index_queue_batch_id.is_some();
			for request in self.waits.values_mut() {
				let RequestState::Inputs {
					database_index_queue,
					..
				} = &mut request.state
				else {
					continue;
				};
				if matches!(
					(*database_index_queue, pending),
					(Progress::Ready, false) | (Progress::Pending(()), true)
				) {
					*database_index_queue = if batch.is_some() {
						Progress::Pending(())
					} else {
						request.timing.record("database_ms");
						Progress::Complete
					};
				}
			}
			// A progress read may return an older batch, but the active cutoff must stay fixed.
			if !pending || batch.is_none() {
				self.database_index_queue_batch_id = batch;
			}
		}

		Ok(())
	}

	async fn set_update_target_transactions(
		&mut self,
		read: impl Future<Output = tg::Result<u64>>,
	) -> tg::Result<()> {
		// Complete waits for writes alone as soon as both inputs have finished.
		for (_, request) in self.waits.extract_if(.., |_, request| {
			if matches!(
				request.state,
				RequestState::Inputs {
					database_index_queue: Progress::Complete,
					indexers: Progress::Complete,
				}
			) {
				if request.updates.is_empty() && !request.want_snapshot {
					return true;
				}
				request.state = RequestState::Updates {
					transaction_id: None,
				};
			}
			false
		}) {
			request.sender.send(Ok(None)).ok();
		}

		// Share one cutoff among the requests that just started waiting for updates.
		let set_transaction = self.waits.values().any(|request| {
			matches!(
				request.state,
				RequestState::Updates {
					transaction_id: None
				}
			)
		});
		if !set_transaction {
			return Ok(());
		}
		let start = std::time::Instant::now();
		let transaction_id = read.await?;
		let snapshot = Snapshot { transaction_id };
		for (_, request) in self.waits.extract_if(.., |_, request| {
			if let RequestState::Updates {
				transaction_id: transaction @ None,
			} = &mut request.state
			{
				request
					.timing
					.span
					.record("snapshot_ms", start.elapsed().as_secs_f64() * 1000.);
				request.timing.start = std::time::Instant::now();
				*transaction = Some(transaction_id);
				return request.want_snapshot;
			}
			false
		}) {
			request.sender.send(Ok(Some(snapshot))).ok();
		}

		Ok(())
	}

	async fn poll_updates<F>(
		&mut self,
		read: impl Fn(tangram_index::update::Kind) -> F,
	) -> tg::Result<()>
	where
		F: Future<Output = tg::Result<Option<u64>>>,
	{
		// Read each update queue once for all requests that have a cutoff.
		let mut updates = BTreeSet::<tg::index::Update>::new();
		for request in self.waits.values() {
			if matches!(
				request.state,
				RequestState::Updates {
					transaction_id: Some(_)
				}
			) {
				updates.extend(&request.updates);
				if updates.len() == tg::index::Update::ALL.len() {
					break;
				}
			}
		}
		if updates.is_empty() {
			return Ok(());
		}
		// Read permissions after storage because a FoundationDB object put can enqueue a permission update.
		let permissions = updates.contains(&tg::index::Update::StorageAndMetadata)
			&& updates.remove(&tg::index::Update::Permission);
		let aggregation = updates.remove(&tg::index::Update::UsageAggregation);
		let mut oldests = future::try_join_all(updates.into_iter().map(|kind| {
			let future = read(kind);
			async move { Ok::<_, tg::Error>((kind, future.await?)) }
		}))
		.await?
		.into_iter()
		.collect::<BTreeMap<_, _>>();

		if permissions {
			let kind = tg::index::Update::Permission;
			oldests.insert(kind, read(kind).await?);
		}

		// Read usage aggregation last because propagation may have added an aggregation entry.
		if aggregation {
			let kind = tg::index::Update::UsageAggregation;
			oldests.insert(kind, read(kind).await?);
		}

		// Complete each request when its own queues have passed its cutoff.
		for (_, request) in self.waits.extract_if(.., |_, request| {
			let RequestState::Updates {
				transaction_id: Some(transaction_id),
			} = request.state
			else {
				return false;
			};
			request
				.updates
				.iter()
				.all(|kind| oldests[kind].is_none_or(|oldest| oldest > transaction_id))
		}) {
			request.timing.record("updates_ms");
			request.sender.send(Ok(None)).ok();
		}

		Ok(())
	}
}

impl RequestState {
	fn new(writes: Writes) -> Self {
		let database_index_queue = if writes != Writes::Indexers {
			Progress::Ready
		} else {
			Progress::Complete
		};
		Self::Inputs {
			database_index_queue,
			indexers: if writes == Writes::Database {
				Progress::Complete
			} else {
				Progress::Ready
			},
		}
	}
}
