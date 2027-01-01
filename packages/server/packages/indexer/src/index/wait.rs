use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, future},
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_index::{prelude::*, update::Snapshot},
	tangram_server_core::{Server, indexer::Writes},
};

#[cfg(test)]
mod tests;

pub(crate) type Receiver = tokio::sync::mpsc::Receiver<WaitArg>;

pub(crate) struct Receivers {
	pub default: Receiver,
	pub priority: Receiver,
}

pub(crate) type Sender = tokio::sync::mpsc::Sender<WaitArg>;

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
	target: Target,
	updates: BTreeSet<tg::index::Update>,
}

type UpdateSender = tokio::sync::mpsc::Sender<(Snapshot, WaitArg)>;

#[derive(Clone, Copy, Debug)]
enum Target {
	Writes(Writes),
	Updates(Snapshot),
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
		self.wait_for_index_state(Target::Writes(writes), updates, false)
			.await?;
		Ok(())
	}

	pub(crate) async fn wait_for_snapshot(&self, writes: Writes) -> tg::Result<Snapshot> {
		let snapshot = self
			.wait_for_index_state(Target::Writes(writes), BTreeSet::new(), true)
			.await?;
		snapshot.ok_or_else(|| tg::error!("missing update snapshot"))
	}

	/// Wait for derived updates after the caller has already waited for writes.
	pub(crate) async fn wait_for_updates(
		&self,
		snapshot: Snapshot,
		updates: BTreeSet<tg::index::Update>,
	) -> tg::Result<()> {
		if updates.is_empty() {
			return Ok(());
		}
		let target = Target::Updates(snapshot);
		self.wait_for_index_state(target, updates, false).await?;
		Ok(())
	}

	#[tracing::instrument(name = "index.wait", level = "info", skip(self), fields(admission_ms = tracing::field::Empty, indexers_ms = tracing::field::Empty, database_ms = tracing::field::Empty, snapshot_ms = tracing::field::Empty, updates_ms = tracing::field::Empty), err)]
	async fn wait_for_index_state(
		&self,
		target: Target,
		updates: BTreeSet<tg::index::Update>,
		want_snapshot: bool,
	) -> tg::Result<Option<Snapshot>> {
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let arg = WaitArg {
			timing: Timing::new(),
			want_snapshot,
			sender,
			target,
			updates,
		};
		let sender = if matches!(target, Target::Writes(Writes::Priority)) {
			&self.priority_wait_sender
		} else {
			&self.index_wait_sender
		};
		sender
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
		receiver: Receivers,
		stopper: Stopper,
	) {
		let config = &server.config.indexer.request;
		let (sender, updates) = tokio::sync::mpsc::channel(config.wait_batch_size);

		// Keep admission independent even if every default batch is waiting for objects.
		let batches = |receiver| {
			tokio_stream::wrappers::ReceiverStream::new(receiver)
				.ready_chunks(config.wait_batch_size)
				.for_each_concurrent(config.wait_concurrency, |requests| {
					self.wait_batch(server, requests, &sender)
				})
		};
		tokio::select! {
			() = stopper.wait() => {},
			() = batches(receiver.default) => {},
			() = batches(receiver.priority) => {},
			() = self.update_waits(server, updates) => {},
		}
	}

	async fn wait_batch(&self, server: &Server, requests: Vec<WaitArg>, sender: &UpdateSender) {
		let mut priority = Vec::new();
		let mut indexers = Vec::new();
		let mut database = Vec::new();
		let mut both = Vec::new();
		let mut updates = Vec::new();
		for mut request in requests {
			if request.sender.is_closed() {
				continue;
			}
			request.timing.record("admission_ms");
			request.timing.start = std::time::Instant::now();
			match request.target {
				Target::Writes(Writes::Priority) => priority.push(request),
				Target::Writes(Writes::Indexers) => indexers.push(request),
				Target::Writes(Writes::Database) => database.push(request),
				Target::Writes(Writes::Both) => both.push(request),
				Target::Updates(snapshot) => updates.push((snapshot, request)),
			}
		}

		// Only callers admitted together may share write snapshots. Complete each
		// group independently so a slow database cannot hold up indexer writes.
		let indexer_writes = self.wait_for_indexers(server, false).shared();
		let database_writes = self.wait_for_database(server).shared();
		tokio::join!(
			Self::wait_group(
				priority,
				self.wait_for_indexers(server, true),
				future::ok(()),
				server.index.get_transaction_id(),
				sender
			),
			Self::wait_group(
				indexers,
				indexer_writes.clone(),
				future::ok(()),
				server.index.get_transaction_id(),
				sender
			),
			Self::wait_group(
				database,
				future::ok(()),
				database_writes.clone(),
				server.index.get_transaction_id(),
				sender
			),
			Self::wait_group(
				both,
				indexer_writes,
				database_writes,
				server.index.get_transaction_id(),
				sender
			),
			async {
				for update in updates {
					if sender.send(update).await.is_err() {
						return;
					}
				}
			},
		);
	}

	async fn wait_group(
		mut requests: Vec<WaitArg>,
		indexers: impl Future<Output = tg::Result<()>>,
		database: impl Future<Output = tg::Result<()>>,
		snapshot: impl Future<Output = tg::Result<u64>>,
		sender: &UpdateSender,
	) {
		if requests.is_empty() {
			return;
		}
		let start = std::time::Instant::now();
		let inputs = future::try_join(
			indexers.map(|result| result.map(|()| start.elapsed())),
			database.map(|result| result.map(|()| start.elapsed())),
		);
		let result = tokio::select! {
			result = inputs => result,
			_ = future::join_all(requests.iter_mut().map(|request| request.sender.closed())) => return,
		};
		let (indexer_time, database_time) = match result {
			Ok(times) => times,
			Err(error) => {
				for request in requests {
					request.sender.send(Err(error.clone())).ok();
				}
				return;
			},
		};
		requests.retain(|request| !request.sender.is_closed());
		for request in requests.extract_if(.., |request| {
			if !matches!(request.target, Target::Writes(Writes::Database)) {
				request
					.timing
					.span
					.record("indexers_ms", indexer_time.as_secs_f64() * 1000.);
			}
			if !matches!(
				request.target,
				Target::Writes(Writes::Indexers | Writes::Priority)
			) {
				request
					.timing
					.span
					.record("database_ms", database_time.as_secs_f64() * 1000.);
			}
			!request.want_snapshot && request.updates.is_empty()
		}) {
			request.sender.send(Ok(None)).ok();
		}
		if requests.is_empty() {
			return;
		}
		let start = std::time::Instant::now();
		let snapshot = match snapshot.await {
			Ok(transaction_id) => Snapshot { transaction_id },
			Err(error) => {
				for request in requests {
					request.sender.send(Err(error.clone())).ok();
				}
				return;
			},
		};
		let elapsed = start.elapsed().as_secs_f64() * 1000.;
		for mut request in requests {
			request.timing.span.record("snapshot_ms", elapsed);
			request.timing.start = std::time::Instant::now();
			if request.want_snapshot {
				request.sender.send(Ok(Some(snapshot))).ok();
			} else if sender.send((snapshot, request)).await.is_err() {
				return;
			}
		}
	}

	async fn wait_for_database(&self, server: &Server) -> tg::Result<()> {
		let mut target = None;
		loop {
			let changed = self.index_changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			let batch = target;
			tangram_server_core::checkpoint!(server, "index.wait.database_index_queue", ?batch)
				.await;
			let arg = tangram_server_core::database::index::queue::TryGetBatchArg {
				batch,
				region: server.config.region.clone().unwrap_or_default(),
			};
			let Some(pending) = server
				.database
				.try_get_index_queue_batch_at_or_before(arg)
				.await?
			else {
				return Ok(());
			};
			// Progress reads can return older batches. Only the first read sets the cutoff.
			target.get_or_insert(pending);
			self.ensure_indexers(server).await?;
			tokio::select! {
				() = &mut changed => {},
				() = tokio::time::sleep(server.config.indexer.request.poll_interval) => {},
			}
		}
	}

	async fn ensure_indexers(&self, server: &Server) -> tg::Result<()> {
		if self.indexers.is_empty() && Self::get_indexers(server).await?.is_empty() {
			return Err(tg::error!("no indexers are available"));
		}
		Ok(())
	}

	// All write batches feed one set of update waits. A round reads each
	// requested queue once, and compares it to each caller's own snapshot.
	async fn update_waits(
		&self,
		server: &Server,
		mut receiver: tokio::sync::mpsc::Receiver<(Snapshot, WaitArg)>,
	) {
		let config = &server.config.indexer.request;
		let mut waits = Vec::<(Snapshot, WaitArg)>::new();
		let limit = config
			.wait_batch_size
			.saturating_mul(config.wait_concurrency);
		let mut interval = tokio::time::interval(config.poll_interval);
		interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
		loop {
			waits.retain(|(_, request)| !request.sender.is_closed());
			let available = limit.saturating_sub(waits.len());
			if waits.is_empty() {
				if receiver.recv_many(&mut waits, available).await == 0 {
					return;
				}
			} else {
				for _ in 0..available {
					let Ok(request) = receiver.try_recv() else {
						break;
					};
					waits.push(request);
				}
			}
			let changed = self.index_changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			let result = Self::poll_updates(&mut waits, |kind| async move {
				tangram_server_core::checkpoint!(server, "index.wait.updates", ?kind).await;
				server
					.index
					.try_get_oldest_update_transaction_id(kind, server.clock.now())
					.await
			})
			.await;
			let result = if result.is_ok() && !waits.is_empty() {
				self.ensure_indexers(server).await
			} else {
				result
			};
			if let Err(error) = result {
				for (_, request) in waits.drain(..) {
					request.sender.send(Err(error.clone())).ok();
				}
			}
			if !waits.is_empty() {
				let available = limit.saturating_sub(waits.len());
				tokio::select! {
					() = &mut changed => {},
					_ = interval.tick() => {},
					_ = receiver.recv_many(&mut waits, available), if available > 0 => {},
				}
			}
		}
	}

	async fn wait_for_indexers(&self, server: &Server, priority: bool) -> tg::Result<()> {
		let indexers = Component::get_indexers(server).await?;
		if indexers.is_empty() {
			return Err(tg::error!("no indexers are available"));
		}
		future::try_join_all(
			indexers
				.iter()
				.map(|indexer| self.wait_for_indexer(server, &indexer.id, priority)),
		)
		.await?;
		Ok(())
	}

	async fn wait_for_indexer(
		&self,
		server: &Server,
		indexer: &tg::indexer::Id,
		priority: bool,
	) -> tg::Result<()> {
		// Send the wait with one request ID until the indexer answers, so that a resend does not replace an active wait with a later barrier.
		let config = &server.config.indexer.request;
		let mut retries = tangram_futures::retry::Retries::new(config.retry.clone().into());
		let (_, output) = self
			.indexers
			.retry(
				server,
				&mut retries,
				tangram_server_service::discovery::Target::One(indexer.clone()),
				|indexer, id| async move {
					let arg = if priority {
						crate::request::RequestArg::WaitPriority
					} else {
						crate::request::RequestArg::Wait
					};
					self.send_indexer_request(server, &indexer, &id, arg).await
				},
			)
			.await?;
		output
			.map_err(|source| tg::error!(!source, %indexer, "the indexer failed to wait"))?
			.try_unwrap_wait()
			.map_err(|_| tg::error!("expected a wait response"))?;
		tangram_server_core::checkpoint!(server, "indexer.wait.complete", %indexer, priority).await;

		Ok(())
	}

	async fn poll_updates<F>(
		waits: &mut Vec<(Snapshot, WaitArg)>,
		read: impl Fn(tangram_index::update::Kind) -> F,
	) -> tg::Result<()>
	where
		F: Future<Output = tg::Result<Option<u64>>>,
	{
		// Read each update queue once for all requests that have a cutoff.
		let mut updates = BTreeSet::<tg::index::Update>::new();
		for (_, request) in waits.iter() {
			updates.extend(&request.updates);
			if updates.len() == tg::index::Update::ALL.len() {
				break;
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
		for (_, request) in waits.extract_if(.., |(snapshot, request)| {
			let transaction_id = snapshot.transaction_id;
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
