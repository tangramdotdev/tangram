use {
	crate::{
		Indexer, IndexerState,
		object::ObjectPut,
		queue::{Kind, Payload, Work, Writes},
	},
	std::{
		collections::BTreeSet,
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
};

#[cfg(test)]
mod tests;

impl Indexer {
	pub(super) async fn write_task(
		&self,
		kind: Kind,
		state: &Arc<Mutex<IndexerState>>,
		changed: &Arc<tokio::sync::Notify>,
		stopper: Stopper,
	) -> tg::Result<()> {
		let concurrency = match kind {
			Kind::Archive => self.server.config.indexer.archive_writer.concurrency,
			Kind::Index => self.server.config.indexer.index_writer.concurrency,
		};
		process_queue(kind, state, changed, &stopper, concurrency, |work| {
			let indexer = self.clone();
			let state = state.clone();
			let changed = changed.clone();
			async move { indexer.process_writes(kind, &state, &changed, work).await }
		})
		.await
	}

	async fn process_writes(
		&self,
		kind: Kind,
		state: &Mutex<IndexerState>,
		changed: &tokio::sync::Notify,
		work: Work,
	) -> tg::Result<()> {
		let Work { payload, sequence } = work;

		// Process the writes.
		self.process_writes_with_retry(kind, sequence, payload.as_ref())
			.await?;
		state
			.lock()
			.unwrap()
			.queues
			.finish_processing(kind, sequence);
		changed.notify_waiters();

		// Delete the queue item of a durable queue's writes once its write finishes, so that the write cannot recreate the deleted queue item.
		let durable = state.lock().unwrap().queues.durable();
		if durable {
			loop {
				let notified = changed.notified();
				if state
					.lock()
					.unwrap()
					.queues
					.queue_item_write_finished(kind, sequence)
				{
					break;
				}
				notified.await;
			}
			self.delete_queue_item(kind, sequence).await?;
		}

		// Complete the sequence.
		state.lock().unwrap().queues.complete(kind, sequence);
		changed.notify_waiters();

		Ok(())
	}

	async fn process_writes_with_retry(
		&self,
		kind: Kind,
		sequence: u64,
		payload: Option<&Payload>,
	) -> tg::Result<()> {
		let result = tangram_futures::retry(&self.retry_options(), || async {
			let result = match self.read_writes(kind, sequence, payload).await {
				Ok(Some(Writes::Archive(arg))) => self.process_archive_writes(arg).await,
				Ok(Some(Writes::Index(arg))) => self.process_index_writes(arg).await,
				Ok(None) => {
					tracing::error!(
						?kind,
						sequence,
						"discarding queue writes because their queue item is absent from the cache"
					);
					Ok(Ok(()))
				},
				Err(error) => Err(error),
			};
			match result {
				Ok(result) => Ok(ControlFlow::Break(result)),
				Err(error) => {
					tracing::error!(error = %error.trace(), ?kind, sequence, "failed to process queue writes");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		if let Err(error) = result {
			tracing::error!(error = %error.trace(), ?kind, sequence, "discarding rejected queue writes");
		}

		Ok(())
	}

	async fn read_writes(
		&self,
		kind: Kind,
		sequence: u64,
		payload: Option<&Payload>,
	) -> tg::Result<Option<Writes>> {
		// Take the typed writes of an in-memory queue, decode a serialized payload, and read a payload that was dropped from memory from the cache.
		let writes = match payload {
			Some(Payload::Writes(writes)) => Some(writes.clone()),
			Some(Payload::Serialized(bytes)) => Some(Writes::deserialize(kind, bytes)?),
			None => self
				.try_get_queue_payload(kind, sequence)
				.await?
				.map(|bytes| Writes::deserialize(kind, &bytes))
				.transpose()?,
		};

		Ok(writes)
	}

	#[tracing::instrument(name = "archive.process_writes", level = "debug", skip_all, fields(indexer = %self.id, writes = arg.writes.len()), err(level = "debug"))]
	async fn process_archive_writes(
		&self,
		arg: tangram_server_core::archive::write::Arg,
	) -> tg::Result<tg::Result<()>> {
		// Wait for the object puts and read their bytes from the cache.
		tangram_server_core::checkpoint!(self.server, "archive.wait").await;
		let puts = arg
			.writes
			.iter()
			.map(|write| (write.object.clone(), write.put))
			.collect::<Vec<_>>();
		let objects = self
			.try_wait_for_object_put_batch(&self.server.config.indexer.archive_writer.retry, &puts)
			.await?;
		let mut args = Vec::with_capacity(puts.len());
		let mut replaced = Vec::new();
		for ((id, put), object) in puts.into_iter().zip(objects) {
			let bytes = match object {
				ObjectPut::Present(tangram_server_core::cache::object::Object {
					bytes: Some(bytes),
					..
				}) => bytes,
				ObjectPut::Replaced => {
					tracing::debug!(object = %id, ?put, "skipping an archive write because a newer put of the object replaced it");
					replaced.push((id, put));
					continue;
				},
				ObjectPut::Absent | ObjectPut::Present(_) => {
					tracing::error!(object = %id, ?put, "discarding an archive write because the object put is absent from the cache");
					continue;
				},
			};
			let arg = tangram_archive::object::put::Arg {
				bytes: bytes.into_owned().into(),
				id,
				put,
			};
			args.push(arg);
		}

		// Archive the objects.
		self.server
			.components
			.object
			.archive_object_batch(&self.server, args)
			.await?;

		// Put the object cache entries of the replaced puts, so that eviction deletes their rows. Evicting a put deletes only that put, and the newer put that replaced it keeps the object in the cache.
		self.server
			.components
			.object
			.put_object_cache_entry_batch(&self.server, replaced)
			.await?;

		Ok(Ok(()))
	}

	#[tracing::instrument(name = "index.process_writes", level = "debug", skip_all, fields(indexer = %self.id, writes = arg.writes.len()), err(level = "debug"))]
	async fn process_index_writes(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<tg::Result<()>> {
		// Wait for the cache puts of the object writes that are not cached, whose puts may still be in flight, and discard the writes if one of them never reaches the cache.
		let puts = uncached_object_puts(&arg);
		let missing = self
			.wait_for_object_put_batch(&self.server.config.object.put.concurrent_cache_retry, puts)
			.await?;
		if let Some((id, put)) = missing.first() {
			tracing::error!(%id, ?put, missing_count = missing.len(), "discarding index queue writes because an object put is absent from the cache");
			return Ok(Ok(()));
		}
		let result = self.component.write_index(&self.server, arg).await?;

		Ok(result)
	}

	async fn try_get_queue_payload(
		&self,
		kind: Kind,
		sequence: u64,
	) -> tg::Result<Option<bytes::Bytes>> {
		let indexer = self.id.clone();
		let payload = match kind {
			Kind::Archive => {
				let arg =
					tangram_server_core::cache::archive::queue::get::Arg { indexer, sequence };
				self.server
					.cache
					.try_get_archive_queue_item(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to get an archive queue item"))?
					.map(|item| item.payload)
			},
			Kind::Index => {
				let arg = tangram_server_core::cache::index::queue::get::Arg { indexer, sequence };
				self.server
					.cache
					.try_get_index_queue_item(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to get an index queue item"))?
					.map(|item| item.payload)
			},
		};

		Ok(payload)
	}

	async fn delete_queue_item(&self, kind: Kind, sequence: u64) -> tg::Result<()> {
		tangram_futures::retry(&self.retry_options(), || async {
			match self.delete_queue_item_inner(kind, sequence).await {
				Ok(()) => Ok(ControlFlow::Break(())),
				Err(error) => {
					tracing::error!(error = %error.trace(), ?kind, sequence, "failed to delete the queue item");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		Ok(())
	}

	async fn delete_queue_item_inner(&self, kind: Kind, sequence: u64) -> tg::Result<()> {
		let indexer = self.id.clone();
		let sequences = vec![sequence];
		match kind {
			Kind::Archive => {
				let arg = tangram_server_core::cache::archive::queue::delete::batch::Arg {
					indexer,
					sequences,
				};
				self.server
					.cache
					.delete_archive_queue_item_batch(arg)
					.await
					.map_err(|error| {
						tg::error!(!error, "failed to delete the archive queue item")
					})?;
			},
			Kind::Index => {
				let arg = tangram_server_core::cache::index::queue::delete::batch::Arg {
					indexer,
					sequences,
				};
				self.server
					.cache
					.delete_index_queue_item_batch(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to delete the index queue item"))?;
			},
		}

		Ok(())
	}
}

/// Process a queue's writes in sequence order up to the concurrency until the stop, and then finish the writes in progress. An in-memory queue also processes all of its remaining writes after the stop, because nothing else holds them.
async fn process_queue<F, Fut>(
	kind: Kind,
	state: &Mutex<IndexerState>,
	changed: &tokio::sync::Notify,
	stopper: &Stopper,
	concurrency: usize,
	process: F,
) -> tg::Result<()>
where
	F: Fn(Work) -> Fut,
	Fut: Future<Output = tg::Result<()>> + Send + 'static,
{
	let drain = !state.lock().unwrap().queues.durable();
	let mut stopped = false;
	let mut tasks = tokio::task::JoinSet::new();
	loop {
		let notified = changed.notified();

		// Process the writes in sequence order up to the concurrency.
		while (!stopped || drain) && tasks.len() < concurrency {
			let work = state.lock().unwrap().queues.pop_writes(kind);
			let Some(work) = work else {
				break;
			};
			tasks.spawn(process(work));
		}

		if stopped && tasks.is_empty() {
			break;
		}
		tokio::select! {
			() = stopper.wait(), if !stopped => {
				stopped = true;
			},
			Some(result) = tasks.join_next() => {
				result.map_err(|source| tg::error!(!source, "a queue write panicked"))??;
			},
			() = notified => {},
		}
	}

	Ok(())
}

/// Get the puts of an index write's object writes that do not say that their objects are in the cache, which are the only ones that the indexer waits for in the cache.
fn uncached_object_puts(arg: &tangram_index::write::Arg) -> BTreeSet<(tg::object::Id, [u8; 16])> {
	arg.writes
		.iter()
		.filter_map(|write| match write {
			tangram_index::Write::PutObject(arg) if !arg.cached => Some((arg.id.clone(), arg.put)),
			_ => None,
		})
		.collect()
}
