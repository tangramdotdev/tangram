use {
	crate::{
		Indexer,
		object::ObjectPut,
		queue::{Kind, Next, Payload, Queue, Work, Writes},
	},
	std::{
		collections::{BTreeSet, VecDeque},
		ops::ControlFlow,
		sync::Arc,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
};

#[cfg(test)]
mod tests;

impl Indexer {
	pub(super) async fn write_task(&self, queue: &Arc<Queue>, stopper: Stopper) -> tg::Result<()> {
		let kind = queue.kind;
		let arg = ProcessQueue {
			batch_size: queue.options.read_batch_size,
			concurrency: queue.options.write_concurrency,
			queue,
			stopper: &stopper,
		};
		let read = |start, end| self.get_queue_items_with_retry(kind, start, end);
		let process = |work| {
			let indexer = self.clone();
			let queue = queue.clone();
			async move { indexer.process_writes(&queue, work).await }
		};
		process_queue(arg, read, process).await
	}

	async fn process_writes(&self, queue: &Queue, work: Work) -> tg::Result<()> {
		let Work {
			item,
			payload,
			sequence,
		} = work;
		let kind = queue.kind;

		// Process the writes.
		self.process_writes_with_retry(kind, sequence, &payload)
			.await?;
		queue.state.lock().unwrap().finish_processing(sequence);
		queue.changed.notify_waiters();

		// Delete the writes' queue item once its write finishes, so that the write cannot recreate the deleted queue item.
		if item {
			loop {
				let notified = queue.changed.notified();
				if queue
					.state
					.lock()
					.unwrap()
					.queue_item_write_finished(sequence)
				{
					break;
				}
				notified.await;
			}
			self.delete_queue_item(kind, sequence).await?;
		}

		// Complete the sequence.
		queue.state.lock().unwrap().complete(sequence);
		queue.changed.notify_waiters();

		Ok(())
	}

	async fn process_writes_with_retry(
		&self,
		kind: Kind,
		sequence: u64,
		payload: &Payload,
	) -> tg::Result<()> {
		let result = tangram_futures::retry(&self.retry_options(), || async {
			let result = match Self::read_writes(kind, payload) {
				Ok(Writes::Archive(arg)) => self.process_archive_writes(arg).await,
				Ok(Writes::Index(arg)) => self.process_index_writes(arg).await,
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

	fn read_writes(kind: Kind, payload: &Payload) -> tg::Result<Writes> {
		// Take the typed writes that were handed over in memory, and decode the writes read from the cache.
		let writes = match payload {
			Payload::Writes(writes) => writes.clone(),
			Payload::Serialized(bytes) => Writes::deserialize(kind, bytes)?,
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
			.try_wait_for_object_put_batch(
				&self.server.config.indexer.archive_queue.write_retry,
				&puts,
			)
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
		// Wait for the cache puts of the object writes that are not cached, whose puts may still be in flight.
		let puts = uncached_object_puts(&arg);
		let missing = self
			.wait_for_object_put_batch(&self.server.config.object.put.concurrent_cache_retry, puts)
			.await?;

		// Discard the object writes whose objects never reached the cache, and the object writes that depend on them.
		let (arg, discarded) = discard_absent_object_writes(arg, &missing);
		for put in &discarded {
			if missing.contains(&(put.id.clone(), put.put)) {
				tracing::error!(id = %put.id, put = ?put.put, "discarding an object write because the object put is absent from the cache");
			} else {
				tracing::error!(id = %put.id, put = ?put.put, "discarding an object write because the object put of an object in its stored subtree is absent from the cache");
			}
		}
		if !discarded.is_empty() && arg.is_empty() {
			return Ok(Ok(()));
		}

		// Apply the remaining writes.
		let result = self.component.write_index(&self.server, arg).await?;

		Ok(result)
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

/// The queue that a write task processes.
struct ProcessQueue<'a> {
	batch_size: u64,
	concurrency: usize,
	queue: &'a Queue,
	stopper: &'a Stopper,
}

/// Process a queue's writes in sequence order up to the concurrency until the stop, and then finish the writes in progress. The writes are taken from the queue's memory while they are there, and are otherwise read from the cache's queue a batch at a time. A queue that is not durable also processes all of its remaining writes after the stop, because nothing else holds them.
async fn process_queue<R, RFut, P, PFut>(
	arg: ProcessQueue<'_>,
	read: R,
	process: P,
) -> tg::Result<()>
where
	R: Fn(u64, u64) -> RFut,
	RFut: Future<Output = tg::Result<Vec<(u64, bytes::Bytes)>>>,
	P: Fn(Work) -> PFut,
	PFut: Future<Output = tg::Result<()>> + Send + 'static,
{
	let ProcessQueue {
		batch_size,
		concurrency,
		queue,
		stopper,
	} = arg;
	let kind = queue.kind;
	let drain = !queue.state.lock().unwrap().durable();
	let mut stopped = false;
	let mut tasks = tokio::task::JoinSet::new();
	let mut read_items = VecDeque::new();
	loop {
		let notified = queue.changed.notified();

		// Process the writes in sequence order up to the concurrency, reading the writes that are only in the cache a batch at a time, and no more queue items than there are free tasks, so that the queue items read from the cache and not yet processed do not exceed the concurrency.
		while (!stopped || drain) && tasks.len() < concurrency {
			if let Some(work) = read_items.pop_front() {
				tasks.spawn(process(work));
				continue;
			}
			let free = u64::try_from(concurrency - tasks.len()).unwrap_or(u64::MAX);
			let batch_size = batch_size.min(free);
			let next = queue.state.lock().unwrap().pop_writes(batch_size);
			match next {
				None => break,
				Some(Next::Items { end, start }) => {
					let items = read(start, end).await?;
					let present = items
						.iter()
						.map(|(sequence, _)| *sequence)
						.collect::<BTreeSet<_>>();
					let unexpected = queue
						.state
						.lock()
						.unwrap()
						.complete_absent_items(start, end, &present);
					queue.changed.notify_waiters();
					for sequence in unexpected {
						tracing::error!(
							?kind,
							sequence,
							"discarding queue writes because their queue item is absent from the cache"
						);
					}
					read_items.extend(items.into_iter().map(|(sequence, payload)| Work {
						item: true,
						payload: Payload::Serialized(payload),
						sequence,
					}));
				},
				Some(Next::Memory(work)) => {
					tasks.spawn(process(work));
				},
			}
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

/// Split an index write's writes into the writes to apply and the object writes to discard, which are the object writes whose puts are missing from the cache and the object writes that say that their subtrees are stored and have a discarded child, so that the index never records an object or a stored subtree that is absent from the cache.
fn discard_absent_object_writes(
	arg: tangram_index::write::Arg,
	missing: &BTreeSet<(tg::object::Id, [u8; 16])>,
) -> (
	tangram_index::write::Arg,
	Vec<tangram_index::object::put::Arg>,
) {
	// Discard nothing if no object put is missing.
	if missing.is_empty() {
		return (arg, Vec::new());
	}

	// Mark the object writes whose puts are missing from the cache.
	let mut discard = arg
		.writes
		.iter()
		.map(|write| match write {
			tangram_index::Write::PutObject(put) => missing.contains(&(put.id.clone(), put.put)),
			_ => false,
		})
		.collect::<Vec<_>>();
	let mut discarded = arg
		.writes
		.iter()
		.zip(&discard)
		.filter_map(|(write, discard)| match write {
			tangram_index::Write::PutObject(put) if *discard => Some(put.id.clone()),
			_ => None,
		})
		.collect::<BTreeSet<_>>();

	// Mark the object writes that say that their subtrees are stored and have a discarded child, until no more are marked.
	loop {
		let mut changed = false;
		for (write, discard) in arg.writes.iter().zip(&mut discard) {
			let tangram_index::Write::PutObject(put) = write else {
				continue;
			};
			if *discard
				|| !put.storage.contains(tg::object::storage::Set::SUBTREE)
				|| put.children.is_disjoint(&discarded)
			{
				continue;
			}
			*discard = true;
			discarded.insert(put.id.clone());
			changed = true;
		}
		if !changed {
			break;
		}
	}

	// Split the writes.
	let mut writes = Vec::with_capacity(arg.writes.len());
	let mut puts = Vec::new();
	for (write, discard) in arg.writes.into_iter().zip(discard) {
		match write {
			tangram_index::Write::PutObject(put) if discard => puts.push(*put),
			write => writes.push(write),
		}
	}
	let arg = tangram_index::write::Arg { writes };

	(arg, puts)
}
