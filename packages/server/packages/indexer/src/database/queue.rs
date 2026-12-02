use {
	super::{super::Indexer, database_index_queue_subject},
	futures::{FutureExt as _, StreamExt as _, stream},
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		time::Duration,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_index::prelude::*,
	tangram_messenger::Messenger as _,
	tokio_stream::wrappers::IntervalStream,
};

struct NamedCheckout {
	id: tg::Id,
	specifier: tg::Specifier,
}

impl Indexer {
	pub(crate) async fn database_index_queue_task(
		&self,
		queue: &tangram_server_core::config::DatabaseIndexQueue,
		region: &str,
		stopper: &Stopper,
	) -> tg::Result<()> {
		let wakeup_interval = queue.wakeup_interval;
		tangram_futures::retry(&self.retry_options(), || async {
			match self
				.database_index_queue_task_inner(queue, region, wakeup_interval, stopper)
				.await
			{
				Ok(()) => Ok(ControlFlow::Break(())),
				Err(error) => {
					tracing::error!(error = %error.trace(), "failed to service the database index queue");

					Ok(ControlFlow::Continue(error))
				},
			}
		})
		.await?;

		Ok(())
	}

	async fn database_index_queue_task_inner(
		&self,
		queue: &tangram_server_core::config::DatabaseIndexQueue,
		region: &str,
		wakeup_interval: Duration,
		stopper: &Stopper,
	) -> tg::Result<()> {
		let subject = database_index_queue_subject();
		let notifications = self
			.server
			.messenger
			.subscribe::<()>(subject.clone())
			.await
			.map_err(
				|error| tg::error!(!error, %subject, "failed to subscribe to database index queue notifications"),
			)?
			.map(|_| ());
		let interval = IntervalStream::new(tokio::time::interval(wakeup_interval))
			.skip(1)
			.map(|_| ());
		let wakeups = stream::select(notifications, interval);
		let mut wakeups = wakeups.boxed();

		// Track the last applied batch, because the read connection can return batches until their deletion reaches it.
		let mut after = None;
		loop {
			if stopper.stopped() {
				return Ok(());
			}
			while wakeups.next().now_or_never().flatten().is_some() {}
			let count = self
				.database_index_queue_batch(queue, region, &mut after)
				.await?;
			if count == 0
				&& tokio::select! {
					() = stopper.wait() => return Ok(()),
					wakeup = wakeups.next() => wakeup.is_none(),
				} {
				return Err(tg::error!("the database index queue wakeup stream ended"));
			}
		}
	}

	async fn database_index_queue_batch(
		&self,
		queue: &tangram_server_core::config::DatabaseIndexQueue,
		region: &str,
		after: &mut Option<tangram_server_core::database::index::queue::BatchId>,
	) -> tg::Result<usize> {
		// Dequeue a batch.
		let arg = tangram_server_core::database::index::queue::DequeueArg {
			after: *after,
			batch_size: queue.batch_size,
			region: region.to_owned(),
		};
		let entries = self
			.server
			.database
			.dequeue_index_queue(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to dequeue the database index queue"))?;
		if entries.is_empty() {
			return Ok(0);
		}

		// Deserialize the index writes.
		let count = entries.len();
		let batch = entries.last().unwrap().batch;
		let mut args = Vec::with_capacity(count);
		for entry in entries {
			let arg = tangram_index::write::Arg::deserialize(&entry.payload)?;
			args.push(arg);
		}

		// Submit each queue entry sequentially to preserve transaction order.
		for arg in args {
			if !self
				.server
				.components
				.checkout
				.named_checkout_maintenance_enabled(&self.server)
				|| !Self::database_index_queue_batch_contains_named_node_mutation(&arg)
			{
				self.index_database_queue_batch(arg).await?;
				continue;
			}
			tangram_server_core::checkpoint!(
				self.server,
				"indexer.database_index_queue.named_node"
			)
			.await;
			let guard = self.server.components.checkout.lock().acquire().await;
			if !self
				.server
				.components
				.checkout
				.named_checkout_maintenance_enabled(&self.server)
			{
				self.index_database_queue_batch(arg).await?;
				continue;
			}
			let (arg, mut invalidations) = self.prepare_database_index_queue_batch(arg).await?;
			invalidations
				.sort_by_key(|checkout| std::cmp::Reverse(checkout.specifier.components().count()));
			for checkout in invalidations {
				self.server
					.components
					.checkout
					.remove_named_checkout_entry_with_lock(
						&self.server,
						&guard,
						&checkout.id,
						&checkout.specifier,
					)
					.await?;
			}
			self.index_database_queue_batch(arg).await?;
		}
		*after = Some(batch);
		let arg = tangram_server_core::database::index::queue::DeleteArg {
			batch,
			region: region.to_owned(),
		};
		self.server
			.database
			.delete_index_queue(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to delete a database index queue batch"))?;

		Ok(count)
	}

	async fn index_database_queue_batch(&self, arg: tangram_index::write::Arg) -> tg::Result<()> {
		let result =
			self.server.index.write(arg).await.map_err(|error| {
				tg::error!(!error, "failed to index a database index queue batch")
			})?;
		if let Err(error) = result {
			tracing::error!(error = %error.trace(), "discarding a rejected database index queue batch");
		}
		Ok(())
	}

	fn database_index_queue_batch_contains_named_node_mutation(
		arg: &tangram_index::write::Arg,
	) -> bool {
		arg.writes
			.iter()
			.any(|write| Self::database_index_queue_named_node_id(write).is_some())
	}

	fn database_index_queue_named_node_id(write: &tangram_index::Write) -> Option<tg::Id> {
		let id = match write {
			tangram_index::Write::DeleteGroup(arg) => arg.id.clone().into(),
			tangram_index::Write::DeleteOrganization(arg) => arg.id.clone().into(),
			tangram_index::Write::DeleteTag(arg) => arg.id.clone().into(),
			tangram_index::Write::DeleteUser(arg) => arg.id.clone().into(),
			tangram_index::Write::PutGroup(arg) => arg.id.clone().into(),
			tangram_index::Write::PutOrganization(arg) => arg.id.clone().into(),
			tangram_index::Write::PutTag(arg) => arg.id.clone().into(),
			tangram_index::Write::PutUser(arg) => arg.id.clone().into(),
			_ => return None,
		};

		Some(id)
	}

	async fn prepare_database_index_queue_batch(
		&self,
		arg: tangram_index::write::Arg,
	) -> tg::Result<(tangram_index::write::Arg, Vec<NamedCheckout>)> {
		let ids = arg
			.writes
			.iter()
			.filter_map(Self::database_index_queue_named_node_id)
			.collect::<BTreeSet<_>>()
			.into_iter()
			.collect::<Vec<_>>();
		let nodes = self
			.server
			.components
			.checkout
			.try_get_named_checkout_nodes(&self.server, &ids)
			.await?;
		let mut invalidations = BTreeMap::<tg::Id, tg::Specifier>::new();
		let mut writes = Vec::with_capacity(arg.writes.len());
		for write in arg.writes {
			let invalidation = match &write {
				tangram_index::Write::DeleteGroup(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes.get(&id).map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::DeleteOrganization(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes.get(&id).map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::DeleteTag(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes.get(&id).map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::DeleteUser(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes.get(&id).map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::PutGroup(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes
						.get(&id)
						.filter(|node| node.parent != arg.parent || node.specifier != arg.specifier)
						.map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::PutOrganization(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes
						.get(&id)
						.filter(|node| node.specifier != arg.specifier)
						.map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::PutTag(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes
						.get(&id)
						.filter(|node| {
							node.parent != arg.parent
								|| node.specifier != arg.specifier
								|| node.target.as_ref() != Some(&arg.target)
						})
						.map(|node| (id, node.specifier.clone()))
				},
				tangram_index::Write::PutUser(arg) => {
					let id = tg::Id::from(arg.id.clone());
					nodes
						.get(&id)
						.filter(|node| node.specifier != arg.specifier)
						.map(|node| (id, node.specifier.clone()))
				},
				_ => None,
			};
			if let Some((id, specifier)) = invalidation {
				writes.push(tangram_index::Write::DeleteCheckout(Box::new(
					tangram_index::checkout::delete::Arg { id: id.clone() },
				)));
				invalidations.insert(id, specifier);
			}
			writes.push(write);
		}
		let invalidations = invalidations
			.into_iter()
			.map(|(id, specifier)| NamedCheckout { id, specifier })
			.collect();
		let arg = tangram_index::write::Arg { writes };

		Ok((arg, invalidations))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn subject_has_no_partition() {
		assert_eq!(database_index_queue_subject(), "database.index.queue");
	}
}
