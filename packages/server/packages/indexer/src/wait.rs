use {
	crate::{Indexer, queue::Queue},
	futures::StreamExt as _,
	std::time::Instant,
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
};

#[cfg(test)]
mod tests;

pub(super) type Receiver = tokio::sync::mpsc::Receiver<Request>;
pub(super) type Sender = tokio::sync::mpsc::Sender<Request>;

pub(super) struct Request {
	id: String,
	phase_started: Instant,
	span: tracing::Span,
	sender: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

impl Request {
	fn finish_phase(&mut self, field: &'static str) {
		let now = Instant::now();
		self.span
			.record(field, (now - self.phase_started).as_secs_f64() * 1000.0);
		self.phase_started = now;
	}
}

impl Indexer {
	#[tracing::instrument(name = "indexer.wait", level = "info", skip_all, fields(
		%id,
		admission_ms = tracing::field::Empty,
		object_puts_ms = tracing::field::Empty,
		queue_ms = tracing::field::Empty,
		queue_read = tracing::field::Empty,
		queue_target = tracing::field::Empty,
	), err)]
	pub(crate) async fn wait_for_indexing(
		&self,
		wait_sender: &Sender,
		id: String,
	) -> tg::Result<()> {
		tangram_server_core::checkpoint!(
			self.server,
			"indexer.request.receive",
			request = id.clone()
		)
		.await;
		let (sender, receiver) = tokio::sync::oneshot::channel();
		let request = Request {
			id,
			phase_started: Instant::now(),
			span: tracing::Span::current(),
			sender,
		};
		wait_sender
			.send(request)
			.await
			.map_err(|_| tg::error!("the indexer wait task stopped"))?;
		receiver
			.await
			.map_err(|_| tg::error!("the indexer wait task stopped"))??;
		Ok(())
	}

	/// Answer each wait request once the object put tasks have finished and the index queue has processed the index writes that it was given before the request.
	pub(super) async fn wait_task(
		&self,
		queue: &Queue,
		receiver: Receiver,
		stopper: Stopper,
	) -> tg::Result<()> {
		let config = &self.server.config.indexer.request;
		let batches = tokio_stream::wrappers::ReceiverStream::new(receiver)
			.ready_chunks(config.wait_batch_size)
			.for_each_concurrent(config.wait_concurrency, |requests| {
				self.wait_batch(queue, requests)
			});
		tokio::select! {
			() = stopper.wait() => Ok(()),
			() = batches => Err(tg::error!("the indexer wait request channel closed")),
		}
	}

	async fn wait_batch(&self, queue: &Queue, mut requests: Vec<Request>) {
		requests.retain(|request| !request.sender.is_closed());
		let Some(first) = requests.first() else {
			return;
		};
		let request = first.id.clone();
		for item in &mut requests {
			item.finish_phase("admission_ms");
		}
		tangram_server_core::checkpoint!(self.server, "indexer.request.wait", request,).await;
		self.server
			.components
			.object
			.wait_remote_object_put_tasks()
			.await;

		Self::wait_queue(
			queue,
			requests,
			self.server.config.indexer.request.poll_interval,
		)
		.await;
	}

	async fn wait_queue(
		queue: &Queue,
		mut requests: Vec<Request>,
		poll_interval: std::time::Duration,
	) {
		// The remote puts may themselves enqueue writes, so take the write snapshot afterwards.
		let (read, target) = {
			let state = queue.state.lock().unwrap();
			(state.read_sequence(), state.target_sequence())
		};
		for item in &mut requests {
			item.finish_phase("object_puts_ms");
			item.span.record("queue_read", read);
			item.span.record("queue_target", target);
		}
		loop {
			let changed = queue.changed.notified();
			tokio::pin!(changed);
			changed.as_mut().enable();
			if queue.state.lock().unwrap().read_sequence() >= target {
				break;
			}
			requests.retain(|item| !item.sender.is_closed());
			if requests.is_empty() {
				return;
			}
			tokio::select! {
				() = &mut changed => {},
				() = tokio::time::sleep(poll_interval) => {},
			}
		}
		for mut request in requests {
			request.finish_phase("queue_ms");
			request.sender.send(Ok(())).ok();
		}
	}
}
