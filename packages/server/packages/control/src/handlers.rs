use {
	tangram_client::prelude::*,
	tokio::{sync::oneshot, task::JoinSet},
};

/// The requests of one control stream. Dropping the stream aborts its tasks.
#[derive(Default)]
pub struct Handlers(JoinSet<tg::Result<()>>);

/// Queue dependent transitions in receive order without making unrelated
/// requests wait for them.
#[derive(Default)]
pub struct Order(Option<oneshot::Receiver<()>>);

impl Handlers {
	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.0.is_empty()
	}

	pub fn spawn(&mut self, future: impl Future<Output = tg::Result<()>> + Send + 'static) {
		self.0.spawn(future);
	}

	pub fn spawn_ordered(
		&mut self,
		order: &mut Order,
		future: impl Future<Output = tg::Result<()>> + Send + 'static,
	) {
		let (done, wait) = oneshot::channel();
		let previous = order.0.replace(wait);
		self.spawn(async move {
			if let Some(previous) = previous {
				previous
					.await
					.map_err(|_| tg::error!("the previous control request failed"))?;
			}
			future.await?;
			done.send(()).ok();
			Ok(())
		});
	}

	/// Reap handlers while waiting for input. Keep the same receive future
	/// because acknowledging a message can yield after consuming it.
	pub async fn receive<T>(
		&mut self,
		input: impl Future<Output = tg::Result<T>>,
	) -> tg::Result<T> {
		let mut input = std::pin::pin!(input);
		tokio::select! {
			result = &mut input => result,
			result = self.reap() => result,
		}
	}

	pub async fn reap<T>(&mut self) -> tg::Result<T> {
		self.drain().await?;
		std::future::pending().await
	}

	pub async fn drain(&mut self) -> tg::Result<()> {
		while let Some(result) = self.0.join_next().await {
			result.map_err(|error| tg::error!(!error, "a control request task failed"))??;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_blocked_request_allows_input_and_independent_requests() {
		let mut handlers = Handlers::default();
		let mut order = Order::default();
		let (resume, wait) = oneshot::channel();
		let (started, ready) = oneshot::channel();
		let (next, mut received) = oneshot::channel();
		handlers.spawn_ordered(&mut order, async move {
			started.send(()).unwrap();
			wait.await.unwrap();
			Ok(())
		});
		handlers
			.receive(async {
				ready.await.unwrap();
				Ok(())
			})
			.await
			.unwrap();
		handlers.spawn_ordered(&mut order, async move {
			next.send(()).unwrap();
			Ok(())
		});
		let (sender, response) = oneshot::channel();
		handlers.spawn(async move {
			sender.send(42).unwrap();
			Ok(())
		});
		let read = handlers.receive(async { Ok(response.await.unwrap()) });
		let answer = tokio::time::timeout(std::time::Duration::from_secs(2), read)
			.await
			.unwrap()
			.unwrap();
		assert_eq!(answer, 42);
		assert_eq!(
			received.try_recv(),
			Err(oneshot::error::TryRecvError::Empty)
		);
		resume.send(()).unwrap();
		handlers.drain().await.unwrap();
		received.await.unwrap();
	}

	#[tokio::test]
	async fn errors_reach_the_receiver_and_shutdown_cancels_outstanding_tasks() {
		let mut handlers = Handlers::default();
		let (sender, receiver) = oneshot::channel::<()>();
		handlers.spawn(async move {
			let _sender = sender;
			std::future::pending().await
		});
		handlers.spawn(async { Err(tg::error!("request failed")) });
		assert!(
			handlers
				.receive::<()>(std::future::pending())
				.await
				.is_err()
		);
		drop(handlers);
		assert!(receiver.await.is_err());
	}
}
