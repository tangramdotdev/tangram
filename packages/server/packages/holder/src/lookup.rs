use {
	futures::{FutureExt as _, future::BoxFuture},
	std::task::Poll,
	tangram_client::prelude::*,
	tokio::sync::oneshot,
};

/// A single read shared by the two passes of a local lookup. On an index
/// miss the caller can start searching elsewhere without discarding the
/// holder's response or moving the deadline.
pub struct Lookup<'a, T> {
	miss: oneshot::Receiver<()>,
	read: BoxFuture<'a, tg::Result<Option<T>>>,
	output: Poll<Option<T>>,
}

impl<'a, T> Lookup<'a, T> {
	pub fn new<F: Future<Output = tg::Result<Option<T>>> + Send + 'a>(
		read: impl FnOnce(oneshot::Sender<()>) -> F,
	) -> Self {
		let (sender, miss) = oneshot::channel();
		Self {
			miss,
			read: read(sender).boxed(),
			output: Poll::Pending,
		}
	}

	pub async fn first(&mut self) -> tg::Result<bool> {
		tokio::select! {
			output = &mut self.read => {
				let output = output?;
				let found = output.is_some();
				self.output = Poll::Ready(output);
				Ok(found)
			},
			Ok(()) = &mut self.miss => Ok(false),
		}
	}

	pub async fn finish(&mut self) -> tg::Result<Option<T>> {
		match std::mem::replace(&mut self.output, Poll::Pending) {
			Poll::Ready(output) => Ok(output),
			Poll::Pending => (&mut self.read).await,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn response_between_passes() {
		let (send, response) = oneshot::channel();
		let mut lookup = Lookup::new(|miss| async move {
			miss.send(()).unwrap();
			Ok(Some(response.await.unwrap()))
		});
		assert!(!lookup.first().await.unwrap());
		send.send(123).unwrap();
		assert_eq!(lookup.finish().await.unwrap(), Some(123));
	}

	#[tokio::test]
	async fn miss_and_completed_result() {
		for expected in [None, Some(123)] {
			let mut lookup = Lookup::new(|_| async move { Ok(expected) });
			assert_eq!(lookup.first().await.unwrap(), expected.is_some());
			assert_eq!(lookup.finish().await.unwrap(), expected);
		}
	}

	#[tokio::test]
	async fn another_location_wins() {
		let (send, response) = oneshot::channel::<u32>();
		let mut lookup = Lookup::new(|miss| async move {
			miss.send(()).unwrap();
			Ok(Some(response.await.unwrap()))
		});
		assert!(!lookup.first().await.unwrap());
		drop(lookup);
		assert!(send.send(123).is_err());
	}
}
