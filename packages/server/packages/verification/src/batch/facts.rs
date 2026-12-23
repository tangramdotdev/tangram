use {
	futures::{SinkExt as _, StreamExt as _, channel::mpsc, channel::oneshot},
	std::{
		collections::HashMap,
		convert::Infallible,
		ops::ControlFlow,
		sync::{
			Arc, Mutex,
			atomic::{AtomicUsize, Ordering},
		},
	},
	tangram_client::prelude::*,
};

pub use tangram_index::verify::facts::{Output, Request};

pub type Receiver<E> = mpsc::Receiver<Message<E>>;
pub type Response<E> = Result<ControlFlow<Output, E>, tg::Error>;

pub struct Message<E> {
	pub request: Request,
	pub sender: oneshot::Sender<Result<ControlFlow<Output, E>, tg::Error>>,
}

enum CacheEntry<E> {
	Pending(Vec<oneshot::Sender<Option<Response<E>>>>),
	Ready(Response<E>),
}

pub struct Cache<E> {
	entries: Arc<Mutex<HashMap<Request, CacheEntry<E>>>>,
}

struct CacheMissGuard<E> {
	cache: Cache<E>,
	key: Option<Request>,
}

pub struct Client<E> {
	cache: Cache<E>,
	concurrency: usize,
	reads: Arc<AtomicUsize>,
	sender: mpsc::Sender<Message<E>>,
}

#[must_use]
pub fn channel<E>(concurrency: usize) -> (Client<E>, Receiver<E>) {
	channel_with_cache(concurrency, Cache::new())
}

#[must_use]
pub fn channel_with_cache<E>(concurrency: usize, cache: Cache<E>) -> (Client<E>, Receiver<E>) {
	let concurrency = concurrency.max(1);
	let (sender, receiver) = mpsc::channel(concurrency);
	let client = Client {
		cache,
		concurrency,
		reads: Arc::new(AtomicUsize::new(0)),
		sender,
	};

	(client, receiver)
}

pub async fn read(
	index: &impl tangram_index::Index,
	receiver: Receiver<Infallible>,
	concurrency: usize,
) -> tg::Result<()> {
	let mut batches = receiver.ready_chunks(concurrency);
	while let Some(messages) = batches.next().await {
		let (requests, senders): (Vec<_>, Vec<_>) = messages
			.into_iter()
			.map(|message| (message.request, message.sender))
			.unzip();
		let outputs = index.read_verification_facts(requests).await?;
		if outputs.len() != senders.len() {
			return Err(tg::error!("unexpected number of verification facts"));
		}
		for (sender, output) in senders.into_iter().zip(outputs) {
			sender.send(Ok(ControlFlow::Break(output))).ok();
		}
	}

	Ok(())
}

#[cfg(test)]
pub async fn serve<E, F, Fut>(receiver: Receiver<E>, concurrency: usize, handler: F)
where
	F: Clone + Fn(Request) -> Fut,
	Fut: std::future::Future<Output = Response<E>>,
{
	let concurrency = concurrency.max(1);
	receiver
		.for_each_concurrent(concurrency, move |message| {
			let handler = handler.clone();
			async move {
				let response = handler(message.request).await;
				message.sender.send(response).ok();
			}
		})
		.await;
}

impl<E> Cache<E> {
	#[must_use]
	pub fn new() -> Self {
		Self {
			entries: Arc::new(Mutex::new(HashMap::new())),
		}
	}
}

impl<E> Default for Cache<E> {
	fn default() -> Self {
		Self::new()
	}
}

impl<E> Clone for Cache<E> {
	fn clone(&self) -> Self {
		Self {
			entries: self.entries.clone(),
		}
	}
}

impl<E> CacheMissGuard<E>
where
	E: Clone,
{
	fn publish(&mut self, response: &Response<E>) {
		let key = self.key.take().unwrap();
		let waiters = {
			let mut entries = self.cache.entries.lock().unwrap();
			let previous = entries.insert(key, CacheEntry::Ready(response.clone()));
			let Some(CacheEntry::Pending(waiters)) = previous else {
				unreachable!();
			};

			waiters
		};
		for waiter in waiters {
			waiter.send(Some(response.clone())).ok();
		}
	}
}

impl<E> Drop for CacheMissGuard<E> {
	fn drop(&mut self) {
		let Some(key) = self.key.take() else {
			return;
		};
		let waiters = {
			let mut entries = self.cache.entries.lock().unwrap();
			let Some(CacheEntry::Pending(waiters)) = entries.remove(&key) else {
				unreachable!();
			};

			waiters
		};
		for waiter in waiters {
			waiter.send(None).ok();
		}
	}
}

impl<E> Client<E>
where
	E: Clone + Send + Sync + 'static,
{
	#[must_use]
	pub(crate) fn concurrency(&self) -> usize {
		self.concurrency
	}

	#[must_use]
	pub(crate) fn reads(&self) -> usize {
		self.reads.load(Ordering::Relaxed)
	}

	pub(crate) async fn read(&self, request: Request) -> Response<E> {
		tokio::task::consume_budget().await;
		let mut miss = loop {
			let receiver = {
				let mut entries = self.cache.entries.lock().unwrap();
				match entries.entry(request.clone()) {
					std::collections::hash_map::Entry::Occupied(mut entry) => match entry.get_mut()
					{
						CacheEntry::Pending(waiters) => {
							let (sender, receiver) = oneshot::channel();
							waiters.push(sender);

							receiver
						},
						CacheEntry::Ready(response) => return response.clone(),
					},
					std::collections::hash_map::Entry::Vacant(entry) => {
						entry.insert(CacheEntry::Pending(Vec::new()));

						break CacheMissGuard {
							cache: self.cache.clone(),
							key: Some(request.clone()),
						};
					},
				}
			};
			match receiver.await {
				Err(_) | Ok(None) => (),
				Ok(Some(response)) => return response,
			}
		};
		self.record_read(&request);
		let response = Self::request(self.sender.clone(), request).await;
		miss.publish(&response);

		response
	}

	fn record_read(&self, request: &Request) {
		self.reads.fetch_add(1, Ordering::Relaxed);
		match request {
			Request::ObjectChild { child: object, .. } => {
				tracing::debug!(%object, "check object parent for verification");
			},
			Request::ObjectParents { object, .. } => {
				tracing::debug!(%object, "read object parents for verification");
			},
			_ => {},
		}
	}

	async fn request(
		mut request_sender: mpsc::Sender<Message<E>>,
		request: Request,
	) -> Response<E> {
		let (sender, receiver) = oneshot::channel();
		let message = Message { request, sender };
		request_sender
			.send(message)
			.await
			.map_err(|error| tg::error!(!error, "failed to send a verification fact request"))?;
		let response = receiver.await.map_err(|error| {
			tg::error!(!error, "failed to receive a verification fact response")
		})??;

		Ok(response)
	}
}

impl<E> Clone for Client<E> {
	fn clone(&self) -> Self {
		Self {
			cache: self.cache.clone(),
			concurrency: self.concurrency,
			reads: self.reads.clone(),
			sender: self.sender.clone(),
		}
	}
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		std::{
			sync::{
				Arc,
				atomic::{AtomicUsize, Ordering},
			},
			time::Duration,
		},
		tokio::sync::Barrier,
	};

	#[derive(Clone, Copy, Debug, Eq, PartialEq)]
	enum Retry {
		Retry,
	}

	#[tokio::test]
	async fn cancellation_does_not_retain_the_channel() {
		let requests = Arc::new(AtomicUsize::new(0));
		let cache = Cache::new();
		let (client, receiver) = channel_with_cache::<!>(1, cache.clone());
		let provide = serve(receiver, 1, {
			let requests = requests.clone();
			move |_| {
				let index = requests.fetch_add(1, Ordering::SeqCst);
				async move {
					tokio::task::yield_now().await;
					if index == 0 {
						return Err(tg::error!("an expected fact error"));
					}

					Ok(ControlFlow::Break(Output::Id(None)))
				}
			}
		});
		let verify = async move {
			let first = client.read(Request::Id {
				id: tg::user::Id::new().into(),
			});
			let second = client.read(Request::Id {
				id: tg::user::Id::new().into(),
			});

			futures::try_join!(first, second)
		};
		let result = tokio::time::timeout(
			Duration::from_secs(1),
			futures::future::join(verify, provide),
		)
		.await
		.unwrap();
		drop(cache);

		assert!(result.0.is_err());
		assert_eq!(requests.load(Ordering::SeqCst), 2);
	}

	#[tokio::test]
	async fn the_consumer_is_the_concurrency_limit() {
		const CONCURRENCY: usize = 2;
		const TOTAL: usize = 8;

		let active = Arc::new(AtomicUsize::new(0));
		let barrier = Arc::new(Barrier::new(CONCURRENCY));
		let maximum = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = channel::<!>(CONCURRENCY);
		let provide = serve(receiver, CONCURRENCY, {
			let active = active.clone();
			let barrier = barrier.clone();
			let maximum = maximum.clone();
			move |_| {
				let active = active.clone();
				let barrier = barrier.clone();
				let maximum = maximum.clone();
				async move {
					let current = active.fetch_add(1, Ordering::SeqCst) + 1;
					maximum.fetch_max(current, Ordering::SeqCst);
					barrier.wait().await;
					active.fetch_sub(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Id(None)))
				}
			}
		});
		let verify = async move {
			let reads = (0..TOTAL).map(|_| {
				let client = client.clone();
				async move {
					let id = tg::Id::from(tg::user::Id::new());

					client.read(Request::Id { id }).await
				}
			});

			futures::future::try_join_all(reads).await
		};
		let (responses, ()) = futures::future::join(verify, provide).await;

		assert_eq!(responses.unwrap().len(), TOTAL);
		assert_eq!(maximum.load(Ordering::SeqCst), CONCURRENCY);
	}

	#[tokio::test]
	async fn direct_fact_requests_are_deduplicated() {
		let requests = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = channel::<!>(2);
		let provide = serve(receiver, 2, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Id(None)))
				}
			}
		});
		let verify = async move {
			let id = tg::Id::from(tg::user::Id::new());
			let request = Request::Id { id };
			let first = client.read(request.clone());
			let second = client.read(request);

			futures::try_join!(first, second)
		};
		let (responses, ()) = futures::future::join(verify, provide).await;

		let (first, second) = responses.unwrap();
		assert!(matches!(first, ControlFlow::Break(Output::Id(None))));
		assert!(matches!(second, ControlFlow::Break(Output::Id(None))));
		assert_eq!(requests.load(Ordering::SeqCst), 1);
	}

	#[tokio::test]
	async fn paged_fact_requests_are_deduplicated() {
		let requests = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = channel::<!>(2);
		let provide = serve(receiver, 2, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);
					let output = Output::Delegations {
						delegations: Vec::new(),
						next: None,
					};

					Ok(ControlFlow::Break(output))
				}
			}
		});
		let verify = async move {
			let request = Request::Delegations {
				after: None,
				limit: 1,
				resource: tg::user::Id::new().into(),
			};
			let first = client.read(request.clone());
			let second = client.read(request);

			futures::try_join!(first, second)
		};
		let (responses, ()) = futures::future::join(verify, provide).await;

		let (first, second) = responses.unwrap();
		assert!(matches!(
			first,
			ControlFlow::Break(Output::Delegations { .. })
		));
		assert!(matches!(
			second,
			ControlFlow::Break(Output::Delegations { .. })
		));
		assert_eq!(requests.load(Ordering::SeqCst), 1);
	}

	#[tokio::test]
	async fn fact_cache_is_shared_across_channels() {
		let requests = Arc::new(AtomicUsize::new(0));
		let cache = Cache::<!>::new();
		let (first_client, first_receiver) = channel_with_cache(1, cache.clone());
		let (second_client, second_receiver) = channel_with_cache(1, cache);
		let first_provider = serve(first_receiver, 1, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Id(None)))
				}
			}
		});
		let second_provider = serve(second_receiver, 1, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Id(None)))
				}
			}
		});
		let verify = async move {
			let id = tg::Id::from(tg::user::Id::new());
			let request = Request::Id { id };
			let first = first_client.read(request.clone());
			let second = second_client.read(request);

			futures::try_join!(first, second)
		};
		let providers = futures::future::join(first_provider, second_provider);
		let (responses, ((), ())) = futures::future::join(verify, providers).await;

		let (first, second) = responses.unwrap();
		assert!(matches!(first, ControlFlow::Break(Output::Id(None))));
		assert!(matches!(second, ControlFlow::Break(Output::Id(None))));
		assert_eq!(requests.load(Ordering::SeqCst), 1);
	}

	#[tokio::test]
	async fn parent_pages_are_cached() {
		let requests = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = channel::<!>(2);
		let provide = serve(receiver, 2, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Ids {
						ids: Vec::new(),
						next: None,
					}))
				}
			}
		});
		let verify = async move {
			let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
			let object_request = Request::ObjectParents {
				after: None,
				limit: 1,
				object,
			};
			let first = client.read(object_request.clone()).await?;
			assert!(matches!(first, ControlFlow::Break(Output::Ids { .. })));
			let second = client.read(object_request).await?;
			assert!(matches!(second, ControlFlow::Break(Output::Ids { .. })));
			let process_request = Request::ProcessParents {
				after: None,
				limit: 1,
				process: tg::process::Id::new(),
			};
			let third = client.read(process_request.clone()).await?;
			assert!(matches!(third, ControlFlow::Break(Output::Ids { .. })));
			client.read(process_request).await
		};
		let (response, ()) = futures::future::join(verify, provide).await;

		let response = response.unwrap();
		assert!(matches!(response, ControlFlow::Break(Output::Ids { .. })));
		assert_eq!(requests.load(Ordering::SeqCst), 2);
	}

	#[tokio::test]
	async fn object_child_pages_are_cached() {
		let requests = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = channel::<!>(2);
		let provide = serve(receiver, 2, {
			let requests = requests.clone();
			move |_| {
				let requests = requests.clone();
				async move {
					requests.fetch_add(1, Ordering::SeqCst);

					Ok(ControlFlow::Break(Output::Ids {
						ids: Vec::new(),
						next: None,
					}))
				}
			}
		});
		let verify = async move {
			let object = tg::object::Id::new(tg::object::Kind::Blob, &vec![0].into());
			let request = Request::ObjectChildren {
				after: None,
				limit: 1,
				object,
			};
			let first = client.read(request.clone()).await?;
			assert!(matches!(first, ControlFlow::Break(Output::Ids { .. })));
			client.read(request).await
		};
		let (response, ()) = futures::future::join(verify, provide).await;

		let response = response.unwrap();
		assert!(matches!(response, ControlFlow::Break(Output::Ids { .. })));
		assert_eq!(requests.load(Ordering::SeqCst), 1);
	}

	#[tokio::test]
	async fn retry_errors_cross_the_channel_as_control_flow() {
		let (client, receiver) = channel::<Retry>(1);
		let provide = serve(receiver, 1, |_| async {
			Ok(ControlFlow::Continue(Retry::Retry))
		});
		let verify = async move {
			let id = tg::Id::from(tg::user::Id::new());

			client.read(Request::Id { id }).await
		};
		let (response, ()) = futures::future::join(verify, provide).await;

		assert!(matches!(
			response.unwrap(),
			ControlFlow::Continue(Retry::Retry)
		));
	}
}
