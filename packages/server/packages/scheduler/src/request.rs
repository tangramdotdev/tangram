use {
	crate::Component,
	std::sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	tangram_client::prelude::*,
	tangram_server_core::{Server, Session},
	tangram_server_discovery as service,
	tangram_server_scheduler_core::{RequestArg, ResponseOutput},
};

pub(crate) type Request = service::Request<RequestArg>;

pub(crate) type Response = service::Response<ResponseOutput>;

pub(crate) type Sender = service::Sender<Kind>;

/// The scheduler kind of server.
pub(crate) struct Kind;

/// The handler that sends the accepted requests to the scheduling task through a bounded channel.
pub(crate) struct Handler {
	pub available: Arc<AtomicBool>,
	pub sender: tokio::sync::mpsc::Sender<Request>,
}

impl Component {
	pub(crate) async fn send_scheduler_request(
		&self,
		session: &Session,
		arg: RequestArg,
	) -> tg::Result<(tg::scheduler::Id, tg::Result<ResponseOutput>)> {
		// Send the request to one scheduler until it answers, and move to another scheduler only if it is unavailable.
		let server = &session.server;
		let config = &server.config.scheduler.request;
		let retry = config.retry.clone().into();
		service::retry(
			&self.schedulers,
			server,
			&retry,
			config.response_time_to_live,
			service::start(),
			|scheduler, id| {
				let arg = arg.clone();
				async move {
					self.send_scheduler_request_inner(server, &scheduler, &id, arg)
						.await
				}
			},
		)
		.await
	}

	pub(crate) async fn select_scheduler(
		&self,
		session: &Session,
	) -> tg::Result<tg::scheduler::Id> {
		let start = service::start();
		self.schedulers.select(&session.server, start, false).await
	}

	pub(crate) async fn send_scheduler_request_to(
		&self,
		session: &Session,
		scheduler: &tg::scheduler::Id,
		arg: RequestArg,
	) -> tg::Result<tg::Result<ResponseOutput>> {
		// Send the request to the scheduler until it answers and accepts the request.
		let server = &session.server;
		let config = &server.config.scheduler.request;
		let retry = config.retry.clone().into();
		service::retry_to(&retry, config.response_time_to_live, |id| {
			let arg = arg.clone();
			async move {
				self.send_scheduler_request_inner(server, scheduler, &id, arg)
					.await
			}
		})
		.await
	}

	/// Send the request to the scheduler until it answers, spending retries from a stream that the caller shares across schedulers, and return `None` if the scheduler is unavailable.
	pub(crate) async fn try_send_scheduler_request_to(
		&self,
		session: &Session,
		scheduler: &tg::scheduler::Id,
		arg: RequestArg,
		retries: &mut std::pin::Pin<&mut impl futures::Stream<Item = ()>>,
	) -> tg::Result<Option<tg::Result<ResponseOutput>>> {
		let server = &session.server;
		let config = &server.config.scheduler.request;
		service::try_retry_to(retries, config.response_time_to_live, |id| {
			let arg = arg.clone();
			async move {
				self.send_scheduler_request_inner(server, scheduler, &id, arg)
					.await
			}
		})
		.await
	}

	async fn send_scheduler_request_inner(
		&self,
		server: &Server,
		scheduler: &tg::scheduler::Id,
		id: &str,
		arg: RequestArg,
	) -> tg::Result<Option<tg::Result<ResponseOutput>>> {
		let config = &server.config.scheduler.request;
		let options = tangram_server_core::control::Options {
			retry: config.retry.clone().into(),
			timeout: config.timeout,
		};
		self.schedulers
			.send(
				server,
				scheduler,
				id,
				arg,
				options,
				config.response_time_to_live,
			)
			.await
	}
}

impl service::Kind for Kind {
	type Arg = RequestArg;

	type Id = tg::scheduler::Id;

	type Output = ResponseOutput;

	const NAME: &'static str = "scheduler";

	async fn available(server: &Server) -> tg::Result<Vec<Self::Id>> {
		let schedulers = server
			.index
			.get_schedulers()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the schedulers"))?;
		let schedulers = schedulers
			.into_iter()
			.map(|scheduler| scheduler.id)
			.collect();

		Ok(schedulers)
	}
}

impl service::Handler<Kind> for Handler {
	type Accepted = ();

	fn accept(&mut self, _request: &Request) -> Option<Self::Accepted> {
		self.available.load(Ordering::SeqCst).then_some(())
	}

	async fn handle(
		&mut self,
		request: Request,
		(): Self::Accepted,
		_sender: Sender,
	) -> tg::Result<()> {
		self.sender
			.send(request)
			.await
			.map_err(|_| tg::error!("the scheduling task stopped"))?;

		Ok(())
	}
}
