use {
	crate::Component,
	std::sync::{
		Arc,
		atomic::{AtomicBool, Ordering},
	},
	tangram_client::prelude::*,
	tangram_server_core::{Server, Session},
	tangram_server_scheduler_core::{RequestArg, ResponseOutput},
	tangram_server_service::discovery,
};

pub(crate) type Request = discovery::Request<RequestArg>;

pub(crate) type Response = discovery::Response<ResponseOutput>;

pub(crate) type Sender = discovery::Sender<Kind>;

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
		// Send the request to one scheduler until it answers, keeping the placement pinned across a scheduler restart.
		let server = &session.server;
		let config = &server.config.scheduler.request;
		let retry = config.retry.clone().into();
		self.schedulers
			.retry(
				server,
				&mut tangram_futures::retry::Retries::new(retry),
				discovery::Target::Any(discovery::start()),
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
		let start = discovery::start();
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
		let mut retries = tangram_futures::retry::Retries::new(config.retry.clone().into());
		self.send_scheduler_request_with_retries(
			session,
			discovery::Target::One(scheduler.clone()),
			arg,
			&mut retries,
		)
		.await?
		.ok_or_else(|| tg::error!(%scheduler, "the scheduler is unavailable"))
	}

	/// Send a request to a scheduler until it answers, and return `None` if the target is a candidate that refused the request.
	pub(crate) async fn send_scheduler_request_with_retries(
		&self,
		session: &Session,
		target: discovery::Target<tg::scheduler::Id, Option<tg::Result<ResponseOutput>>>,
		arg: RequestArg,
		retries: &mut tangram_futures::retry::Retries,
	) -> tg::Result<Option<tg::Result<ResponseOutput>>> {
		let (_, output) = self
			.schedulers
			.retry(&session.server, retries, target, |scheduler, id| {
				let arg = arg.clone();
				async move {
					let delivery = self
						.send_scheduler_request_inner(&session.server, &scheduler, &id, arg)
						.await?;
					Ok(delivery.map(Some))
				}
			})
			.await?;
		Ok(output)
	}

	async fn send_scheduler_request_inner(
		&self,
		server: &Server,
		scheduler: &tg::scheduler::Id,
		id: &str,
		arg: RequestArg,
	) -> tg::Result<discovery::Delivery<tg::Result<ResponseOutput>>> {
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

impl discovery::Kind for Kind {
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

impl discovery::Handler<Kind> for Handler {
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
