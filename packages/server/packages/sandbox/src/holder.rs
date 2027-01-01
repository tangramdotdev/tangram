use {
	crate::{Component, control::ClientMessage},
	futures::{FutureExt as _, future::BoxFuture, stream::BoxStream},
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tangram_server_core::{Server, Session},
};

/// The record of a sandbox in the index.
pub(crate) type Indexed = tangram_index::sandbox::Sandbox;

pub(crate) type Arg<'a> = tangram_server_core::sandbox::HolderArg<'a>;

pub(crate) type Output = tangram_server_core::sandbox::HolderOutput;

/// The sandbox whose holder a request is sent to.
struct Item<'a> {
	component: &'a Component,
	get: bool,
	id: &'a tg::sandbox::Id,
	processes: bool,
	session: &'a Session,
}

impl Component {
	/// Send a request to the holder of a sandbox's boot while reading the sandbox from the index, and return the holder's response or the index's answer, whichever is decisive first. Return `None` if the wakeups end.
	pub(crate) async fn request_sandbox_holder(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: Arg<'_>,
		index_required: impl Fn(&tg::sandbox::control::ClientResponseOutput) -> bool + Send,
	) -> tg::Result<Option<Output>> {
		self.request_sandbox_holder_with_miss(session, id, arg, index_required, None)
			.await
	}
	pub(crate) async fn request_sandbox_holder_with_miss(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: Arg<'_>,
		index_required: impl Fn(&tg::sandbox::control::ClientResponseOutput) -> bool + Send,
		miss: Option<tokio::sync::oneshot::Sender<()>>,
	) -> tg::Result<Option<Output>> {
		let get = matches!(arg.request, tg::sandbox::control::ServerRequestArg::Get(_));
		let processes = matches!(
			arg.request,
			tg::sandbox::control::ServerRequestArg::GetProcesses(_)
		);
		let item = Item {
			component: self,
			get,
			id,
			processes,
			session,
		};
		let checkpoint = |name: String| {
			async move {
				tangram_server_core::checkpoint!(session.server, &name, sandbox = %id).await;
			}
			.boxed()
		};
		tangram_server_holder::request(&item, miss, arg, checkpoint, index_required).await
	}

	/// Serve the requests to the holder of a sandbox's boot by passing each message to the holder, which answers a request or responds that it does not hold the sandbox's boot.
	pub(crate) async fn serve_sandbox_holder<F>(
		&self,
		_server: &Server,
		id: &tg::sandbox::Id,
		holder: tangram_server_core::sandbox::Holder,
		mut handle: F,
	) -> tg::Result<Task<tg::Result<()>>>
	where
		F: FnMut(tg::sandbox::control::ServerMessage) -> BoxFuture<'static, tg::Result<()>>
			+ Send
			+ 'static,
	{
		let registration = self.0.holders.serve(id, holder).await?;
		let task = Task::spawn(move |_| async move {
			while let Some((message, responder)) = registration.next().await {
				let tg::sandbox::control::ServerMessage::Request(request) = &message.0 else {
					continue;
				};
				if holder == tangram_server_core::sandbox::Holder::Scheduler
					&& matches!(&request.arg,tg::sandbox::control::ServerRequestArg::SpawnProcess(arg) if arg.boot.is_some())
				{
					continue;
				}
				if registration.insert(request.id.clone(), responder) {
					handle(std::sync::Arc::unwrap_or_clone(message).0).await?;
				}
			}
			Ok::<_, tg::Error>(())
		});
		Ok(task)
	}

	/// Publish a holder's acknowledgement of a request to the server that sent the request.
	pub(crate) async fn publish_sandbox_holder_ack(
		&self,
		_server: &Server,
		id: &tg::sandbox::Id,
		holder: tangram_server_core::sandbox::Holder,
		ack: tg::sandbox::control::ClientAck,
	) -> tg::Result<()> {
		self.0.holders.ack(id, holder, &ack.id);
		Ok(())
	}

	/// Publish a holder's response to a request to the server that sent the request.
	pub(crate) async fn publish_sandbox_holder_response(
		&self,
		server: &Server,
		id: &tg::sandbox::Id,
		holder: tangram_server_core::sandbox::Holder,
		response: tg::sandbox::control::ClientResponse,
	) -> tg::Result<bool> {
		let kind = match (response.retry, response.output.as_ref()) {
			(Some(tg::control::Retry::NotHolder), _) => "not_holder",
			(Some(tg::control::Retry::NotReady), _) => "not_ready",
			(None, Some(tg::sandbox::control::ClientResponseOutput::Destroy(_))) => "destroy",
			(None, Some(tg::sandbox::control::ClientResponseOutput::Get(_))) => "get",
			(None, Some(tg::sandbox::control::ClientResponseOutput::GetProcesses(_))) => {
				"get_processes"
			},
			(None, Some(tg::sandbox::control::ClientResponseOutput::SpawnProcess(_))) => {
				"spawn_process"
			},
			(None, Some(tg::sandbox::control::ClientResponseOutput::Start(_))) => "start",
			(None, Some(tg::sandbox::control::ClientResponseOutput::Stop(_))) => "stop",
			(None, None) => "error",
		};
		tangram_server_core::checkpoint!(
			server,
			"sandbox.control.response.publish",
			kind = %kind,
			sandbox = %id,
		)
		.await;
		let request = response.id.clone();
		// The index can win a read while the runner is answering. No one
		// will re-register that read, so retire its response in either case.
		let read = matches!(
			&response.output,
			Some(
				tg::sandbox::control::ClientResponseOutput::Get(_)
					| tg::sandbox::control::ClientResponseOutput::GetProcesses(_)
			)
		);
		let response = (response.retry != Some(tg::control::Retry::NotHolder)).then_some(
			ClientMessage(tg::sandbox::control::ClientMessage::Response(response)),
		);
		let delivered = self
			.0
			.holders
			.deliver(
				id,
				holder,
				&request,
				response,
				!read && holder == tangram_server_core::sandbox::Holder::Runner,
			)
			.await
			|| read;

		Ok(delivered)
	}
}

impl tangram_server_holder::Item for Item<'_> {
	type Indexed = Indexed;

	type Response = tg::sandbox::control::ClientResponseOutput;

	type Request = tg::sandbox::control::ServerRequestArg;

	fn index(&self, exhaustive: bool) -> BoxFuture<'_, tg::Result<Option<Self::Indexed>>> {
		async move {
			let mut indexed = self.reindex(exhaustive).await?;

			// Confirm that the sandbox is still stopped before changing it, because a start may not be indexed yet.
			let stopped = indexed
				.as_ref()
				.and_then(|sandbox| sandbox.data.as_ref())
				.is_some_and(|data| data.data.status.is_stopped());
			if stopped && !self.get {
				self.session.wait_for_priority_index_writes().await?;
				indexed = self.reindex(exhaustive).await?;
			}

			Ok(indexed)
		}
		.boxed()
	}

	fn reindex(&self, exhaustive: bool) -> BoxFuture<'_, tg::Result<Option<Self::Indexed>>> {
		async move {
			// A request for a sandbox's processes requires a record that has them.
			let indexed = self
				.component
				.try_get_sandbox_from_index_with_exhaustive(self.session, self.id, exhaustive)
				.await?;
			Ok(indexed.filter(|sandbox| !self.processes || sandbox.set.processes))
		}
		.boxed()
	}

	fn send(
		&self,
		request: Self::Request,
		id: String,
		options: tangram_server_core::control::Options,
		resend: BoxStream<'static, ()>,
	) -> BoxFuture<'_, tg::Result<Self::Response>> {
		let destroy = matches!(request, tg::sandbox::control::ServerRequestArg::Destroy(_));
		let get = matches!(request, tg::sandbox::control::ServerRequestArg::Get(_));
		async move {
			if destroy {
				tangram_server_core::checkpoint!(self.session.server, "sandbox.destroy.control", sandbox = %self.id)
					.await;
			}
			let output = async {
				self.component
					.send_sandbox_control_request(self.session, self.id, id, request, options, Some(resend))
					.boxed()
					.await?
					.await?
			}
			.await;
			if get {
				tangram_server_core::checkpoint!(self.session.server, "sandbox.get.control", sandbox = %self.id)
					.await;
			}
			output
		}
		.boxed()
	}

	/// A request for a sandbox's processes is answered by a record that has them, a sandbox that is stopped or destroyed or that is being destroyed while it is stopped is final, a sandbox in a remote is answered by the index and is complete when it is final or starting, and the scheduler answers for a starting sandbox.
	fn state(&self, indexed: Option<&Self::Indexed>) -> tangram_server_holder::State {
		let Some(sandbox) = indexed else {
			return tangram_server_holder::State::Missing;
		};
		let remote = sandbox
			.location
			.as_ref()
			.is_some_and(tg::Location::is_remote);
		let data = sandbox.data.as_ref().map(|data| &data.data);
		match data {
			_ if self.processes => tangram_server_holder::State::Final,
			Some(data)
				if data.status.is_stopped_or_destroyed()
					|| is_destroying_stopped(data)
					|| (remote && data.status.is_starting()) =>
			{
				tangram_server_holder::State::Final
			},
			_ if remote => tangram_server_holder::State::Remote,
			Some(data) if data.status.is_starting() => tangram_server_holder::State::Starting,
			Some(_) => tangram_server_holder::State::Held,
			None => tangram_server_holder::State::Missing,
		}
	}
}

/// Whether a sandbox is being destroyed while it is stopped, in which case the index holds it and the runner that has its directory removes the directory.
pub(crate) fn is_destroying_stopped(data: &tg::sandbox::Data) -> bool {
	data.status.is_destroying() && data.stopped_at.is_some()
}
