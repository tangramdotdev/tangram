use {
	crate::prelude::*,
	futures::{Stream, stream::BoxStream},
	std::ops::ControlFlow,
};

pub trait Sandbox: Clone + Unpin + Send + Sync + 'static {
	fn create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> impl Future<Output = tg::Result<tg::sandbox::create::Output>> + Send {
		let host = arg.host.clone();
		async move {
			self.try_create_sandbox(arg).await?.ok_or_else(|| {
				if let Some(host) = &host {
					tg::error!(%host, "no location accepts the sandbox's host")
				} else {
					tg::error!("no location accepts the sandbox's host")
				}
			})
		}
	}

	fn try_create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::sandbox::create::Output>>> + Send;

	fn get_sandbox(
		&self,
		id: &tg::sandbox::Id,
	) -> impl Future<Output = tg::Result<tg::sandbox::get::Output>> + Send {
		let arg = tg::sandbox::get::Arg::default();
		async move {
			self.try_get_sandbox(id, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the sandbox, or to prove permission to it")
			})
		}
	}

	fn try_get_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> impl Future<Output = tg::Result<Option<tg::sandbox::get::Output>>> + Send;

	fn try_get_sandbox_processes_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<
					Item = tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>,
				> + Send
				+ 'static,
			>,
		>,
	> + Send;

	/// Collect all pages, using the limit as the page size and the cursor as the starting point.
	fn list_all_sandboxes(
		&self,
		mut arg: tg::sandbox::list::Arg,
	) -> impl Future<Output = tg::Result<tg::sandbox::list::Output>> + Send {
		async move {
			let mut output = self.list_sandboxes(arg.clone()).await?;
			while let Some(cursor) = output.cursor.take() {
				arg.cursor = Some(cursor);
				let page = self.list_sandboxes(arg.clone()).await?;
				output.items.extend(page.items);
				output.cursor = page.cursor;
			}
			Ok(output)
		}
	}

	fn list_sandboxes(
		&self,
		arg: tg::sandbox::list::Arg,
	) -> impl Future<Output = tg::Result<tg::sandbox::list::Output>> + Send;

	fn destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> impl Future<Output = tg::Result<()>> + Send {
		async move {
			match self.try_destroy_sandbox(id, arg).await? {
				Some(_) => Ok(()),
				None => Err(tg::error!(
					"failed to find the sandbox, or to prove permission to it"
				)),
			}
		}
	}

	fn try_destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> + Send;

	fn try_stop_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::stop::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> + Send;

	fn try_start_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> impl Future<Output = tg::Result<Option<bool>>> + Send;

	fn try_get_sandbox_status_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>
				+ Send
				+ 'static,
			>,
		>,
	> + Send;

	fn wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Future<Output = tg::Result<Option<tg::sandbox::outcome::Data>>> + Send + 'static,
		>,
	> + Send {
		async move {
			self.try_wait_sandbox_future(id, arg).await?.ok_or_else(|| {
				tg::error!("failed to find the sandbox, or to prove permission to it")
			})
		}
	}

	fn try_wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Future<Output = tg::Result<Option<tg::sandbox::outcome::Data>>> + Send + 'static,
			>,
		>,
	> + Send;

	fn get_sandbox_control_stream(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> impl Future<
		Output = tg::Result<
			ControlFlow<
				(
					tg::sandbox::control::Header,
					impl Stream<
						Item = tg::Result<
							ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>,
						>,
					> + Send
					+ 'static,
				),
				tg::Error,
			>,
		>,
	> + Send;
}

impl tg::instance::Sandbox for tg::Client {
	async fn try_create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> tg::Result<Option<tg::sandbox::create::Output>> {
		self.session(&self.context).try_create_sandbox(arg).await
	}

	async fn try_get_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		self.session(&self.context).try_get_sandbox(id, arg).await
	}

	async fn try_get_sandbox_processes_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		self.session(&self.context)
			.try_get_sandbox_processes_stream(id, arg)
			.await
	}

	async fn list_sandboxes(
		&self,
		arg: tg::sandbox::list::Arg,
	) -> tg::Result<tg::sandbox::list::Output> {
		self.session(&self.context).list_sandboxes(arg).await
	}

	async fn try_destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> tg::Result<Option<bool>> {
		self.session(&self.context)
			.try_destroy_sandbox(id, arg)
			.await
	}

	async fn try_stop_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::stop::Arg,
	) -> tg::Result<Option<bool>> {
		self.session(&self.context).try_stop_sandbox(id, arg).await
	}

	async fn try_start_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> tg::Result<Option<bool>> {
		self.session(&self.context).try_start_sandbox(id, arg).await
	}

	async fn try_get_sandbox_status_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		self.session(&self.context)
			.try_get_sandbox_status_stream(id, arg)
			.await
	}

	async fn try_wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> tg::Result<
		Option<
			impl Future<Output = tg::Result<Option<tg::sandbox::outcome::Data>>> + Send + 'static,
		>,
	> {
		self.session(&self.context)
			.try_wait_sandbox_future(id, arg)
			.await
	}

	async fn get_sandbox_control_stream(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sandbox::control::Header,
				impl Stream<
					Item = tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>,
				> + Send
				+ 'static,
			),
			tg::Error,
		>,
	> {
		self.session(&self.context)
			.get_sandbox_control_stream(arg, stream)
			.await
	}
}
