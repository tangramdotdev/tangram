use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _, TryStreamExt as _,
		future::{self, BoxFuture},
		stream::{self, BoxStream, FuturesUnordered},
	},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::{
		stream::Ext as _,
		task::{Stopper, Task},
	},
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_server_core::{Session, location::combine_attempts},
	tg::process::stdio::write::{Data, Output},
	tokio::sync::oneshot,
	tokio_stream::wrappers::ReceiverStream,
};

mod log;
mod relay;
#[cfg(test)]
mod tests;

type InputStream = BoxStream<'static, tg::Result<Data>>;
type OutputStream = BoxStream<'static, tg::Result<ControlFlow<Output, tg::Error>>>;
type Attempt<T> = tg::Result<ControlFlow<Option<T>, tg::Error>>;

struct PendingWrite {
	output: OutputStream,
	sender: oneshot::Sender<InputStream>,
}

struct WriteProcessStdioWithControlArg<'a> {
	control_sender: Option<tangram_server_process_core::control::local::Local>,
	data: tg::process::Data,
	input: InputStream,
	open: Option<String>,
	stopper: Option<Stopper>,
	streams: &'a [tg::process::stdio::Stream],
}

struct WriteProcessStdioLocalTaskArg<'a> {
	control_sender: Option<&'a tangram_server_process_core::control::local::Local>,
	data: &'a tg::process::Data,
	input: InputStream,
	open: Option<String>,
	sender: &'a tokio::sync::mpsc::Sender<tg::Result<Output>>,
	streams: &'a [tg::process::stdio::Stream],
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Destination {
	Null,
	Pipe,
}

impl Component {
	pub async fn try_write_process_stdio(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		mut arg: tg::process::stdio::write::stream::Arg,
		input: InputStream,
	) -> Attempt<OutputStream> {
		// Resolve the process, claiming the attach's open for the write.
		let mut process = process.clone();
		let Some(output) = self
			.try_resolve_process(session, &mut process, &mut arg.location, &arg.streams)
			.await?
		else {
			return Ok(ControlFlow::Break(None));
		};
		let open = output.open;
		let id = process.clone().right();
		let process = &process;
		Self::validate_process_stdio_write_streams(&arg.streams)?;
		let stdin = arg.streams.contains(&tg::process::stdio::Stream::Stdin);

		// Write through this server's runner if it holds the process.
		let control = match &id {
			Some(id) if stdin => {
				self.try_get_process_control_runner(
					session,
					id,
					arg.location.as_ref(),
					tg::authorization::permission::process::Set::PARENT,
				)
				.await
			},
			_ => Ok(None),
		};
		let runner = match control {
			Ok(Some(control)) => {
				let stream = self.write_process_stdio_runner(session, &arg, control, input);
				return Ok(ControlFlow::Break(Some(stream)));
			},
			Ok(None) => Ok(ControlFlow::Break(None)),
			Err(error) => Err(error),
		};

		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;
		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Stream immediately to an explicitly selected region or remote.
		if arg.location.is_some() && !current {
			match (&locations.local, locations.remotes.as_slice()) {
				(Some(local), []) if let [region] = local.regions.as_slice() => {
					return self
						.try_write_process_stdio_region(session, process, &arg, input, region)
						.await;
				},
				(None, [remote]) => {
					return self
						.try_write_process_stdio_remote(session, process, &arg, input, remote)
						.await;
				},
				_ => (),
			}
		}

		// Try the local write without a search.
		let local = match &id {
			Some(id) if current => {
				self.try_write_process_stdio_local(session, id, &arg, open.clone(), false)
					.await
			},
			_ => Ok(None),
		};
		let local = match local {
			Ok(Some(write)) => return Ok(ControlFlow::Break(Some(write.start(input)))),
			Ok(None) => Ok(()),
			Err(error) => Err(error),
		};

		// Search locally while trying the regions and then the remotes.
		let local = async {
			let (true, Some(id)) = (current, &id) else {
				return Ok(ControlFlow::Break(None));
			};
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			let write = self
				.try_write_process_stdio_local(session, id, &arg, open, true)
				.await?;
			Ok(ControlFlow::Break(write))
		};
		let regions_and_remotes = async {
			let regions = match &locations.local {
				Some(local) => {
					self.try_write_process_stdio_regions(session, process, &arg, &local.regions)
						.await
				},
				None => Ok(ControlFlow::Break(None)),
			};
			if matches!(regions, Ok(ControlFlow::Break(Some(_)))) {
				return regions;
			}
			let remotes = self
				.try_write_process_stdio_remotes(session, process, &arg, &locations.remotes)
				.await;
			combine_attempts(regions, remotes)
		};
		let result = first_write([local.boxed(), regions_and_remotes.boxed()]).await;
		let result = combine_attempts(runner, result)?;

		Ok(result.map_break(|write| write.map(|write| write.start(input))))
	}

	fn write_process_stdio_runner(
		&self,
		session: &Session,
		arg: &tg::process::stdio::write::stream::Arg,
		control: crate::runner::Control,
		input: InputStream,
	) -> OutputStream {
		let write_arg = WriteProcessStdioWithControlArg {
			control_sender: Some(control.control_sender),
			data: control.data,
			input,
			open: None,
			stopper: session.context.stopper.clone(),
			streams: &arg.streams,
		};

		self.write_process_stdio_with_control(session, write_arg)
	}

	async fn try_write_process_stdio_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: &tg::process::stdio::write::stream::Arg,
		open: Option<String>,
		exhaustive: bool,
	) -> tg::Result<Option<PendingWrite>> {
		let (sender, input) = pending_input();
		let streams = &arg.streams;
		if let Some(relay) = arg.id.as_deref() {
			let output =
				self.write_process_stdio_relay_local(session, id, relay, streams, input)?;
			return Ok(output.map(|output| PendingWrite { output, sender }));
		}
		if !streams.contains(&tg::process::stdio::Stream::Stdin) {
			let output = self
				.try_write_process_stdio_log_local(session, id, streams, input, exhaustive)
				.await?;
			return Ok(output.map(|output| PendingWrite { output, sender }));
		}

		let Some(tg::process::get::Output { data, location, .. }) = self
			.try_get_process_local(
				session,
				id,
				tangram_server_core::control::id(),
				false,
				false,
				None,
				exhaustive,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the process"))?
		else {
			return Ok(None);
		};
		if location.as_ref().is_some_and(tg::Location::is_remote)
			&& get_stdin_destination(&data)? == Destination::Pipe
		{
			return Ok(None);
		}

		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Parent,
		);
		let resource = id.clone();
		let authorized = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.await?;
		if !authorized.permissions.contains(permission) {
			if !exhaustive {
				return Ok(None);
			}
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		let arg = WriteProcessStdioWithControlArg {
			control_sender: None,
			data,
			input,
			open,
			stopper: session.context.stopper.clone(),
			streams,
		};
		let output = self.write_process_stdio_with_control(session, arg);
		Ok(Some(PendingWrite { output, sender }))
	}

	fn write_process_stdio_with_control(
		&self,
		session: &Session,
		arg: WriteProcessStdioWithControlArg<'_>,
	) -> OutputStream {
		let WriteProcessStdioWithControlArg {
			control_sender,
			data,
			input,
			open,
			stopper,
			streams,
		} = arg;
		let (sender, receiver) = tokio::sync::mpsc::channel(1);
		let task = Task::spawn({
			let component = self.clone();
			let session = session.clone();

			let streams = streams.to_owned();
			move |_| async move {
				let arg = WriteProcessStdioLocalTaskArg {
					control_sender: control_sender.as_ref(),
					data: &data,
					input,
					open,
					sender: &sender,
					streams: &streams,
				};
				let mut future = component
					.write_process_stdio_local_task(&session, arg)
					.boxed();
				let result = match stopper {
					Some(stopper) => {
						tokio::select! {
							result = &mut future => result,
							() = stopper.wait() => Ok(()),
						}
					},
					None => future.await,
				};
				if let Err(error) = result {
					sender.send(Err(error)).await.ok();
				}

				Ok::<_, tg::Error>(())
			}
		});
		ReceiverStream::new(receiver)
			.attach(task)
			.map_ok(ControlFlow::Break)
			.boxed()
	}

	fn validate_process_stdio_write_streams(
		streams: &[tg::process::stdio::Stream],
	) -> tg::Result<()> {
		let stdin = streams.contains(&tg::process::stdio::Stream::Stdin);
		let output = streams
			.iter()
			.any(|stream| !matches!(stream, tg::process::stdio::Stream::Stdin));
		match (stdin, output) {
			(true, false) | (false, true) => Ok(()),
			(false, false) => Err(tg::error!("expected at least one stdio stream")),
			(true, true) => Err(tg::error!(
				"cannot write stdin and stdout or stderr in a single request"
			)),
		}
	}

	async fn write_process_stdio_local_task(
		&self,
		session: &Session,
		arg: WriteProcessStdioLocalTaskArg<'_>,
	) -> tg::Result<()> {
		let WriteProcessStdioLocalTaskArg {
			control_sender,
			data,
			mut input,
			open,
			sender,
			streams,
		} = arg;
		let id = &data.id;
		let destination = get_stdin_destination(data)?;
		let wait = if data.status.is_finished() {
			future::ok(()).boxed()
		} else {
			self.create_wait_process_finished_future_local(session, id)
				.await?
		}
		.shared();

		// Relay stdin to a runner on another server, unless the process has already finished.
		if destination == Destination::Pipe
			&& control_sender.is_none()
			&& wait.clone().now_or_never().is_none()
		{
			let start = data
				.status
				.is_queued()
				.then(|| self.create_wait_process_start_future(session, id));
			let arg = relay::WriteProcessStdioRelayTaskArg {
				id,
				input,
				open,
				sender,
				start,
				streams,
				wait,
			};
			return self
				.write_process_stdio_relay_task(session, arg)
				.boxed()
				.await;
		}

		// Write each chunk, then report the position through which it was written.
		while let Some(data) = input.try_next().await? {
			validate_write(&data, streams)?;
			tangram_server_core::checkpoint!(session.server, "process.stdio.write.request", close = %matches!(&data, Data::End(_)), stream = %tg::process::stdio::Stream::Stdin).await;
			let output = self
				.write_process_stdio_data(session, data, destination, wait.clone(), control_sender)
				.await?;
			sender
				.send(Ok(output))
				.await
				.map_err(|_| tg::error!("the stdio write output closed"))?;
			if output.closed {
				return Ok(());
			}
		}

		Ok(())
	}

	async fn write_process_stdio_data(
		&self,
		session: &Session,
		data: Data,
		destination: Destination,
		wait: future::Shared<BoxFuture<'static, tg::Result<()>>>,
		control_sender: Option<&tangram_server_process_core::control::local::Local>,
	) -> tg::Result<Output> {
		let (start, end) = match &data {
			Data::Chunk(chunk) => (
				chunk.stream_position,
				chunk.stream_position + chunk.bytes.len() as u64,
			),
			Data::End(end) => {
				let position = end
					.stream_positions
					.get(&tg::process::stdio::Stream::Stdin)
					.copied()
					.unwrap_or_default();
				(position, position)
			},
		};
		let closed = Output {
			closed: true,
			position: start,
		};
		if destination == Destination::Null {
			let output = Output {
				closed: matches!(data, Data::End(_)),
				position: end,
			};
			return Ok(output);
		}
		if let Some(result) = wait.clone().now_or_never() {
			result?;
			return Ok(closed);
		}
		let Some(control_sender) = control_sender else {
			return Ok(closed);
		};
		let response = match control_sender.write(data).await {
			Ok(response) => response,
			Err(error) => future::err(error).boxed(),
		};
		let timeout = session.server.config.process.stdio.retire_timeout;
		let output = Self::finish_write_process_stdio(response, wait, start, timeout).await?;

		Ok(output)
	}

	async fn finish_write_process_stdio(
		response: BoxFuture<'static, tg::Result<Output>>,
		wait: future::Shared<BoxFuture<'static, tg::Result<()>>>,
		start: u64,
		timeout: Duration,
	) -> tg::Result<Output> {
		let closed = Output {
			closed: true,
			position: start,
		};
		let response = tokio::select! {
			biased;
			response = response => response,
			result = wait.clone() => {
				result?;
				return Ok(closed);
			},
		};
		match response {
			Ok(output) => Ok(output),
			Err(error) => {
				// The local handler can retire between enqueueing a write and delivering its response.
				if let Ok(result) = tokio::time::timeout(timeout, wait).await {
					result?;
					return Ok(closed);
				}
				Err(error)
			},
		}
	}

	async fn try_write_process_stdio_regions(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: &tg::process::stdio::write::stream::Arg,
		regions: &[String],
	) -> Attempt<PendingWrite> {
		first_write(regions.iter().map(|region| async move {
			let (sender, input) = pending_input();
			let result = self
				.try_write_process_stdio_region(session, process, arg, input, region)
				.await?;
			Ok(result.map_break(|output| output.map(|output| PendingWrite { output, sender })))
		}))
		.await
	}

	async fn try_write_process_stdio_region(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: &tg::process::stdio::write::stream::Arg,
		input: InputStream,
		region: &str,
	) -> Attempt<OutputStream> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::process::stdio::write::stream::Arg {
			id: arg.id.clone(),
			location: Some(location.into()),
			streams: arg.streams.clone(),
		};
		let output = client
			.try_write_process_stdio(process, arg, input)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to write stdio"))?
			.map_break(|output| output.map(futures::StreamExt::boxed))
			.map_continue(|error| tg::error!(!error, region = %region, "failed to write stdio"));

		Ok(output)
	}

	async fn try_write_process_stdio_remotes(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: &tg::process::stdio::write::stream::Arg,
		remotes: &[tangram_server_core::location::Remote],
	) -> Attempt<PendingWrite> {
		first_write(remotes.iter().map(|remote| async move {
			let (sender, input) = pending_input();
			let result = self
				.try_write_process_stdio_remote(session, process, arg, input, remote)
				.await?;
			Ok(result.map_break(|output| output.map(|output| PendingWrite { output, sender })))
		}))
		.await
	}

	async fn try_write_process_stdio_remote(
		&self,
		session: &Session,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: &tg::process::stdio::write::stream::Arg,
		input: InputStream,
		remote: &tangram_server_core::location::Remote,
	) -> Attempt<OutputStream> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let arg = tg::process::stdio::write::stream::Arg {
			id: arg.id.clone(),
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			streams: arg.streams.clone(),
		};
		let output = client
			.try_write_process_stdio(process, arg, input)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote.name, "failed to write stdio"))?
			.map_break(|output| output.map(futures::StreamExt::boxed))
			.map_continue(
				|error| tg::error!(!error, remote = %remote.name, "failed to write stdio"),
			);

		Ok(output)
	}

	pub(crate) async fn try_write_process_stdio_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		process: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let content_type = request
			.parse_header::<mime::Mime, _>(http::header::CONTENT_TYPE)
			.transpose()
			.map_err(|error| {
				tg::error!(argument, !error, "failed to parse the content type header")
			})?;
		let tangram_content_type = tg::process::stdio::TANGRAM_CONTENT_TYPE;
		let output_encoding =
			tangram_http::frame::Encoding::from_accept(accept.as_ref(), tangram_content_type)
				.map_err(|error| tg::error!(argument, !error, "invalid accept type"))?;
		let input_encoding = tangram_http::frame::Encoding::from_content_type(
			content_type
				.as_ref()
				.ok_or_else(|| tg::error!(argument, "missing the content type"))?,
			tangram_content_type,
		)
		.map_err(|error| tg::error!(argument, !error, "invalid content type"))?;
		let process = process
			.parse::<tg::Either<tg::Nonce, tg::process::Id>>()
			.map_err(|_| tg::error!(argument, "failed to parse the process"))?;
		let (arg, request) = request
			.arg_with_tangram::<tg::process::stdio::write::stream::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let max_frame_size = session.server.config.sync.max_frame_size;
		let input = input_encoding.decode(request, max_frame_size);
		let output = match self
			.try_write_process_stdio(session, &process, arg, input)
			.await?
		{
			ControlFlow::Break(Some(output)) => output,
			ControlFlow::Break(None) => {
				return Ok(http::Response::builder()
					.not_found()
					.empty()
					.unwrap()
					.boxed_body());
			},
			ControlFlow::Continue(error) => {
				return Err(tg::error!(unavailable, !error, "failed to write stdio"));
			},
		};
		tangram_server_core::checkpoint!(session.server, "process.stdio.write.response", process = %process).await;
		let content_type = output_encoding.content_type(tangram_content_type);
		let body = output_encoding.encode(
			tangram_server_core::http::until_closed(output),
			max_frame_size,
		);
		let response = http::Response::builder()
			.header(http::header::CONTENT_TYPE, content_type.to_string())
			.body(body)
			.unwrap();

		Ok(response)
	}
}

impl PendingWrite {
	fn start(self, input: InputStream) -> OutputStream {
		// A closed writer can already have a final response waiting.
		self.sender.send(input).ok();
		self.output
	}
}

/// Give each candidate a request body that waits for the selected writer's input.
fn pending_input() -> (oneshot::Sender<InputStream>, InputStream) {
	let (sender, receiver) = oneshot::channel::<InputStream>();
	let input = stream::once(receiver)
		.filter_map(|result| future::ready(result.ok()))
		.flatten()
		.boxed();
	(sender, input)
}

/// Keep a failure for the caller only if no destination accepts the write.
async fn first_write(
	attempts: impl IntoIterator<Item = impl Future<Output = Attempt<PendingWrite>>>,
) -> Attempt<PendingWrite> {
	let mut futures = attempts.into_iter().collect::<FuturesUnordered<_>>();
	let mut result = Ok(ControlFlow::Break(None));
	while let Some(next) = futures.next().await {
		result = combine_attempts(result, next);
		if matches!(result, Ok(ControlFlow::Break(Some(_)))) {
			break;
		}
	}
	result
}

fn get_stdin_destination(data: &tg::process::Data) -> tg::Result<Destination> {
	match &data.stdin {
		tg::process::Stdio::Null => Ok(Destination::Null),
		tg::process::Stdio::Pipe | tg::process::Stdio::Tty => Ok(Destination::Pipe),
		tg::process::Stdio::Blob(_) | tg::process::Stdio::Inherit | tg::process::Stdio::Log => {
			Err(tg::error!("invalid stdio"))
		},
	}
}

fn validate_write(data: &Data, streams: &[tg::process::stdio::Stream]) -> tg::Result<()> {
	match data {
		Data::Chunk(chunk) => {
			if chunk.bytes.is_empty()
				|| chunk.bytes.len() > tg::process::stdio::MAX_CHUNK_SIZE
				|| !streams.contains(&chunk.stream)
			{
				return Err(tg::error!("invalid process stdio chunk"));
			}
		},
		Data::End(end) => {
			if end.stream_positions.len() != streams.len()
				|| !streams
					.iter()
					.all(|stream| end.stream_positions.contains_key(stream))
				|| end
					.stream_positions
					.get(&tg::process::stdio::Stream::Stdin)
					.copied()
					!= Some(end.combined_position)
			{
				return Err(tg::error!("invalid process stdio end positions"));
			}
		},
	}
	Ok(())
}
