use {
	crate::{Stdio, server::Server},
	futures::{
		Stream, StreamExt as _, future,
		stream::{self},
	},
	std::{
		pin::Pin,
		sync::Arc,
		task::{Context, Poll},
	},
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tokio::io::{AsyncRead, ReadBuf},
	tokio_util::io::ReaderStream,
};

enum Reader {
	Null(tokio::io::Empty),
	Pty(Arc<crate::pty::Pty>),
	Stderr(tokio::sync::OwnedMutexGuard<tokio::process::ChildStderr>),
	Stdout(tokio::sync::OwnedMutexGuard<tokio::process::ChildStdout>),
}

impl Server {
	pub async fn read_stdio(
		&self,
		index: u64,
		arg: crate::client::stdio::Arg,
	) -> tg::Result<impl Stream<Item = tg::Result<crate::stdio::read::Event>> + Send + 'static>
	{
		if arg.streams.is_empty() {
			return Err(tg::error!("expected at least one stdio stream"));
		}
		let mut streams = Vec::new();
		for stream in arg.streams {
			if matches!(
				stream,
				tg::process::stdio::Stream::Stdout | tg::process::stdio::Stream::Stderr
			) && !streams.contains(&stream)
			{
				streams.push(stream);
			}
		}
		if streams.is_empty() {
			return Err(tg::error!("expected stdout or stderr for a stdio read"));
		}

		let process = self
			.processes
			.get(&index)
			.ok_or_else(|| tg::error!(process = %index, "not found"))?;
		let stdout_mode = process.command.stdout;
		let stderr_mode = process.command.stderr;
		let stdout = process.stdout.clone();
		let stderr = process.stderr.clone();
		let pty = process.pty.clone();
		drop(process);

		let streams = if streams.contains(&tg::process::stdio::Stream::Stdout)
			&& streams.contains(&tg::process::stdio::Stream::Stderr)
			&& matches!(stdout_mode, Stdio::Tty)
			&& matches!(stderr_mode, Stdio::Tty)
		{
			vec![tg::process::stdio::Stream::Stdout]
		} else {
			streams
		};

		let mut outputs = Vec::with_capacity(streams.len());
		for stream_ in streams {
			let reader = match stream_ {
				tg::process::stdio::Stream::Stdout => match stdout_mode {
					Stdio::Null => Reader::Null(tokio::io::empty()),
					Stdio::Pipe if stdout.is_none() => Reader::Null(tokio::io::empty()),
					Stdio::Pipe => Reader::Stdout(
						stdout
							.clone()
							.ok_or_else(|| tg::error!(process = %index, "stdout is not available"))?
							.lock_owned()
							.await,
					),
					Stdio::Tty if pty.is_none() => Reader::Null(tokio::io::empty()),
					Stdio::Tty => {
						Reader::Pty(pty.clone().ok_or_else(
							|| tg::error!(process = %index, "stdout is not available"),
						)?)
					},
				},
				tg::process::stdio::Stream::Stderr => match stderr_mode {
					Stdio::Null => Reader::Null(tokio::io::empty()),
					Stdio::Pipe if stderr.is_none() => Reader::Null(tokio::io::empty()),
					Stdio::Pipe => Reader::Stderr(
						stderr
							.clone()
							.ok_or_else(|| tg::error!(process = %index, "stderr is not available"))?
							.lock_owned()
							.await,
					),
					Stdio::Tty if pty.is_none() => Reader::Null(tokio::io::empty()),
					Stdio::Tty => {
						Reader::Pty(pty.clone().ok_or_else(
							|| tg::error!(process = %index, "stderr is not available"),
						)?)
					},
				},
				tg::process::stdio::Stream::Stdin => unreachable!(),
			};
			let server = self.clone();
			let cleanup = stream::once(async move {
				if let Some(mut process) = server.processes.get_mut(&index) {
					match stream_ {
						tg::process::stdio::Stream::Stdout => {
							process.stdout.take();
						},
						tg::process::stdio::Stream::Stderr => {
							process.stderr.take();
						},
						tg::process::stdio::Stream::Stdin => unreachable!(),
					}
					if matches!(
						(stream_, stdout_mode, stderr_mode),
						(tg::process::stdio::Stream::Stdout, Stdio::Tty, _)
							| (tg::process::stdio::Stream::Stderr, _, Stdio::Tty)
					) {
						process.pty.take();
					}
				}
				None
			})
			.filter_map(future::ready);
			let stream =
				ReaderStream::new(reader).map(move |result: std::io::Result<bytes::Bytes>| {
					result
						.map(|bytes| {
							crate::stdio::read::Event::Chunk(crate::stdio::Chunk {
								bytes,
								stream: stream_,
							})
						})
						.map_err(|error| tg::error!(!error, "failed to read process stdio"))
				});
			outputs.push(stream.chain(cleanup).boxed());
		}

		let stream = stream::select_all(outputs);

		// End the current reads without closing the process pipes, leaving subsequent bytes in the kernel.
		#[cfg(target_os = "linux")]
		let stream = {
			let mut detach = self.detach.subscribe();
			stream.take_until(async move {
				detach.wait_for(Option::is_some).await.ok();
			})
		};
		let stream = stream.chain(stream::once(future::ok(crate::stdio::read::Event::End)));

		Ok(stream)
	}

	pub(crate) async fn handle_read_stdio_request(
		&self,
		request: http::Request<BoxBody>,
		index: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let index: u64 = index
			.parse()
			.map_err(|error| tg::error!(!error, "failed to parse the process index"))?;
		let (arg, _) = request
			.arg::<crate::client::stdio::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let stream = self
			.read_stdio(index, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to handle stdio"))?;
		let stream = stream.map(
			|result: tg::Result<crate::stdio::read::Event>| match result {
				Ok(event) => event.try_into(),
				Err(error) => error.try_into(),
			},
		);
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::TEXT_EVENT_STREAM.to_string(),
			)
			.body(BoxBody::with_sse_stream(stream))
			.unwrap();
		Ok(response)
	}
}

impl AsyncRead for Reader {
	fn poll_read(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		match self.get_mut() {
			Self::Null(reader) => Pin::new(reader).poll_read(cx, buf),
			Self::Pty(pty) => {
				let mut pty = pty.as_ref();
				match Pin::new(&mut pty).poll_read(cx, buf) {
					Poll::Ready(Err(error)) if error.raw_os_error() == Some(libc::EIO) => {
						Poll::Ready(Ok(()))
					},
					poll => poll,
				}
			},
			Self::Stderr(stderr) => Pin::new(&mut **stderr).poll_read(cx, buf),
			Self::Stdout(stdout) => Pin::new(&mut **stdout).poll_read(cx, buf),
		}
	}
}
