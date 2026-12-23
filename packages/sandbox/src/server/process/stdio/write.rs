use {
	crate::{Stdio, server::Server},
	futures::{
		Stream, StreamExt as _, TryStreamExt as _, future,
		stream::{self},
	},
	std::{
		pin::Pin,
		sync::Arc,
		task::{Context, Poll},
	},
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tokio::io::{AsyncWrite, AsyncWriteExt as _},
};

enum Writer {
	Null(tokio::io::Sink),
	Pty(Arc<crate::pty::Pty>),
	Stdin(tokio::sync::OwnedMutexGuard<tokio::process::ChildStdin>),
}

impl Server {
	pub async fn write_stdio(
		&self,
		index: u64,
		arg: crate::client::stdio::Arg,
		stream: impl Stream<Item = tg::Result<crate::stdio::read::Event>> + Send + 'static,
	) -> tg::Result<impl Stream<Item = tg::Result<crate::stdio::write::Event>> + Send + 'static>
	{
		if arg.streams.as_slice() != [tg::process::stdio::Stream::Stdin] {
			return Err(tg::error!("expected stdin for a stdio write"));
		}

		let process = self
			.processes
			.get(&index)
			.ok_or_else(|| tg::error!(process = %index, "failed to find the process"))?;
		let stdin_mode = process.command.stdin;
		let stdin = process.stdin.clone();
		let position = process.stdin_position.clone();
		let pty = process.pty.clone();
		drop(process);

		// Get the writer. A piped stdin that was already closed, or whose process exited, has no writer, so a write to it is treated as a write to a closed stdin.
		let writer = match stdin_mode {
			Stdio::Null => {
				let writer = tokio::io::sink();
				Some(Writer::Null(writer))
			},
			Stdio::Pipe => match stdin {
				Some(stdin) => Some(Writer::Stdin(stdin.lock_owned().await)),
				None => None,
			},
			Stdio::Tty => {
				let writer =
					pty.ok_or_else(|| tg::error!(process = %index, "stdin is not available"))?;
				Some(Writer::Pty(writer))
			},
		};

		// For each chunk written, emit a write event with the length of the chunk. A broken pipe indicates that the process closed its stdin, so it is treated as EOF rather than an error.
		let server = self.clone();
		let stream = stream.boxed();
		let output = stream::try_unfold(
			(stream, writer, false),
			move |(mut stream, mut writer, done)| {
				let server = server.clone();
				let position = position.clone();
				async move {
					if done {
						return Ok(None);
					}
					loop {
						let Some(event) = stream
							.try_next()
							.await
							.map_err(|error| tg::error!(!error, "failed to read a stdio event"))?
						else {
							let event = crate::stdio::write::Event::End;
							return Ok(Some((event, (stream, writer, true))));
						};
						match event {
							crate::stdio::read::Event::Chunk(chunk) => {
								if chunk.bytes.is_empty() {
									continue;
								}
								let Some(w) = writer.as_mut() else {
									let event = crate::stdio::write::Event::End;
									return Ok(Some((event, (stream, writer, true))));
								};
								// Count each successful kernel write even if the connection is lost before the acknowledgment.
								let mut bytes = &chunk.bytes[..];
								let result = async {
									while !bytes.is_empty() {
										let length = w.write(bytes).await?;
										if length == 0 {
											return Err(std::io::Error::from(
												std::io::ErrorKind::WriteZero,
											));
										}
										position.fetch_add(
											length as u64,
											std::sync::atomic::Ordering::Release,
										);
										bytes = &bytes[length..];
									}
									Ok(())
								}
								.await;
								match result {
									Ok(()) => {
										let event =
											crate::stdio::write::Event::Write(chunk.bytes.len());
										return Ok(Some((event, (stream, writer, false))));
									},
									Err(error)
										if error.kind() == std::io::ErrorKind::BrokenPipe =>
									{
										let event = crate::stdio::write::Event::End;
										return Ok(Some((event, (stream, writer, true))));
									},
									Err(error) => {
										return Err(tg::error!(!error, "failed to write stdin"));
									},
								}
							},
							crate::stdio::read::Event::End => {
								// Close stdin by dropping the writer and removing the process's stdin, so that the child observes EOF.
								if let Some(mut w) = writer.take() {
									let result = w.shutdown().await;
									match result {
										Ok(()) => (),
										// A broken pipe indicates that the process already closed its stdin, so it is treated as a successful close.
										Err(error)
											if error.kind() == std::io::ErrorKind::BrokenPipe => {},
										Err(error) => {
											return Err(tg::error!(
												!error,
												"failed to close stdin"
											));
										},
									}
									let stdin = matches!(w, Writer::Stdin(_));
									drop(w);
									if stdin
										&& let Some(mut process) = server.processes.get_mut(&index)
									{
										process.stdin.take();
									}
								}
								let event = crate::stdio::write::Event::End;
								return Ok(Some((event, (stream, writer, true))));
							},
						}
					}
				}
			},
		);

		Ok(output)
	}

	pub(crate) async fn handle_write_stdio_request(
		&self,
		request: http::Request<BoxBody>,
		index: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		let index: u64 = index
			.parse()
			.map_err(|error| tg::error!(!error, "failed to parse the process index"))?;
		let (arg, request) = request
			.arg::<crate::client::stdio::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let stream = request
			.sse()
			.map_err(|error| tg::error!(!error, "failed to read an event"))
			.and_then(|event| {
				future::ready(
					if event.event.as_deref().is_some_and(|event| event == "error") {
						match event.try_into() {
							Ok(error) | Err(error) => Err(error),
						}
					} else {
						event.try_into()
					},
				)
			})
			.boxed();
		let output = self
			.write_stdio(index, arg, stream)
			.await
			.map_err(|error| tg::error!(!error, "failed to handle stdio"))?;
		let stream = output.map(
			|result: tg::Result<crate::stdio::write::Event>| match result {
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

impl AsyncWrite for Writer {
	fn poll_write(
		self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		match self.get_mut() {
			Self::Null(writer) => Pin::new(writer).poll_write(cx, buf),
			Self::Pty(pty) => {
				let mut pty = pty.as_ref();
				Pin::new(&mut pty).poll_write(cx, buf)
			},
			Self::Stdin(stdin) => Pin::new(&mut **stdin).poll_write(cx, buf),
		}
	}

	fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		match self.get_mut() {
			Self::Null(writer) => Pin::new(writer).poll_flush(cx),
			Self::Pty(pty) => {
				let mut pty = pty.as_ref();
				Pin::new(&mut pty).poll_flush(cx)
			},
			Self::Stdin(stdin) => Pin::new(&mut **stdin).poll_flush(cx),
		}
	}

	fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
		match self.get_mut() {
			Self::Null(writer) => Pin::new(writer).poll_shutdown(cx),
			Self::Pty(pty) => {
				let mut pty = pty.as_ref();
				Pin::new(&mut pty).poll_shutdown(cx)
			},
			Self::Stdin(stdin) => Pin::new(&mut **stdin).poll_shutdown(cx),
		}
	}
}
