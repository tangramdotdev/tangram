use {
	crate::prelude::*,
	futures::{
		FutureExt as _, Stream, StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream},
	},
	num::ToPrimitive as _,
	std::{io::SeekFrom, pin::pin},
	tangram_futures::{stream::Ext as _, task::Task},
};

pub trait Ext: tg::Instance {
	fn read(
		&self,
		arg: tg::read::Arg,
	) -> impl Future<
		Output = tg::Result<impl Stream<Item = tg::Result<tg::read::Chunk>> + Send + 'static>,
	> + Send {
		self.try_read(arg).map(|result| {
			result.and_then(|option| option.ok_or_else(|| tg::error!("failed to get the blob")))
		})
	}

	fn try_read(
		&self,
		arg: tg::read::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<impl Stream<Item = tg::Result<tg::read::Chunk>> + Send + 'static>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let Some(stream) = instance.try_read_stream(arg.clone()).await? else {
				return Ok(None);
			};
			let stream = resume(
				stream.boxed(),
				arg,
				instance.arg().stream_retry,
				move |arg| {
					let instance = instance.clone();

					async move {
						let stream = instance
							.try_read_stream(arg)
							.await?
							.ok_or_else(|| tg::error!("the stream was not found"))?;
						Ok(stream.boxed())
					}
				},
				|arg, event| {
					let tg::read::Event::Chunk(chunk) = event else {
						return None;
					};
					let length = chunk.bytes.len().to_u64().unwrap();
					if let Some(remaining) = &mut arg.options.length {
						*remaining = remaining.saturating_sub(length);
					}
					arg.options.position = Some(SeekFrom::Start(chunk.position + length));
					let end = length == 0 || arg.options.length == Some(0);
					Some((chunk, end))
				},
			);
			Ok(Some(stream))
		}
	}

	fn get_sandbox_status(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> impl Future<
		Output = tg::Result<impl Stream<Item = tg::Result<tg::sandbox::Status>> + Send + 'static>,
	> + Send {
		self.try_get_sandbox_status(id, arg).map(|result| {
			result.and_then(|option| {
				option.ok_or_else(|| {
					tg::error!("failed to find the sandbox, or to prove permission to it")
				})
			})
		})
	}

	fn try_get_sandbox_status(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<impl Stream<Item = tg::Result<tg::sandbox::Status>> + Send + 'static>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let id = id.clone();
			let Some(stream) = instance
				.try_get_sandbox_status_stream(&id, arg.clone())
				.await?
			else {
				return Ok(None);
			};
			let stream = resume(
				stream.boxed(),
				arg,
				instance.arg().stream_retry,
				move |arg| {
					let instance = instance.clone();
					let id = id.clone();
					async move {
						let stream = instance
							.try_get_sandbox_status_stream(&id, arg)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the sandbox, or to prove permission to it"
								)
							})?;
						Ok(stream.boxed())
					}
				},
				|_, event| {
					let tg::sandbox::status::Event::Status(status) = event else {
						return None;
					};
					let end = status.is_destroyed();
					Some((status, end))
				},
			);
			Ok(Some(stream))
		}
	}

	fn get_sandbox_processes(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::sandbox::processes::get::Chunk>> + Send + 'static,
		>,
	> + Send {
		self.try_get_sandbox_processes(id, arg).map(|result| {
			result.and_then(|option| {
				option.ok_or_else(|| {
					tg::error!("failed to find the sandbox, or to prove permission to it")
				})
			})
		})
	}

	fn try_get_sandbox_processes(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<tg::sandbox::processes::get::Chunk>> + Send + 'static,
			>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let id = id.clone();
			let Some(stream) = instance
				.try_get_sandbox_processes_stream(&id, arg.clone())
				.await?
			else {
				return Ok(None);
			};
			let stream = resume(
				stream.boxed(),
				arg,
				instance.arg().stream_retry,
				move |arg| {
					let instance = instance.clone();
					let id = id.clone();
					async move {
						let stream = instance
							.try_get_sandbox_processes_stream(&id, arg)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the sandbox, or to prove permission to it"
								)
							})?;
						Ok(stream.boxed())
					}
				},
				|arg, event| {
					let tg::sandbox::processes::get::Event::Chunk(chunk) = event else {
						return None;
					};
					let length = chunk.data.len().to_u64().unwrap();
					if let Some(remaining) = &mut arg.length {
						*remaining = remaining.saturating_sub(length);
					}
					arg.position = Some(SeekFrom::Start(chunk.position + length));
					let end = length == 0 || arg.length == Some(0);
					Some((chunk, end))
				},
			);
			Ok(Some(stream))
		}
	}

	fn get_process_status(
		&self,
		id: &tg::process::Id,
		arg: tg::process::status::Arg,
	) -> impl Future<
		Output = tg::Result<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static>,
	> + Send {
		self.try_get_process_status(id, arg).map(|result| {
			result.and_then(|option| {
				option.ok_or_else(|| {
					tg::error!("failed to find the process, or to prove permission to it")
				})
			})
		})
	}

	fn try_get_process_status(
		&self,
		id: &tg::process::Id,
		arg: tg::process::status::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<impl Stream<Item = tg::Result<tg::process::Status>> + Send + 'static>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let id = id.clone();
			let Some(stream) = instance
				.try_get_process_status_stream(&tg::Either::Right(id.clone()), arg.clone())
				.await?
			else {
				return Ok(None);
			};
			let stream = resume(
				stream.boxed(),
				arg,
				instance.arg().stream_retry,
				move |arg| {
					let instance = instance.clone();
					let id = id.clone();
					async move {
						let stream = instance
							.try_get_process_status_stream(&tg::Either::Right(id), arg)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the process, or to prove permission to it"
								)
							})?;
						Ok(stream.boxed())
					}
				},
				|_, event| {
					let tg::process::status::Event::Status(status) = event else {
						return None;
					};
					let end = status.is_finished();
					Some((status, end))
				},
			);
			Ok(Some(stream))
		}
	}

	fn get_process_children(
		&self,
		id: &tg::process::Id,
		arg: tg::process::children::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			impl Stream<Item = tg::Result<tg::process::children::get::Chunk>> + Send + 'static,
		>,
	> + Send {
		self.try_get_process_children(id, arg).map(|result| {
			result.and_then(|option| {
				option.ok_or_else(|| {
					tg::error!("failed to find the process, or to prove permission to it")
				})
			})
		})
	}

	fn try_get_process_children(
		&self,
		id: &tg::process::Id,
		arg: tg::process::children::get::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<tg::process::children::get::Chunk>> + Send + 'static,
			>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let id = id.clone();
			let Some(stream) = instance
				.try_get_process_children_stream(&tg::Either::Right(id.clone()), arg.clone())
				.await?
			else {
				return Ok(None);
			};
			let stream = resume(
				stream.boxed(),
				arg,
				instance.arg().stream_retry,
				move |arg| {
					let instance = instance.clone();
					let id = id.clone();
					async move {
						let stream = instance
							.try_get_process_children_stream(&tg::Either::Right(id), arg)
							.await?
							.ok_or_else(|| {
								tg::error!(
									"failed to find the process, or to prove permission to it"
								)
							})?;
						Ok(stream.boxed())
					}
				},
				|arg, event| {
					let tg::process::children::get::Event::Chunk(chunk) = event else {
						return None;
					};
					let length = chunk.data.len().to_u64().unwrap();
					if let Some(remaining) = &mut arg.length {
						*remaining = remaining.saturating_sub(length);
					}
					arg.position = Some(match arg.position {
						Some(SeekFrom::End(position) | SeekFrom::Current(position)) => {
							SeekFrom::End(position + length.to_i64().unwrap())
						},
						None | Some(SeekFrom::Start(_)) => SeekFrom::Start(chunk.position + length),
					});
					let end = length == 0 || arg.length == Some(0);
					Some((chunk, end))
				},
			);
			Ok(Some(stream))
		}
	}

	fn wait_process(
		&self,
		id: &tg::process::Id,
		arg: tg::process::wait::Arg,
	) -> impl Future<Output = tg::Result<tg::process::outcome::Data>> + Send {
		async move {
			let process = tg::Either::Right(id.clone());
			let mut future = self.wait_process_future(&process, arg.clone()).await?;
			loop {
				if let Some(outcome) = future.await? {
					return Ok(outcome);
				}
				future = self.wait_process_future(&process, arg.clone()).await?;
			}
		}
	}

	fn get_sandbox_control_stream_all(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
		reconnect: impl FnOnce(&tg::sandbox::control::Header) -> Self + Send,
	) -> impl Future<
		Output = tg::Result<(
			tg::sandbox::control::Header,
			impl Stream<Item = tg::Result<tg::control::Event<tg::sandbox::control::ServerMessage>>>
			+ Send
			+ 'static,
		)>,
	> + Send {
		async move {
			let instance = self.clone();

			// Create a channel for buffering events from the input.
			let (input_sender, input_receiver) = async_channel::bounded(1);

			// Create the input task. This will read events from the input stream and write them to the input channel. It is detached so that it forwards the remaining events when the request stream is dropped. It completes when the input stream ends or all of the receivers are dropped.
			let mut input_task = Task::spawn(move |_| async move {
				let mut input = pin!(stream);
				while let Some(event) = input.next().await {
					if input_sender.send(event).await.is_err() {
						break;
					}
				}
			});
			input_task.detach();

			// Get the initial header and stream, retrying with backoff while the request cannot reach a server, which is safe because the arg names the sandbox.
			let (header, output_stream) =
				open_sandbox_control(&instance, &arg, &input_receiver).await?;
			let stream_retry = instance.arg().stream_retry;
			let instance = reconnect(&header);
			let arg = tg::sandbox::control::Arg {
				id: Some(header.id.clone()),
				..arg
			};

			// Yield events from the stream, reconnecting with backoff when the stream ends early, which is how a stream reports a lost connection.
			struct State {
				ended: bool,
				retries: tangram_futures::retry::Retries,
				stream: Option<BoxStream<'static, tg::Result<tg::sandbox::control::ServerMessage>>>,
			}
			let state = State {
				ended: false,
				retries: tangram_futures::retry::Retries::new(stream_retry),
				stream: Some(output_stream.boxed()),
			};
			let stream = stream::unfold(state, move |mut state| {
				let instance = instance.clone();
				let arg = arg.clone();
				let input_receiver = input_receiver.clone();
				async move {
					// End the stream after it yields an error.
					if state.ended {
						return None;
					}
					loop {
						if state.stream.is_none() {
							if let Err(error) = state
								.retries
								.wait(tg::error!("the sandbox control stream ended"))
								.await
							{
								state.ended = true;
								return Some((Err(error), state));
							}
							match open_sandbox_control(&instance, &arg, &input_receiver).await {
								Ok((_, stream)) => {
									state.stream.replace(stream.boxed());
									return Some((Ok(tg::control::Event::Reconnect), state));
								},
								Err(error) => {
									state.ended = true;
									return Some((Err(error), state));
								},
							}
						}
						match state.stream.as_mut().unwrap().next().await {
							Some(Ok(event)) => {
								state.retries.reset();
								return Some((Ok(tg::control::Event::Message(event)), state));
							},
							Some(Err(error)) => {
								state.ended = true;
								return Some((Err(error), state));
							},
							None => {
								state.stream.take();
							},
						}
					}
				}
			});

			Ok((header, stream))
		}
	}

	fn try_read_process_stdio_all(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
	) -> impl Future<
		Output = tg::Result<
			Option<impl Stream<Item = tg::Result<tg::process::stdio::Chunk>> + Send + 'static>,
		>,
	> + Send {
		async move {
			let output = self
				.try_read_process_stdio_all_inner(process, arg, None)
				.await?;
			let output = output.map(|stream| {
				stream.try_filter_map(|message| {
					future::ready(Ok(match message {
						tg::process::stdio::read::ServerMessage::Notification(
							tg::process::stdio::read::Event::Chunk(chunk),
						) => Some(chunk),
						tg::process::stdio::read::ServerMessage::Notification(
							tg::process::stdio::read::Event::Position { .. },
						)
						| tg::process::stdio::read::ServerMessage::Response(_) => None,
					}))
				})
			});
			Ok(output)
		}
	}

	/// Read the process's stdio, reconnecting from the acknowledged position. The reader acknowledges each chunk as it yields it, unless `acks` reports the positions that its own reader has acknowledged.
	fn try_read_process_stdio_all_inner(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::read::Arg,
		acks: Option<BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>>>,
	) -> impl Future<
		Output = tg::Result<
			Option<
				impl Stream<Item = tg::Result<tg::process::stdio::read::ServerMessage>> + Send + 'static,
			>,
		>,
	> + Send {
		async move {
			let instance = self.clone();
			let process = process.clone();
			let forward = arg.length.is_none_or(|length| length >= 0);
			let combined = arg.streams.len() > 1;
			let position = match arg.position {
				None => Some(0),
				Some(SeekFrom::Start(position)) => Some(position),
				Some(SeekFrom::Current(_) | SeekFrom::End(_)) => None,
			};

			// Acknowledge the read's bytes, so the runner releases them only once this reader or its own reader has them.
			let (ack_sender, ack_receiver) =
				tokio::sync::watch::channel(position.unwrap_or_default());
			let ack_task = acks.map(|mut acks| {
				let ack_sender = ack_sender.clone();
				Task::spawn(move |_| async move {
					while let Some(Ok(tg::process::stdio::read::ClientMessage::Ack {
						position,
						..
					})) = acks.next().await
					{
						ack_sender.send_if_modified(|acked| {
							let modified = position > *acked;
							*acked = (*acked).max(position);
							modified
						});
					}
				})
			});
			let ack_sender = ack_task.is_none().then_some(ack_sender);

			// Open the read.
			let Some(output) = open_stdio_read(&instance, &process, &arg, &ack_receiver).await?
			else {
				return Ok(None);
			};
			struct State<I> {
				ack_receiver: tokio::sync::watch::Receiver<u64>,
				ack_sender: Option<tokio::sync::watch::Sender<u64>>,
				arg: tg::process::stdio::read::Arg,
				combined: bool,
				ended: bool,
				forward: bool,
				instance: I,
				output:
					Option<BoxStream<'static, tg::Result<tg::process::stdio::read::ServerMessage>>>,
				position: Option<u64>,
				process: tg::Either<tg::Nonce, tg::process::Id>,
				retries: tangram_futures::retry::Retries,
			}
			let stream_retry = instance.arg().stream_retry;

			let state = State {
				ack_receiver,
				ack_sender,
				arg,
				combined,
				ended: false,
				forward,
				instance,
				output: Some(output.boxed()),
				position,
				process,
				retries: tangram_futures::retry::Retries::new(stream_retry),
			};
			let stream = stream::try_unfold(state, move |mut state| async move {
				if state.ended {
					return Ok(None);
				}
				loop {
					if state.output.is_none() {
						state
							.retries
							.wait(tg::error!(
								"the process stdio stream ended before completion"
							))
							.await?;

						// Resume from the acknowledged position, because the bytes delivered after it may not have reached this reader's own reader.
						let mut arg = state.arg.clone();
						if state.forward
							&& let Some(position) = state.position
						{
							let acked = (*state.ack_receiver.borrow()).min(position);
							arg.position = Some(SeekFrom::Start(acked));
							if let Some(length) = &mut arg.length {
								*length =
									length.saturating_add((position - acked).to_i64().unwrap());
							}
						}
						let output = open_stdio_read(
							&state.instance,
							&state.process,
							&arg,
							&state.ack_receiver,
						)
						.await?
						.ok_or_else(|| {
							tg::error!("failed to find the process, or to prove permission to it")
						})?;
						state.output = Some(output.boxed());
					}
					let message = state.output.as_mut().unwrap().next().await;
					match message {
						Some(Ok(tg::process::stdio::read::ServerMessage::Notification(
							tg::process::stdio::read::Event::Chunk(mut chunk),
						))) => {
							state.retries.reset();
							let start = if state.combined {
								chunk.combined_position
							} else {
								chunk.stream_position
							};
							let length = chunk.bytes.len().to_u64().unwrap();
							let end = start
								.checked_add(length)
								.ok_or_else(|| tg::error!("the stdio position is too large"))?;
							if let Some(position) = state.position {
								if state.forward && end <= position
									|| !state.forward && start >= position
								{
									continue;
								}
								if state.forward && start > position
									|| !state.forward && end < position
								{
									return Err(tg::error!(
										expected = %position,
										start = %start,
										end = %end,
										"encountered a gap in the stdio stream"
									));
								}
								if state.forward && start < position {
									let overlap = (position - start).to_usize().unwrap();
									chunk.bytes = chunk.bytes.slice(overlap..);
									chunk.combined_position += overlap.to_u64().unwrap();
									chunk.stream_position += overlap.to_u64().unwrap();
								} else if !state.forward && end > position {
									let length = (position - start).to_usize().unwrap();
									chunk.bytes = chunk.bytes.slice(..length);
								}
							}
							let length = chunk.bytes.len().to_u64().unwrap();
							let position = if state.forward {
								if state.combined {
									chunk.combined_position + length
								} else {
									chunk.stream_position + length
								}
							} else if state.combined {
								chunk.combined_position
							} else {
								chunk.stream_position
							};
							if let Some(remaining) = &mut state.arg.length {
								let length = length.to_i64().unwrap();
								if *remaining >= 0 {
									*remaining -= length.min(*remaining);
								} else {
									*remaining = remaining.saturating_add(length).min(0);
								}
							}
							state.arg.position = Some(SeekFrom::Start(position));

							state.position = Some(position);
							if state.forward
								&& let Some(ack_sender) = &state.ack_sender
							{
								ack_sender.send_replace(position);
							}

							let notification =
								tg::process::stdio::read::ServerMessage::Notification(
									tg::process::stdio::read::Event::Chunk(chunk),
								);
							return Ok(Some((notification, state)));
						},
						Some(Ok(tg::process::stdio::read::ServerMessage::Notification(
							tg::process::stdio::read::Event::Position { length, position },
						))) => {
							state.arg.length = length;
							state.arg.position = Some(SeekFrom::Start(position));
							state.position = Some(position);
							let message = tg::process::stdio::read::ServerMessage::Notification(
								tg::process::stdio::read::Event::Position { length, position },
							);
							return Ok(Some((message, state)));
						},
						Some(Ok(tg::process::stdio::read::ServerMessage::Response(output))) => {
							output
								.validate(&state.arg.streams, state.position.unwrap_or_default())?;
							state.ended = true;
							let message = tg::process::stdio::read::ServerMessage::Response(output);
							return Ok(Some((message, state)));
						},
						Some(Err(error)) => return Err(error),
						None => {
							state.output.take();
						},
					}
				}
			});
			let stream = match ack_task {
				Some(task) => stream.attach(task).left_stream(),
				None => stream.right_stream(),
			};
			Ok(Some(stream))
		}
	}

	fn write_process_stdio_all(
		&self,
		process: &tg::Either<tg::Nonce, tg::process::Id>,
		arg: tg::process::stdio::write::stream::Arg,
		input: BoxStream<'static, tg::Result<tg::process::stdio::Chunk>>,
	) -> impl Future<Output = tg::Result<()>> + Send {
		let input = input
			.map_ok(|chunk| tg::process::stdio::write::Input {
				chunk,
				completion: None,
			})
			.boxed();
		tg::process::stdio::write::all(self, process, arg, input)
	}
}

impl<T> Ext for T where T: tg::Instance {}

fn read_process_stdio_acks(
	ack_receiver: tokio::sync::watch::Receiver<u64>,
) -> BoxStream<'static, tg::Result<tg::process::stdio::read::ClientMessage>> {
	tokio_stream::wrappers::WatchStream::new(ack_receiver)
		.map(|position| {
			Ok(tg::process::stdio::read::ClientMessage::Ack {
				closed: false,
				position,
			})
		})
		.boxed()
}

async fn open_sandbox_control<I: tg::Instance>(
	instance: &I,
	arg: &tg::sandbox::control::Arg,
	input: &async_channel::Receiver<tg::Result<tg::sandbox::control::ClientMessage>>,
) -> tg::Result<(
	tg::sandbox::control::Header,
	impl Stream<Item = tg::Result<tg::sandbox::control::ServerMessage>> + Send + 'static,
)> {
	let options = instance.arg().request_retry;
	tangram_futures::retry(&options, || {
		instance.get_sandbox_control_stream(arg.clone(), input.clone().boxed())
	})
	.await
}

async fn open_stdio_read<I: tg::Instance>(
	instance: &I,
	process: &tg::Either<tg::Nonce, tg::process::Id>,
	arg: &tg::process::stdio::read::Arg,
	acks: &tokio::sync::watch::Receiver<u64>,
) -> tg::Result<
	Option<
		impl Stream<Item = tg::Result<tg::process::stdio::read::ServerMessage>> + Send + 'static,
	>,
> {
	let options = instance.arg().request_retry;
	tangram_futures::retry(&options, || {
		instance.try_read_process_stdio(process, arg.clone(), read_process_stdio_acks(acks.clone()))
	})
	.await
}

/// Reopen a stream only when it ends before its end event. A failed request or an error event ends the read.
fn resume<A: Clone, E, T, F: Future<Output = tg::Result<BoxStream<'static, tg::Result<E>>>>>(
	stream: BoxStream<'static, tg::Result<E>>,
	arg: A,
	options: tangram_futures::retry::Options,
	open: impl Fn(A) -> F,
	update: impl Fn(&mut A, E) -> Option<(T, bool)>,
) -> impl Stream<Item = tg::Result<T>> {
	let retries = tangram_futures::retry::Retries::new(options);
	let state = (stream, arg, retries, open, update, false);
	stream::try_unfold(
		state,
		|(mut stream, mut arg, mut retries, open, update, end)| async move {
			loop {
				if let Some(event) = stream.try_next().await? {
					let Some((item, end)) = update(&mut arg, event) else {
						return Ok(None);
					};
					retries.reset();
					return Ok(Some((item, (stream, arg, retries, open, update, end))));
				}
				if end {
					return Ok(None);
				}
				drop(stream);
				retries
					.wait(tg::error!("the read stream ended before completion"))
					.await?;
				stream = open(arg.clone()).await?;
			}
		},
	)
}
