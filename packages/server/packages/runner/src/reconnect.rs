use {
	futures::{Stream, StreamExt as _, future, stream, stream::BoxStream},
	std::{ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
	tangram_server_runner_core::sandbox::Boot,
};

struct State<T, F> {
	boot: Arc<Boot>,
	ended: bool,
	open: F,
	retries: tangram_futures::retry::Retries,
	stream: BoxStream<'static, tg::Result<T>>,
}

/// Get the options with which the runner retries the work that it holds, which never give up and wait up to one second between attempts.
#[must_use]
pub(crate) fn options() -> tangram_futures::retry::Options {
	tangram_futures::retry::Options {
		max_retries: u64::MAX,
		..Default::default()
	}
}

/// End a stream when its connection closes unexpectedly, for a caller that handles the end of the stream in the same way.
pub(crate) fn until_closed<T>(
	stream: impl Stream<Item = tg::Result<T>> + Send + 'static,
) -> BoxStream<'static, tg::Result<T>>
where
	T: Send + 'static,
{
	stream
		.take_while(|result| {
			let closed = matches!(result, Err(error) if error.is_transport());
			if let (true, Err(error)) = (closed, result) {
				tracing::warn!(error = %error.trace(), "the stream was interrupted");
			}
			future::ready(!closed)
		})
		.boxed()
}

/// Open a control stream of a boot, retrying a transport error until the runner abandons the boot. Any other error is a refusal, which ends the attempts.
pub(crate) async fn open<T, F, Fut>(boot: &Boot, open: F) -> tg::Result<T>
where
	F: Fn() -> Fut,
	Fut: Future<Output = tg::Result<ControlFlow<T, tg::Error>>>,
{
	let options = options();
	let open = tangram_futures::retry(&options, || async {
		let result = open().await;
		if let Ok(ControlFlow::Continue(error)) = &result {
			tracing::warn!(error = %error.trace(), "failed to open the control stream");
		}
		result
	});
	tokio::select! {
		biased;
		_ = boot.wait_abandoned() => {
			Err(tg::error!(code = tg::error::Code::Cancellation, "the runner abandoned the boot"))
		},
		result = open => result,
	}
}

/// Keep a control stream of a boot open, opening it again however it is interrupted until the runner abandons the boot or the server refuses to open it.
pub(crate) fn stream<T, F, Fut>(
	boot: Arc<Boot>,
	stream: BoxStream<'static, tg::Result<T>>,
	open: F,
) -> BoxStream<'static, tg::Result<tg::control::Event<T>>>
where
	T: Send + 'static,
	F: Fn() -> Fut + Send + Sync + 'static,
	Fut: Future<Output = tg::Result<ControlFlow<BoxStream<'static, tg::Result<T>>, tg::Error>>>
		+ Send,
{
	let retries = tangram_futures::retry::Retries::new(options());
	let state = State {
		boot,
		ended: false,
		open,
		retries,
		stream,
	};
	stream::unfold(state, |mut state| async move {
		if state.ended {
			return None;
		}
		match state.stream.next().await {
			Some(Ok(message)) => {
				state.retries.reset();
				return Some((Ok(tg::control::Event::Message(message)), state));
			},
			Some(Err(error)) => {
				tracing::error!(error = %error.trace(), "the control stream failed");
			},
			None => {
				tracing::warn!("the control stream ended");
			},
		}

		// Open the stream again after a backoff, because a server can end each stream as soon as it opens.
		state.retries.wait(()).await.ok();
		match self::open(&state.boot, &state.open).await {
			Ok(stream) => {
				state.stream = stream;
				Some((Ok(tg::control::Event::Reconnect), state))
			},
			Err(error) => {
				state.ended = true;
				Some((Err(error), state))
			},
		}
	})
	.boxed()
}
