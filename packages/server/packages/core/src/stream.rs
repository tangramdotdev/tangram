use {
	futures::{
		Stream, StreamExt as _, TryStreamExt as _,
		stream::{self, BoxStream},
	},
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::stream::Ext as _,
};

/// End a stream with an end event when its timeout expires, which tells the client that the stream is complete, because a stream that ends without one means that the connection was lost, and the client reconnects.
pub fn end_after_timeout<T>(
	stream: BoxStream<'static, tg::Result<T>>,
	timeout: Option<Duration>,
	end: T,
	is_end: fn(&T) -> bool,
) -> BoxStream<'static, tg::Result<T>>
where
	T: Send + 'static,
{
	let Some(timeout) = timeout.filter(|timeout| !timeout.is_zero()) else {
		return stream;
	};
	let timer = stream::once(async move {
		tokio::time::sleep(timeout).await;
		Ok(end)
	});
	stream::select(stream, timer)
		.take_while_inclusive(move |result| {
			let done = matches!(result, Ok(event) if is_end(event));
			std::future::ready(!done)
		})
		.boxed()
}

/// Get the events of a stream that this server reads from another location, whose reader opens the stream again when its connection closes, and which ends only once it is complete.
pub fn forward<T, E>(
	stream: impl Stream<Item = tg::Result<T>> + Send + 'static,
	event: fn(T) -> E,
	end: E,
) -> BoxStream<'static, tg::Result<ControlFlow<E, tg::Error>>>
where
	T: Send + 'static,
	E: Send + 'static,
{
	stream
		.map_ok(event)
		.chain(stream::once(async move { Ok(end) }))
		.take_while_inclusive(|result| std::future::ready(result.is_ok()))
		.map_ok(ControlFlow::Break)
		.boxed()
}
