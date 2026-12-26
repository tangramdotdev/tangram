use {
	super::{Arg, Result},
	crate::quickjs::{StateHandle, types::Uint8Array},
	rquickjs as qjs,
	tangram_quickjs::Deser,
};

pub async fn connect(
	ctx: qjs::Ctx<'_>,
	authority: String,
	options: Deser<crate::http2::ConnectOptions>,
) -> Result<usize> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	let Deser(options) = options;
	Result(state.http2.connect(authority, options).await)
}

pub async fn session_close(ctx: qjs::Ctx<'_>, session: usize) -> Result<()> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	Result(state.http2.session_close(session).await)
}

pub fn session_closed(ctx: qjs::Ctx<'_>, session: usize) -> bool {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	state.http2.session_closed(session)
}

pub async fn session_destroy(
	ctx: qjs::Ctx<'_>,
	session: usize,
	error: Arg<Option<String>>,
) -> Result<()> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	let Arg(error) = error;
	Result(state.http2.session_destroy(session, error).await)
}

pub async fn session_read(
	ctx: qjs::Ctx<'_>,
	session: usize,
) -> Result<Option<Deser<crate::http2::SessionEvent>>> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	Result(
		state
			.http2
			.session_read(session)
			.await
			.map(|event| event.map(Deser)),
	)
}

pub async fn session_request(
	ctx: qjs::Ctx<'_>,
	session: usize,
	headers: Deser<Vec<(String, String)>>,
	options: Deser<crate::http2::RequestOptions>,
) -> Result<usize> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	let Deser(headers) = headers;
	let Deser(options) = options;
	Result(state.http2.session_request(session, headers, options).await)
}

pub async fn stream_close(ctx: qjs::Ctx<'_>, stream: usize) -> Result<()> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	Result(state.http2.stream_close(stream).await)
}

pub async fn stream_end(
	ctx: qjs::Ctx<'_>,
	stream: usize,
	bytes: Arg<Option<Uint8Array>>,
) -> Result<()> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	let Arg(bytes) = bytes;
	Result(state.http2.stream_end(stream, bytes.map(Into::into)).await)
}

pub async fn stream_read(
	ctx: qjs::Ctx<'_>,
	stream: usize,
) -> Result<Option<Deser<crate::http2::StreamEvent>>> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	Result(
		state
			.http2
			.stream_read(stream)
			.await
			.map(|event| event.map(Deser)),
	)
}

pub async fn stream_write(ctx: qjs::Ctx<'_>, stream: usize, bytes: Uint8Array) -> Result<()> {
	let state = ctx.userdata::<StateHandle>().unwrap().clone();
	Result(state.http2.stream_write(stream, bytes.into()).await)
}
