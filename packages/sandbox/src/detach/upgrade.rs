use {
	super::{address, directory},
	crate::filesystem,
	hyper_util::rt::TokioIo,
	std::{
		os::fd::{AsFd as _, OwnedFd},
		path::Path,
	},
	tangram_client::prelude::*,
	tangram_http::{request::builder::Ext as _, response::builder::Ext as _},
	tokio::{
		io::{AsyncReadExt as _, AsyncWriteExt as _, Interest},
		net::UnixStream,
	},
};

const PROTOCOL: &str = "tangram-fd";

pub(super) async fn connect(path: &Path, method: http::Method) -> tg::Result<UnixStream> {
	let directory = directory(path)?;
	let stream = UnixStream::connect(address(&directory))
		.await
		.map_err(|error| tg::error!(!error, "failed to connect for the descriptor exchange"))?;
	let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
		.await
		.map_err(|error| tg::error!(!error, "failed to start HTTP/1.1"))?;
	tokio::spawn(connection.with_upgrades());
	let request = http::Request::builder()
		.method(method)
		.uri("/descriptors")
		.header("host", "localhost")
		.header("connection", "upgrade")
		.header("upgrade", PROTOCOL)
		.empty()
		.unwrap();
	let response = sender
		.send_request(request)
		.await
		.map_err(|error| tg::error!(!error, "failed to request the descriptor exchange"))?;
	if response.status() != http::StatusCode::SWITCHING_PROTOCOLS
		|| response
			.headers()
			.get("upgrade")
			.is_none_or(|v| v != PROTOCOL)
	{
		return Err(tg::error!("the sandbox rejected the descriptor exchange"));
	}
	let mut stream = raw(hyper::upgrade::on(response)).await?;
	// Confirm the client has consumed the HTTP response before the server sends readiness.
	stream
		.write_u8(0)
		.await
		.map_err(|error| tg::error!(!error, "failed to confirm the upgrade"))?;
	Ok(stream)
}

pub(super) async fn accept(stream: UnixStream, method: http::Method) -> tg::Result<UnixStream> {
	let (sender, receiver) = tokio::sync::oneshot::channel();
	let sender = std::sync::Mutex::new(Some(sender));
	let service =
		hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
			let valid = request.method() == method
				&& request.uri().path() == "/descriptors"
				&& request
					.headers()
					.get("upgrade")
					.is_some_and(|v| v == PROTOCOL);
			let response = if valid && let Some(sender) = sender.lock().unwrap().take() {
				sender.send(hyper::upgrade::on(request)).ok();
				http::Response::builder()
					.status(101)
					.header("connection", "upgrade")
					.header("upgrade", PROTOCOL)
					.empty()
					.unwrap()
			} else {
				http::Response::builder().status(400).empty().unwrap()
			};
			std::future::ready(Ok::<_, std::convert::Infallible>(response))
		});
	hyper::server::conn::http1::Builder::new()
		.keep_alive(false)
		.serve_connection(TokioIo::new(stream), service)
		.with_upgrades()
		.await
		.map_err(|error| tg::error!(!error, "failed to serve the descriptor exchange"))?;
	let upgrade = receiver
		.await
		.map_err(|error| tg::error!(!error, "missing the descriptor exchange"))?;
	let mut stream = raw(upgrade).await?;
	if stream
		.read_u8()
		.await
		.map_err(|error| tg::error!(!error, "failed to confirm the upgrade"))?
		!= 0
	{
		return Err(tg::error!("invalid upgrade confirmation"));
	}
	Ok(stream)
}

async fn raw(upgrade: hyper::upgrade::OnUpgrade) -> tg::Result<UnixStream> {
	let upgraded = upgrade
		.await
		.map_err(|error| tg::error!(!error, "failed to upgrade the descriptor connection"))?;
	let parts = upgraded
		.downcast::<TokioIo<UnixStream>>()
		.map_err(|_| tg::error!("unexpected descriptor transport"))?;
	if !parts.read_buf.is_empty() {
		return Err(tg::error!("unexpected data before the descriptor exchange"));
	}
	Ok(parts.io.into_inner())
}

pub(super) async fn send(mut stream: UnixStream, files: &[OwnedFd]) -> tg::Result<()> {
	// Wait for the receiver to leave Hyper before sending ancillary data.
	if stream
		.read_u8()
		.await
		.map_err(|error| tg::error!(!error, "failed to receive readiness"))?
		!= 1
	{
		return Err(tg::error!("invalid descriptor readiness"));
	}
	let socket = stream
		.as_fd()
		.try_clone_to_owned()
		.map_err(|error| tg::error!(!error, "failed to duplicate the control socket"))?;
	for file in files {
		filesystem::send(&socket, file)?;
	}
	if stream
		.read_u8()
		.await
		.map_err(|error| tg::error!(!error, "failed to acknowledge the descriptors"))?
		!= 2
	{
		return Err(tg::error!("invalid descriptor acknowledgment"));
	}
	Ok(())
}

pub(super) async fn receive(mut stream: UnixStream, count: usize) -> tg::Result<Vec<OwnedFd>> {
	stream
		.write_u8(1)
		.await
		.map_err(|error| tg::error!(!error, "failed to signal readiness"))?;
	let mut files = Vec::with_capacity(count);
	for _ in 0..count {
		let fd = stream
			.async_io(Interest::READABLE, || filesystem::receive_fd(&stream))
			.await
			.map_err(|error| tg::error!(!error, "failed to receive the descriptor"))?;
		files.push(fd);
	}
	stream
		.write_u8(2)
		.await
		.map_err(|error| tg::error!(!error, "failed to acknowledge the descriptors"))?;
	Ok(files)
}
