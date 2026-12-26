use {
	crate::{Command, pty},
	dashmap::DashMap,
	futures::{FutureExt as _, future},
	std::{
		ops::Deref,
		path::Path,
		pin::{Pin, pin},
		sync::Arc,
		task::Poll,
	},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_http::{
		body::Boxed as BoxBody,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_uri::Uri,
	tokio::io::{AsyncRead, AsyncWrite, ReadBuf},
};

mod process;
mod shutdown;

pub struct Arg {
	pub http2: tangram_http::http2::Config,
	pub library_paths: Vec<std::path::PathBuf>,
	pub output_path: std::path::PathBuf,
	pub tangram_path: std::path::PathBuf,
}

#[derive(Clone)]
pub struct Server(Arc<State>);

pub struct State {
	#[cfg(target_os = "linux")]
	pub(crate) detach: tokio::sync::watch::Sender<Option<crate::detach::Disconnect>>,
	http2: tangram_http::http2::Config,
	library_paths: Vec<std::path::PathBuf>,
	output_path: std::path::PathBuf,
	processes: DashMap<u64, Process>,
	pub(crate) stopper: Stopper,
	tangram_path: std::path::PathBuf,
}

struct Process {
	command: Command,
	pid: libc::pid_t,
	pty: Option<Arc<pty::Pty>>,
	stderr: Option<Arc<tokio::sync::Mutex<tokio::process::ChildStderr>>>,
	stdin: Option<Arc<tokio::sync::Mutex<tokio::process::ChildStdin>>>,
	stdin_position: Arc<std::sync::atomic::AtomicU64>,
	stdout: Option<Arc<tokio::sync::Mutex<tokio::process::ChildStdout>>>,
	task: tangram_futures::task::Shared<tg::Result<u8>>,
}

pub enum Listener {
	Tcp(tokio::net::TcpListener),
	Unix {
		listener: tokio::net::UnixListener,
		#[expect(dead_code)]
		guard: tangram_util::io::unix::Guard,
	},
	#[cfg(feature = "vsock")]
	Vsock(tokio_vsock::VsockListener),
}

pub(crate) enum Stream {
	Stdio(tokio::io::Join<tokio::io::Stdin, tokio::io::Stdout>),
	Tcp(tokio::net::TcpStream),
	Unix(tokio::net::UnixStream),
	#[cfg(feature = "vsock")]
	Vsock(tokio_vsock::VsockStream),
}

impl Server {
	pub fn new(arg: Arg) -> Self {
		Self(Arc::new(State {
			#[cfg(target_os = "linux")]
			detach: tokio::sync::watch::channel(None).0,
			http2: arg.http2,
			library_paths: arg.library_paths,
			output_path: arg.output_path,
			processes: DashMap::default(),
			stopper: Stopper::new(),
			tangram_path: arg.tangram_path,
		}))
	}

	pub(crate) async fn connect(url: &Uri) -> tg::Result<Stream> {
		let stream =
			match url.scheme() {
				Some("http+stdio") => {
					Stream::Stdio(tokio::io::join(tokio::io::stdin(), tokio::io::stdout()))
				},
				Some("http") => {
					let host = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
					let port = url
						.port_or_known_default()
						.ok_or_else(|| tg::error!(%url, "invalid url"))?
						.try_into()
						.map_err(|_| tg::error!("invalid port"))?;
					let stream = tokio::net::TcpStream::connect((host, port))
						.await
						.map_err(|error| tg::error!(!error, "failed to connect to the socket"))?;
					stream.set_nodelay(true).map_err(|error| {
						tg::error!(!error, "failed to set nodelay on the socket")
					})?;
					Stream::Tcp(stream)
				},
				Some("http+unix") => {
					let path = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
					let path = Path::new(path);
					let path_ = tangram_util::io::unix::resolve(path).map_err(
						|error| tg::error!(!error, path = %path.display(), "failed to resolve the socket path"),
					)?;
					Stream::Unix(
						tokio::net::UnixStream::connect(path_.as_ref())
							.await
							.map_err(
								|error| tg::error!(!error, path = %path.display(), "failed to connect to the socket"),
							)?,
					)
				},
				Some("http+vsock") => {
					#[cfg(not(feature = "vsock"))]
					{
						return Err(tg::error!("vsock is not enabled"));
					}
					#[cfg(feature = "vsock")]
					{
						let cid = url
							.host()
							.ok_or_else(|| tg::error!(%url, "invalid url"))?
							.parse::<u32>()
							.map_err(|error| tg::error!(!error, %url, "invalid url"))?;
						let port = url.port().ok_or_else(|| tg::error!(%url, "invalid url"))?;
						let addr = tokio_vsock::VsockAddr::new(cid, port);
						Stream::Vsock(tokio_vsock::VsockStream::connect(addr).await.map_err(
							|error| tg::error!(!error, "failed to connect to the socket"),
						)?)
					}
				},
				_ => return Err(tg::error!(%url, "invalid url")),
			};
		Ok(stream)
	}

	pub async fn listen(url: &Uri) -> tg::Result<Listener> {
		let listener = match url.scheme() {
			Some("http+stdio") => return Err(tg::error!(%url, "cannot listen on stdio")),
			Some("http") => {
				let host = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
				let port = url
					.port_or_known_default()
					.ok_or_else(|| tg::error!(%url, "invalid url"))?
					.try_into()
					.map_err(|_| tg::error!("invalid port"))?;
				let listener = tokio::net::TcpListener::bind((host, port))
					.await
					.map_err(|error| tg::error!(!error, "failed to bind"))?;
				Listener::Tcp(listener)
			},
			Some("http+unix") => {
				let path = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
				let path = Path::new(path);
				let (listener, guard) = tangram_util::io::unix::bind_listener(path).map_err(
					|error| tg::error!(!error, path = %path.display(), "failed to bind"),
				)?;
				Listener::Unix { listener, guard }
			},
			Some("http+vsock") => {
				#[cfg(not(feature = "vsock"))]
				{
					return Err(tg::error!("vsock is not enabled"));
				}
				#[cfg(feature = "vsock")]
				{
					let cid = url
						.host()
						.ok_or_else(|| tg::error!(%url, "invalid url"))?
						.parse::<u32>()
						.map_err(|error| tg::error!(!error, %url, "invalid url"))?;
					let port = url.port().ok_or_else(|| tg::error!(%url, "invalid url"))?;
					let addr = tokio_vsock::VsockAddr::new(cid, port);
					let listener = tokio_vsock::VsockListener::bind(addr)
						.map_err(|error| tg::error!(!error, "failed to bind"))?;
					Listener::Vsock(listener)
				}
			},
			_ => return Err(tg::error!(%url, "invalid url")),
		};
		Ok(listener)
	}

	pub async fn serve(&self, listener: Listener) {
		let mut tasks = tokio::task::JoinSet::new();
		loop {
			let accept_future = async {
				match &listener {
					Listener::Tcp(listener) => listener.accept().await.and_then(|(stream, _)| {
						stream.set_nodelay(true)?;
						Ok(Stream::Tcp(stream))
					}),
					Listener::Unix { listener, .. } => listener
						.accept()
						.await
						.map(|(stream, _)| Stream::Unix(stream)),
					#[cfg(feature = "vsock")]
					Listener::Vsock(listener) => listener
						.accept()
						.await
						.map(|(stream, _)| Stream::Vsock(stream)),
				}
			};
			let stream = tokio::select! {
				result = accept_future => {
					let Ok(stream) = result else {
						continue;
					};
					stream
				},
				() = self.stopper.wait() => break,
			};
			let server = self.clone();
			tasks.spawn(async move {
				server.serve_stream(stream).await;
			});
		}
		drop(listener);
		while tasks.join_next().await.is_some() {}
	}

	pub async fn serve_stream<S>(&self, stream: S)
	where
		S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
	{
		let service = tower::service_fn({
			let server = self.clone();
			move |request: http::Request<hyper::body::Incoming>| {
				let server = server.clone();
				async move {
					let mut request = request.boxed_body();
					request
						.extensions_mut()
						.insert(tangram_http::body::arg::MaxLength::default());
					let response = server.handle_request(request).await;
					Ok::<_, !>(response)
				}
			}
		});
		let service = tower::ServiceBuilder::new()
			.layer(tangram_http::layer::coalescing::ResponseCoalescingLayer::default())
			.service(service);
		let service = hyper_util::service::TowerToHyperService::new(service);
		let stream = hyper_util::rt::TokioIo::new(stream);
		let mut builder =
			hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
		builder
			.http2()
			.initial_connection_window_size(self.http2.connection_window_size)
			.initial_stream_window_size(self.http2.stream_window_size)
			.max_concurrent_streams(self.http2.max_concurrent_streams)
			.max_pending_accept_reset_streams(None)
			.max_local_error_reset_streams(None);
		let connection = builder.serve_connection_with_upgrades(stream, service);
		let stop_future = self.stopper.wait();
		let result = match future::select(pin!(connection), pin!(stop_future)).await {
			future::Either::Left((result, _)) => result,
			future::Either::Right(((), mut connection)) => {
				connection.as_mut().graceful_shutdown();
				connection.await
			},
		};
		result
			.inspect_err(|error| {
				tracing::trace!(?error, "connection failed");
			})
			.ok();
	}

	async fn handle_request(&self, request: http::Request<BoxBody>) -> http::Response<BoxBody> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		let response = match (method, path_components.as_slice()) {
			#[cfg(target_os = "linux")]
			(http::Method::POST, ["detach"]) => self.detach_request(request).boxed(),
			(http::Method::POST, ["shutdown"]) => self.shutdown_request().boxed(),
			(http::Method::POST, ["processes", "spawn"]) => {
				self.handle_spawn_request(request).boxed()
			},
			(http::Method::GET, ["processes", process]) => {
				self.handle_get_process_request(request, process).boxed()
			},
			(http::Method::GET, ["processes", process, "stdio"]) => {
				self.handle_read_stdio_request(request, process).boxed()
			},
			(http::Method::POST, ["processes", process, "stdio"]) => {
				self.handle_write_stdio_request(request, process).boxed()
			},
			(http::Method::POST, ["processes", process, "tty", "size"]) => {
				self.handle_set_tty_size_request(request, process).boxed()
			},
			(http::Method::POST, ["processes", process, "kill"]) => {
				self.handle_kill_request(request, process).boxed()
			},
			(http::Method::POST, ["processes", process, "wait"]) => {
				self.handle_wait_request(request, process).boxed()
			},
			(_, _) => future::ok(
				http::Response::builder()
					.status(http::StatusCode::NOT_FOUND)
					.bytes("not found")
					.unwrap()
					.boxed_body(),
			)
			.boxed(),
		}
		.await;
		response.unwrap_or_else(|error| {
			tracing::error!(error = %error.trace());
			let bytes = error
				.state()
				.object()
				.and_then(|object| deser_json::to_string(&object.unwrap_error_ref().to_data()).ok())
				.unwrap_or_default();
			http::Response::builder()
				.status(http::StatusCode::INTERNAL_SERVER_ERROR)
				.bytes(bytes)
				.unwrap()
				.boxed_body()
		})
	}
}

impl AsyncRead for Stream {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<std::io::Result<()>> {
		match self.as_mut().get_mut() {
			Self::Stdio(stream) => Pin::new(stream).poll_read(cx, buf),
			Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
			Self::Unix(stream) => Pin::new(stream).poll_read(cx, buf),
			#[cfg(feature = "vsock")]
			Self::Vsock(stream) => Pin::new(stream).poll_read(cx, buf),
		}
	}
}

impl AsyncWrite for Stream {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
		buf: &[u8],
	) -> Poll<std::io::Result<usize>> {
		match self.as_mut().get_mut() {
			Self::Stdio(stream) => Pin::new(stream).poll_write(cx, buf),
			Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
			Self::Unix(stream) => Pin::new(stream).poll_write(cx, buf),
			#[cfg(feature = "vsock")]
			Self::Vsock(stream) => Pin::new(stream).poll_write(cx, buf),
		}
	}

	fn poll_flush(
		mut self: Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> Poll<std::io::Result<()>> {
		match self.as_mut().get_mut() {
			Self::Stdio(stream) => Pin::new(stream).poll_flush(cx),
			Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
			Self::Unix(stream) => Pin::new(stream).poll_flush(cx),
			#[cfg(feature = "vsock")]
			Self::Vsock(stream) => Pin::new(stream).poll_flush(cx),
		}
	}

	fn poll_shutdown(
		mut self: Pin<&mut Self>,
		cx: &mut std::task::Context<'_>,
	) -> Poll<std::io::Result<()>> {
		match self.as_mut().get_mut() {
			Self::Stdio(stream) => Pin::new(stream).poll_shutdown(cx),
			Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
			Self::Unix(stream) => Pin::new(stream).poll_shutdown(cx),
			#[cfg(feature = "vsock")]
			Self::Vsock(stream) => Pin::new(stream).poll_shutdown(cx),
		}
	}
}

impl Deref for Server {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}
