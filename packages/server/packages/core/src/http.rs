use {
	crate::{
		Context, Origin, Server, Session,
		context::{Client, Credentials},
	},
	futures::{FutureExt as _, StreamExt as _, future, stream::BoxStream},
	std::{ops::ControlFlow, path::Path, pin::Pin, task::Poll, time::Duration},
	tangram_client::prelude::*,
	tangram_futures::task::Stopper,
	tangram_http::{
		body::{Boxed as BoxBody, Ext as _},
		frame::Encoding,
		request::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tangram_uri::Uri,
	tokio::{
		io::{AsyncRead, AsyncWrite, ReadBuf},
		task::JoinSet,
	},
	tower::ServiceExt as _,
};

type Service = tower::util::BoxCloneSyncService<http::Request<BoxBody>, http::Response<BoxBody>, !>;

pub enum Listener {
	Tcp(tokio::net::TcpListener),
	Unix {
		listener: tokio::net::UnixListener,
		guard: Option<tangram_util::io::unix::Guard>,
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

/// Inspect causes only at a boundary where the whole operation is safe to repeat.
#[must_use]
pub fn is_unavailable(error: &tg::Error) -> bool {
	use std::error::Error as _;
	let mut current = Some(error);
	while let Some(error) = current {
		if let Some(kind) = error.kind() {
			return kind == tg::error::Kind::Unavailable;
		}
		current = error
			.source()
			.and_then(|source| source.downcast_ref::<tg::Error>());
	}
	false
}

/// Report an unavailable dependency when the request can be repeated safely.
#[must_use]
pub fn replayable_error(error: tg::Error, message: &str) -> tg::Error {
	if is_unavailable(&error) {
		return tg::error!(unavailable, !error, "{message}");
	}
	error
}

/// Retry an interrupted operation that can be repeated with the same arguments.
pub fn retry_unavailable<T>(error: tg::Error) -> tg::Result<ControlFlow<T, tg::Error>> {
	if is_unavailable(&error) {
		return Ok(ControlFlow::Continue(error));
	}
	Err(error)
}

/// Create a response for a request that does not match a route.
#[must_use]
pub fn not_found() -> http::Response<BoxBody> {
	http::Response::builder()
		.status(http::StatusCode::NOT_FOUND)
		.bytes("not found")
		.unwrap()
		.boxed_body()
}

/// Get the messages of a stream that a server forwards, ending the stream early if its connection closes unexpectedly, so that the reader opens it again.
pub fn until_closed<T>(
	stream: impl futures::Stream<Item = tg::Result<ControlFlow<T, tg::Error>>> + Send + 'static,
) -> BoxStream<'static, tg::Result<T>>
where
	T: Send + 'static,
{
	stream
		.scan((), |(), result| {
			let output = match result {
				Ok(ControlFlow::Break(message)) => Some(Ok(message)),
				Ok(ControlFlow::Continue(error)) => {
					tracing::warn!(error = %error.trace(), "the stream was interrupted");
					None
				},
				Err(error) => Some(Err(error)),
			};
			future::ready(output)
		})
		.boxed()
}

impl Server {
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
					.ok_or_else(|| tg::error!(%url, "invalid url"))?;
				let listener = tokio::net::TcpListener::bind(format!("{host}:{port}"))
					.await
					.map_err(|error| tg::error!(!error, "failed to bind"))?;
				Listener::Tcp(listener)
			},
			Some("https") => {
				#[cfg(not(feature = "tls"))]
				{
					return Err(tg::error!("tls is not enabled"));
				}
				#[cfg(feature = "tls")]
				{
					let host = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
					let port = url
						.port_or_known_default()
						.ok_or_else(|| tg::error!(%url, "invalid url"))?;
					let listener = tokio::net::TcpListener::bind(format!("{host}:{port}"))
						.await
						.map_err(|error| tg::error!(!error, "failed to bind"))?;
					Listener::Tcp(listener)
				}
			},
			Some("http+unix") => {
				let path = url.host().ok_or_else(|| tg::error!(%url, "invalid url"))?;
				let path = Path::new(path);
				let (listener, guard) = tangram_util::io::unix::bind_listener(path).map_err(
					|error| tg::error!(!error, path = %path.display(), "failed to bind"),
				)?;
				Listener::Unix {
					listener,
					guard: Some(guard),
				}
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
			_ => {
				return Err(tg::error!("invalid url"));
			},
		};
		Ok(listener)
	}

	pub async fn serve(
		&self,
		listener: Listener,
		config: crate::config::HttpListener,
		origin: Origin,
		stopper: Stopper,
	) {
		let mut connections = JoinSet::new();
		self.serve_with_connections(listener, config, origin, stopper, &mut connections)
			.await;
	}

	/// Serve the listener with the caller's set of connections, so that the caller can end the connections and wait for them.
	pub async fn serve_with_connections(
		&self,
		listener: Listener,
		config: crate::config::HttpListener,
		origin: Origin,
		stopper: Stopper,
		connections: &mut JoinSet<()>,
	) {
		#[cfg(not(feature = "tls"))]
		if matches!(config.url.scheme(), Some("https")) || config.tls.is_some() {
			tracing::error!(url = %config.url, "tls is not enabled");
			return;
		}
		#[cfg(feature = "tls")]
		let tls = if matches!(config.url.scheme(), Some("https")) {
			let Some(tls_config) = config.tls.as_ref() else {
				tracing::error!(url = %config.url, "missing tls configuration");
				return;
			};
			match Self::create_tls_acceptor(tls_config).await {
				Ok(tls) => Some(tls),
				Err(error) => {
					tracing::error!(
						error = %error.trace(),
						url = %config.url,
						"failed to create the TLS acceptor"
					);
					return;
				},
			}
		} else {
			None
		};

		// Get the connection options.
		let idle_timeout = self.http_idle_timeout();
		let http2 = self.config.http.http2;

		// Create the active connections counter.
		let active_connections = opentelemetry::global::meter("tangram_http")
			.i64_up_down_counter("http.connections.active")
			.with_description("Number of active HTTP connections")
			.build();

		loop {
			// Accept a new connection.
			let accept = async {
				let stream = match &listener {
					Listener::Tcp(listener) => {
						let (stream, _) = listener.accept().await?;
						stream.set_nodelay(true)?;
						Stream::Tcp(stream)
					},
					Listener::Unix { listener, .. } => Stream::Unix(listener.accept().await?.0),
					#[cfg(feature = "vsock")]
					Listener::Vsock(listener) => Stream::Vsock(listener.accept().await?.0),
				};
				Ok::<_, std::io::Error>(stream)
			};
			let stream = tokio::select! {
				biased;
				() = stopper.wait() => break,
				Some(_) = connections.join_next() => continue,
				result = accept => match result {
					Ok(stream) => stream,
					Err(error) => {
						tracing::error!(?error, "failed to accept a connection");
						continue;
					},
				},
			};

			// Spawn a task to serve the connection.
			let guard = {
				active_connections.add(1, &[]);
				let active_connections = active_connections.clone();
				std::mem::DropGuard::new((), move |()| {
					active_connections.add(-1, &[]);
				})
			};
			connections.spawn({
				let server = self.clone();
				let stopper = stopper.clone();
				#[cfg(feature = "tls")]
				let tls = tls.clone();
				async move {
					match stream {
						Stream::Stdio(stream) => {
							let client = Client::Stream;
							let service = server.service(origin, client, stopper.clone());
							server
								.serve_connection(stream, service, idle_timeout, http2, stopper)
								.await;
						},
						Stream::Tcp(stream) => {
							let client = Client::Tcp;
							let service = server.service(origin, client, stopper.clone());
							#[cfg(feature = "tls")]
							if let Some(tls) = tls {
								let result = tokio::select! {
									() = stopper.wait() => return,
									result = tls.accept(stream) => result,
								};
								match result {
									Ok(stream) => {
										server
											.serve_connection(
												stream,
												service,
												idle_timeout,
												http2,
												stopper,
											)
											.await;
									},
									Err(error) => {
										tracing::error!(
											?error,
											"failed to perform the TLS handshake"
										);
									},
								}
							} else {
								server
									.serve_connection(stream, service, idle_timeout, http2, stopper)
									.await;
							}
							#[cfg(not(feature = "tls"))]
							server
								.serve_connection(stream, service, idle_timeout, http2, stopper)
								.await;
						},
						Stream::Unix(stream) => {
							// Refuse a connection whose peer's credentials cannot be read, so that every Unix client carries its credentials.
							let credentials = match unix_credentials(&stream) {
								Ok(credentials) => credentials,
								Err(error) => {
									tracing::error!(
										?error,
										"failed to get the credentials of the peer"
									);
									return;
								},
							};
							let client = Client::Unix(credentials);
							let service = server.service(origin, client, stopper.clone());
							server
								.serve_connection(stream, service, idle_timeout, http2, stopper)
								.await;
						},
						#[cfg(feature = "vsock")]
						Stream::Vsock(stream) => {
							let client = Client::Stream;
							let service = server.service(origin, client, stopper.clone());
							server
								.serve_connection(stream, service, idle_timeout, http2, stopper)
								.await;
						},
					}
					drop(guard);
				}
			});
		}

		// Refuse new connections before waiting for the existing ones to close.
		drop(listener);
		tracing::info!("stopped listening on {}", config.url);

		// Wait for all connections to finish.
		while connections.join_next().await.is_some() {}
	}

	fn service(&self, origin: Origin, client: Client, stopper: Stopper) -> Service {
		let builder = tower::ServiceBuilder::new()
			.layer(tangram_http::layer::metrics::MetricsLayer::new())
			.layer(tangram_http::layer::tracing::TracingLayer::new())
			.map_response(|response: http::Response<BoxBody>| {
				if response.status() == http::StatusCode::REQUEST_TIMEOUT {
					request_timeout_response()
				} else {
					response
				}
			})
			.layer(tower_http::timeout::TimeoutLayer::with_status_code(
				http::StatusCode::REQUEST_TIMEOUT,
				self.config.http.request_timeout,
			))
			.layer(tangram_http::layer::compression::RequestDecompressionLayer)
			.layer(
				tangram_http::layer::coalescing::ResponseCoalescingLayer::new(
					self.config.http.coalescing_target_size,
				),
			)
			.layer(
				tangram_http::layer::compression::ResponseCompressionLayer::new(
					|accept_encoding, parts, _| {
						let has_content_length =
							parts.headers.get(http::header::CONTENT_LENGTH).is_some();
						let is_sync = parts.headers.get(http::header::CONTENT_TYPE).is_some_and(
							|content_type| {
								matches!(content_type.to_str(), Ok(tg::sync::CONTENT_TYPE))
							},
						);
						if (has_content_length || is_sync)
							&& accept_encoding.is_some_and(|accept_encoding| {
								accept_encoding.preferences.iter().any(|preference| {
									preference.encoding == tangram_http::header::content_encoding::ContentEncoding::Zstd
								})
							}) {
							Some((tangram_http::body::compression::Algorithm::Zstd, 3))
						} else {
							None
						}
					},
				),
			);

		Service::new(builder.service_fn({
			let server = self.clone();
			move |mut request: http::Request<BoxBody>| {
				let client = client.clone();
				let origin = origin;
				let server = server.clone();
				let stopper = stopper.clone();
				async move {
					// Insert the max arg length, so that the request parser can bound the arg in the body.
					let max_length =
						tangram_http::body::arg::MaxLength(server.config.http.max_arg_length);
					request.extensions_mut().insert(max_length);

					// Only the checkpoint API may keep serving requests during shutdown.
					let ordinary = server.checkpoints.is_some() && matches!(origin, Origin::Host)
						&& !request.uri().path().starts_with("/checkpoints/");
					let stopper = if ordinary { server.requests.clone() } else { stopper };
					let context = Context {
						billing_ready: false,
						client: Some(client),
						id: None,
						local_process_control: false,
						origin,
						principal: tg::Principal::Anonymous,
						process: None,
						sandbox: None,
						stopper: Some(stopper),
						token: None,
					};
					let response = server.handle_request(request, context);
					let response = if ordinary {
						tokio::select! {
							biased;
							() = server.requests.wait() => shutdown_response(),
							response = response => response.map(|body| BoxBody::with_stream(body.into_stream().take_until(server.requests.wait()))),
						}
					} else {
						response.await
					};
					Ok::<_, !>(response)
				}
			}
		}))
	}

	pub(crate) async fn serve_stream<S>(&self, stream: S, origin: Origin, stopper: Stopper)
	where
		S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
	{
		let client = Client::Stream;
		let service = self.service(origin, client, stopper.clone());
		let idle_timeout = self.http_idle_timeout();
		let http2 = self.config.http.http2;
		self.serve_connection(stream, service, idle_timeout, http2, stopper)
			.await;
	}

	fn http_idle_timeout(&self) -> Duration {
		self.config.http.idle_timeout
	}

	async fn serve_connection<S, T>(
		&self,
		stream: S,
		service: T,
		idle_timeout: Duration,
		http2: tangram_http::http2::Config,
		stopper: Stopper,
	) where
		S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
		T: tower::Service<http::Request<BoxBody>, Response = http::Response<BoxBody>, Error = !>
			+ Clone
			+ Send
			+ 'static,
		T::Future: Send + 'static,
	{
		let idle = tangram_http::idle::Idle::new(idle_timeout);
		let executor = hyper_util::rt::TokioExecutor::new();
		let mut builder = hyper_util::server::conn::auto::Builder::new(executor);
		builder
			.http2()
			.adaptive_window(false)
			.initial_connection_window_size(http2.connection_window_size)
			.initial_stream_window_size(http2.stream_window_size)
			.max_concurrent_streams(http2.max_concurrent_streams)
			.max_pending_accept_reset_streams(None)
			.max_local_error_reset_streams(None);
		let service = service
			.map_request(|request: http::Request<hyper::body::Incoming>| request.boxed_body())
			.map_future({
				let idle = idle.clone();
				move |future: T::Future| {
					let token = idle.token();
					async move {
						let response = future.await?;
						let response = response.map(move |body| {
							BoxBody::new(tangram_http::idle::Body::new(token, body).map_err(
								|error| {
									tracing::error!(?error, "response body error");
									error
								},
							))
						});
						Ok::<_, !>(response)
					}
				}
			});
		let service = hyper_util::service::TowerToHyperService::new(service);
		let stream = hyper_util::rt::TokioIo::new(stream);
		let connection = builder.serve_connection_with_upgrades(stream, service);

		// Cancel requests and streams on shutdown, including connections already closing for idleness.
		tokio::pin!(connection);
		let result = tokio::select! {
			biased;
			() = stopper.wait() => return,
			result = &mut connection => result,
			() = idle.wait() => {
				connection.as_mut().graceful_shutdown();
				let result = tokio::select! {
					() = stopper.wait() => return,
					result = connection => result,
				};
				crate::checkpoint!(self, "http.connection.idle").await;
				result
			},
		};
		result
			.inspect_err(|error| {
				tracing::trace!(?error, "connection failed");
			})
			.ok();
	}

	#[cfg(feature = "tls")]
	pub(crate) async fn create_tls_acceptor(
		config: &crate::config::HttpTls,
	) -> tg::Result<tokio_rustls::TlsAcceptor> {
		let certificates = tokio::fs::read(&config.certificate)
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					path = %config.certificate.display(),
					"failed to read the certificate file"
				)
			})?;
		let certificates = {
			let mut reader = std::io::BufReader::new(certificates.as_slice());
			rustls_pemfile::certs(&mut reader)
				.collect::<Result<Vec<_>, _>>()
				.map_err(|error| {
					tg::error!(
						!error,
						path = %config.certificate.display(),
						"failed to parse the certificate file"
					)
				})?
		};
		if certificates.is_empty() {
			return Err(tg::error!(
				path = %config.certificate.display(),
				"missing certificates in the certificate file"
			));
		}

		let private_key = tokio::fs::read(&config.key).await.map_err(|error| {
			tg::error!(
				!error,
				path = %config.key.display(),
				"failed to read the private key file"
			)
		})?;
		let private_key = {
			let mut reader = std::io::BufReader::new(private_key.as_slice());
			rustls_pemfile::private_key(&mut reader)
				.map_err(|error| {
					tg::error!(
						!error,
						path = %config.key.display(),
						"failed to parse the private key file"
					)
				})?
				.ok_or_else(|| {
					tg::error!(
						path = %config.key.display(),
						"missing private key in the private key file"
					)
				})?
		};

		let mut config = rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
			rustls::crypto::aws_lc_rs::default_provider(),
		))
		.with_safe_default_protocol_versions()
		.map_err(|error| tg::error!(!error, "failed to create the tls config"))?
		.with_no_client_auth()
		.with_single_cert(certificates, private_key)
		.map_err(|error| tg::error!(!error, "failed to create the tls config"))?;
		config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

		let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));

		Ok(acceptor)
	}

	#[tracing::instrument(
		fields(id, method, origin, path),
		level = "trace",
		name = "request",
		skip_all
	)]
	async fn handle_request(
		&self,
		request: http::Request<BoxBody>,
		mut context: Context,
	) -> http::Response<BoxBody> {
		let id = tg::id::ENCODING.encode(uuid::Uuid::now_v7().as_bytes());
		context.id = Some(id.clone());

		let span = tracing::Span::current();
		span.record("id", id.as_str());
		span.record("method", request.method().as_str());
		span.record("origin", tracing::field::debug(&context.origin));
		span.record("path", request.uri().path());

		let method = request.method().clone();
		let path = request.uri().path().to_owned();

		// Authenticate, verifying a runner's claim to act for one of its processes.
		let token = request.token(None).map(str::to_owned);
		let process = request
			.headers()
			.get(tg::process::PROCESS_HEADER)
			.map(|value| {
				value
					.to_str()
					.ok()
					.and_then(|value| value.parse::<tg::process::Id>().ok())
					.ok_or_else(|| tg::error!(argument, "failed to parse the process header"))
			})
			.transpose();
		let sandbox = request
			.headers()
			.get(tg::sandbox::SANDBOX_HEADER)
			.map(|value| {
				value
					.to_str()
					.ok()
					.and_then(|value| value.parse::<tg::sandbox::Id>().ok())
					.ok_or_else(|| tg::error!(argument, "failed to parse the sandbox header"))
			})
			.transpose();
		let result = match (process, sandbox) {
			(Ok(process), Ok(sandbox)) => self
				.components
				.authentication
				.authenticate_with_claim(
					self,
					&context,
					token.as_deref(),
					process.clone(),
					sandbox.clone(),
				)
				.await
				.map(|authentication| (authentication, process, sandbox)),
			(Err(error), _) | (_, Err(error)) => Err(error),
		};
		context.token = token;

		// A failed authentication precedes dispatch, so even a non-idempotent request can be repeated.
		let authentication = match result {
			Ok(authentication) => authentication,
			Err(error) => {
				let error = replayable_error(error, "failed to authenticate the request");
				return request_error_response(&error);
			},
		};
		let (authentication, process, sandbox) = authentication;
		context.billing_ready = authentication.billing_ready.unwrap_or(false);
		context.principal = authentication.principal;
		context.process = process;
		context.sandbox = sandbox;

		let session = self.session(&context);

		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		let response = match (method, path_components.as_slice()) {
			(_, ["get" | "resolve", ..]) => {
				session.server.components.get.request(&session, request)
			},
			(_, ["check", ..]) => session.server.components.check.request(&session, request),
			(http::Method::POST, ["checkin"]) => session
				.server
				.components
				.checkin
				.checkin_request(&session, request),
			(_, ["checkout", ..]) => session
				.server
				.components
				.checkout
				.request(&session, request),
			(_, ["checkpoints", ..]) => session
				.server
				.components
				.checkpoint
				.request(&session, request),
			(_, ["clean", ..]) => session.server.components.clean.request(&session, request),
			(_, ["clock", ..]) => session.server.components.clock.request(&session, request),
			(_, ["document", ..]) => session
				.server
				.components
				.document
				.request(&session, request),
			(_, ["format", ..]) => session.server.components.format.request(&session, request),
			(_, ["grant" | "revoke"] | ["grants", ..]) => {
				session.server.components.grant.request(&session, request)
			},
			(_, ["groups", ..]) => session.server.components.group.request(&session, request),
			(_, ["secrets", ..]) => session.server.components.secret.request(&session, request),
			(_, ["health", ..]) => session.server.components.health.request(&session, request),
			(_, ["index"]) => session.server.components.indexer.request(&session, request),
			(_, ["list", ..]) => session.server.components.list.request(&session, request),
			(
				_,
				[
					"logins" | "login" | "user" | "logout" | "oauth" | "users",
					..,
				],
			) => session.server.components.user.request(&session, request),
			(_, ["tokens", ..]) => session.server.components.token.request(&session, request),
			(_, ["lsp"]) => session.server.components.lsp.request(&session, request),
			(_, ["match", ..]) => session.server.components.match_.request(&session, request),
			(_, ["modules", ..]) => session.server.components.module.request(&session, request),
			(_, ["objects", ..]) => session.server.components.object.request(&session, request),
			(_, ["organizations", ..]) => session
				.server
				.components
				.organization
				.request(&session, request),
			(_, ["processes", ..]) => session.server.components.process.request(&session, request),
			(_, ["pull", ..]) => session.server.components.pull.request(&session, request),
			(_, ["push", ..]) => session.server.components.push.request(&session, request),
			(_, ["read", ..]) => session.server.components.read.request(&session, request),
			(_, ["remotes", ..]) => session.server.components.remote.request(&session, request),
			(_, ["runners", ..]) => session.server.components.runner.request(&session, request),
			(_, ["sandboxes", ..]) => session.server.components.sandbox.request(&session, request),
			(_, ["sync", ..]) => session.server.components.sync.request(&session, request),
			(_, ["tags", ..]) => session.server.components.tag.request(&session, request),
			(_, ["watches", ..]) => session.server.components.watch.request(&session, request),
			(_, ["whoami"]) => session.server.components.whoami.request(&session, request),
			(_, ["webhooks", "stripe"]) => {
				session.server.components.billing.request(&session, request)
			},
			(_, ["write", ..]) => session.server.components.write.request(&session, request),
			(_, _) => future::ok(not_found()).boxed(),
		}
		.await;

		// Handle an error.
		let mut response = response.unwrap_or_else(|error| {
			tracing::error!(error = %error.trace());
			request_error_response(&error)
		});

		// Add the request ID to the response.
		let key = http::HeaderName::from_static("x-tg-request-id");
		let value = http::HeaderValue::from_str(&id).unwrap();
		response.headers_mut().insert(key, value);

		response
	}
}

impl Session {
	pub fn stream_response<T>(
		&self,
		accept: Option<&mime::Mime>,
		tangram_content_type: &str,
		stream: impl futures::Stream<Item = tg::Result<T>> + Send + 'static,
	) -> tg::Result<http::Response<BoxBody>>
	where
		T: tangram_serialize::Serialize + Send + 'static,
		tangram_http::sse::Event: TryFrom<T, Error = tg::Error>,
	{
		self.stream_response_with_header(accept, tangram_content_type, None::<&()>, stream)
	}

	pub fn stream_response_with_header<T, H>(
		&self,
		accept: Option<&mime::Mime>,
		tangram_content_type: &str,
		header: Option<&H>,
		stream: impl futures::Stream<Item = tg::Result<T>> + Send + 'static,
	) -> tg::Result<http::Response<BoxBody>>
	where
		H: deser::Serialize + tangram_serialize::Serialize,
		T: tangram_serialize::Serialize + Send + 'static,
		tangram_http::sse::Event: TryFrom<T, Error = tg::Error>,
	{
		let encoding = Encoding::from_accept(accept, tangram_content_type)
			.map_err(|error| tg::error!(argument, !error, "invalid accept type"))?;
		let content_type = encoding.content_type(tangram_content_type);
		let mut body = encoding.encode(stream.boxed(), self.server.config.sync.max_frame_size);
		if let Some(header) = header {
			body = tangram_http::body::header::set(body, header, encoding.serialization())
				.map_err(|error| tg::error!(!error, "failed to serialize the header"))?;
		}
		let response = http::Response::builder()
			.header(http::header::CONTENT_TYPE, content_type.to_string())
			.body(body)
			.unwrap();
		Ok(response)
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

fn shutdown_response() -> http::Response<BoxBody> {
	error_response(
		http::StatusCode::SERVICE_UNAVAILABLE,
		&tg::error!(unavailable, "the server is shutting down"),
	)
}

fn request_timeout_response() -> http::Response<BoxBody> {
	error_response(
		http::StatusCode::REQUEST_TIMEOUT,
		&tg::error!("the request timed out"),
	)
}

fn request_error_response(error: &tg::Error) -> http::Response<BoxBody> {
	let status = match error.kind() {
		Some(tg::error::Kind::Argument) => http::StatusCode::BAD_REQUEST,
		Some(tg::error::Kind::Internal) | None => http::StatusCode::INTERNAL_SERVER_ERROR,
		Some(tg::error::Kind::Missing) => http::StatusCode::NOT_FOUND,
		Some(tg::error::Kind::Unauthenticated) => http::StatusCode::UNAUTHORIZED,
		Some(tg::error::Kind::Unauthorized) => http::StatusCode::FORBIDDEN,
		Some(tg::error::Kind::Unavailable) => http::StatusCode::SERVICE_UNAVAILABLE,
	};
	error_response(status, error)
}

fn error_response(status: http::StatusCode, error: &tg::Error) -> http::Response<BoxBody> {
	let bytes = tangram_util::json::to_vec(&error.to_data_or_id()).unwrap();
	http::Response::builder()
		.status(status)
		.header(http::header::CONTENT_TYPE, "application/json")
		.bytes(bytes)
		.unwrap()
		.boxed_body()
}

// Get the uid, the gid, and the supplementary groups of the process at the other end of a Unix socket.
#[cfg(target_os = "linux")]
fn unix_credentials(stream: &tokio::net::UnixStream) -> std::io::Result<Credentials> {
	use std::os::fd::AsRawFd as _;

	// Get the uid and the gid.
	let credentials = stream.peer_cred()?;
	let uid = credentials.uid();
	let gid = credentials.gid();

	// Get the supplementary groups, growing the buffer until it is large enough.
	const SO_PEERGROUPS: libc::c_int = 59;
	let fd = stream.as_raw_fd();
	let mut groups = vec![0 as libc::gid_t; 64];
	loop {
		let mut length = libc::socklen_t::try_from(groups.len() * size_of::<libc::gid_t>())
			.map_err(std::io::Error::other)?;
		// SAFETY: The buffer is valid for writes of the length that is passed.
		let ret = unsafe {
			libc::getsockopt(
				fd,
				libc::SOL_SOCKET,
				SO_PEERGROUPS,
				groups.as_mut_ptr().cast(),
				&raw mut length,
			)
		};
		if ret == 0 {
			groups.truncate(length as usize / size_of::<libc::gid_t>());
			break;
		}
		let error = std::io::Error::last_os_error();
		if error.raw_os_error() != Some(libc::ERANGE) {
			return Err(error);
		}
		let len = (length as usize / size_of::<libc::gid_t>()).max(groups.len() * 2);
		groups.resize(len, 0);
	}

	let credentials = Credentials { gid, groups, uid };

	Ok(credentials)
}

// Get the uid, the gid, and the supplementary groups of the process at the other end of a Unix socket.
#[cfg(target_os = "macos")]
fn unix_credentials(stream: &tokio::net::UnixStream) -> std::io::Result<Credentials> {
	use std::os::fd::AsRawFd as _;

	// Get the credentials, whose first group is the effective gid.
	let fd = stream.as_raw_fd();
	// SAFETY: The struct is plain data, for which zeroes are valid.
	let mut xucred: libc::xucred = unsafe { std::mem::zeroed() };
	let mut length =
		libc::socklen_t::try_from(size_of::<libc::xucred>()).map_err(std::io::Error::other)?;
	// SAFETY: The struct is valid for writes of the length that is passed.
	let ret = unsafe {
		libc::getsockopt(
			fd,
			libc::SOL_LOCAL,
			libc::LOCAL_PEERCRED,
			(&raw mut xucred).cast(),
			&raw mut length,
		)
	};
	if ret != 0 {
		return Err(std::io::Error::last_os_error());
	}
	if xucred.cr_version != libc::XUCRED_VERSION {
		return Err(std::io::Error::other("invalid peer credentials version"));
	}
	let count = usize::try_from(xucred.cr_ngroups)
		.map_err(std::io::Error::other)?
		.min(xucred.cr_groups.len());
	let Some((gid, groups)) = xucred.cr_groups[..count].split_first() else {
		return Err(std::io::Error::other("missing the peer's groups"));
	};
	let credentials = Credentials {
		gid: *gid,
		groups: groups.to_vec(),
		uid: xucred.cr_uid,
	};

	Ok(credentials)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_replayable_operations_promote_an_unavailable_cause() {
		let source = tg::error!(unavailable, "the database is unavailable");
		let error = tg::error!(!source, "failed to read a token");
		assert_eq!(
			request_error_response(&error).status(),
			http::StatusCode::INTERNAL_SERVER_ERROR
		);
		let source = error.clone();
		let denied = tg::error!(unauthorized, !source, "denied");
		let error = replayable_error(error, "failed to authenticate the request");
		assert_eq!(
			request_error_response(&error).status(),
			http::StatusCode::SERVICE_UNAVAILABLE
		);
		assert!(retry_unavailable::<()>(denied).is_err());
		let source = tg::error!(unavailable, "the database is unavailable");
		let error = tg::error!(!source, "failed to open the stream");
		assert!(matches!(
			retry_unavailable::<()>(error),
			Ok(ControlFlow::Continue(_))
		));
		assert!(retry_unavailable::<()>(tg::error!("missing the process")).is_err());
	}

	#[tokio::test]
	async fn error_responses_preserve_inline_errors_and_ids() {
		for error in [
			tg::error!(argument, "invalid input"),
			tg::Error::with_id(tg::error::Id::new(b"error")),
		] {
			let response = request_error_response(&error);
			let expected = if error.state().stored() {
				http::StatusCode::INTERNAL_SERVER_ERROR
			} else {
				http::StatusCode::BAD_REQUEST
			};
			assert_eq!(response.status(), expected);
			assert_eq!(
				response.headers()[http::header::CONTENT_TYPE],
				"application/json"
			);
			let decoded = response.json::<tg::Error>().await.unwrap();
			assert_eq!(decoded.id(), error.id());
			assert_eq!(decoded.state().stored(), error.state().stored());
		}
	}

	#[cfg(not(feature = "tls"))]
	#[tokio::test]
	async fn listen_rejects_https_without_tls_feature() {
		let url = "https://127.0.0.1:0".parse().unwrap();
		let Err(error) = Server::listen(&url).await else {
			panic!("expected https listener to be rejected without the tls feature");
		};
		assert_eq!(error.to_string(), "tls is not enabled");
	}
	#[tokio::test]
	async fn a_forwarded_stream_ends_early_after_its_connection_closes() {
		let stream = futures::stream::iter([
			Ok(ControlFlow::Break(1)),
			Ok(ControlFlow::Continue(tg::error!("the connection closed"))),
			Ok(ControlFlow::Break(2)),
		]);
		let mut stream = super::until_closed(stream);
		assert_eq!(stream.next().await.unwrap().unwrap(), 1);
		assert!(stream.next().await.is_none());
	}
}
