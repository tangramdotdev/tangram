use {
	crate::{
		Cli,
		server::{Action, Stop, server_manager_hint},
	},
	tangram_client::prelude::*,
};

impl Cli {
	pub async fn client(&mut self) -> tg::Result<tg::Client> {
		// If the client has already been created, then return it.
		if let Some(client) = self.client.clone() {
			return Ok(client);
		}

		// Connect to the server, and start a local server if none is running and start is enabled.
		let start = self
			.args
			.start
			.get()
			.or_else(|| self.config.as_ref()?.client.as_ref()?.start)
			.unwrap_or(false);
		let client = if start {
			self.client_with_start().await?
		} else {
			self.client_without_start().await?
		};

		if self.health.is_none() {
			let arg = tg::health::Arg {
				fields: Some(vec!["version".to_owned(), "diagnostics".to_owned()]),
			};
			let health = client
				.health(arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the health"))?;
			self.health.replace(health);
		}
		if !self.args.quiet.get()
			&& let Some(server_version) = self
				.health
				.as_ref()
				.and_then(|health| health.version.as_ref())
			&& *server_version != self.version
		{
			let diagnostic = tg::Diagnostic {
				location: None,
				message: format!(
					"the server version ({server_version}) differs from the CLI version ({}); restart the server to use the installed version",
					self.version
				),
				severity: tg::diagnostic::Severity::Warning,
			};
			self.print_diagnostic(tg::Referent::with_node(diagnostic))
				.await;
		}
		if !self.args.quiet.get()
			&& let Some(diagnostics) = self
				.health
				.as_ref()
				.and_then(|health| health.diagnostics.clone())
		{
			for diagnostic in diagnostics {
				let diagnostic: tg::Diagnostic = diagnostic.try_into()?;
				let diagnostic = tg::Referent::with_node(diagnostic);
				self.print_diagnostic(diagnostic).await;
			}
		}

		// Set the client.
		self.client.replace(client.clone());

		Ok(client)
	}

	async fn client_without_start(&mut self) -> tg::Result<tg::Client> {
		let client = self.create_client()?;
		if let Err(error) = client.connect().await {
			// Report that no server is running, with a hint for how to start one, if the server is local and nothing is listening.
			if is_local(&client) && is_absent(&client) {
				let manager = self
					.server_manager()
					.filter(|manager| *manager != tg::server::Manager::Cli);
				let hint = server_manager_hint(manager, Action::Start);
				return Err(tg::error!(
					!error,
					%hint,
					url = %client.url(),
					"no server is running"
				));
			}
			return Err(tg::error!(!error, url = %client.url(), "failed to connect to the server"));
		}
		Ok(client)
	}

	async fn client_with_start(&mut self) -> tg::Result<tg::Client> {
		let client = self.create_client()?;
		let local = is_local(&client);
		match client.connect().await {
			Ok(()) => (),
			Err(error) => {
				if !local {
					return Err(
						tg::error!(!error, url = %client.url(), "failed to connect to the server"),
					);
				}
				self.spawn_server(&client).await.map_err(
					|error| tg::error!(!error, url = %client.url(), "failed to start the server"),
				)?;
			},
		}

		if local {
			let arg = tg::health::Arg {
				fields: Some(vec!["version".to_owned(), "diagnostics".to_owned()]),
			};
			let health = client
				.health(arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the health"))?;
			let server_version = health.version.clone();
			self.health.replace(health);
			if let Some(server_version) =
				server_version.filter(|server_version| *server_version != self.version)
			{
				// Stop the server if `tangram server start` started it, and otherwise leave it running, so that the version mismatch warning is printed.
				client.disconnect().await;
				let stop = self.try_stop_server().await?;

				// Start the server again if it stopped.
				if let Stop::Stopped = stop {
					if !self.args.quiet.get() {
						let diagnostic = tg::Diagnostic {
							location: None,
							message: format!(
								"the server version ({server_version}) differs from the CLI version ({}); restarting the local server",
								self.version
							),
							severity: tg::diagnostic::Severity::Warning,
						};
						self.print_diagnostic(tg::Referent::with_node(diagnostic))
							.await;
					}
					self.spawn_server(&client).await.map_err(
						|error| tg::error!(!error, url = %client.url(), "failed to start the server"),
					)?;
					self.health.take();
				}
			}
		}

		Ok(client)
	}

	pub fn create_client(&self) -> tg::Result<tg::Client> {
		// Get the url.
		let url = self
			.args
			.url
			.clone()
			.or_else(|| {
				self.config
					.as_ref()
					.and_then(|config| config.client.as_ref())
					.and_then(|client| client.url.clone())
			})
			.or_else(|| {
				self.config
					.as_ref()
					.and_then(|config| config.http.as_ref())
					.and_then(|http| http.listeners.as_ref())
					.and_then(|listeners| listeners.first())
					.and_then(|listener| listener.url.clone())
			})
			.map_or_else(
				|| {
					let path = self.server_directory_path()?.join("socket");
					let path = path.to_str().unwrap();
					let url = tangram_uri::Uri::builder()
						.scheme("http+unix")
						.authority(path)
						.path("")
						.build()
						.unwrap();
					Ok::<_, tg::Error>(url)
				},
				Ok,
			)?;

		// Get the token.
		let token = self.user_token();

		// Get the HTTP options.
		let http = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.http)
			.map(crate::config::resolve_client_http)
			.transpose()?
			.unwrap_or_default();

		// Get the reconnect options.
		let reconnect = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.reconnect)
			.map(crate::config::resolve_client_reconnect)
			.transpose()?
			.unwrap_or_else(|| tg::Arg::default().reconnect);

		// Get the retry options.
		let retry = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.retry)
			.map(crate::config::resolve_client_retry)
			.transpose()?
			.unwrap_or_else(|| tg::Arg::default().retry);

		// Get the pool options.
		let pool = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.pool.as_ref())
			.map_or_else(
				|| tg::Arg::default().pool,
				crate::config::resolve_client_pool,
			);

		// Get the process options.
		let process = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.process)
			.map_or_default(crate::config::resolve_client_process);

		// Get the progress options.
		let progress = self.progress_config();

		// Get the sandbox options.
		let sandbox = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.sandbox)
			.map_or_default(crate::config::resolve_client_sandbox);

		// Get the stream retry options.
		let stream_retry = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.stream_retry)
			.map_or_else(
				|| tg::Arg::default().stream_retry,
				crate::config::resolve_client_stream_retry,
			);

		// Get the sync options.
		let sync = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.sync)
			.map_or_default(crate::config::resolve_client_sync);

		// Get the value options.
		let value = self
			.config
			.as_ref()
			.and_then(|config| config.client.as_ref())
			.and_then(|client| client.value)
			.map_or_default(crate::config::resolve_client_value);

		let arg = tg::Arg {
			url: Some(url),
			version: Some(self.version.clone()),
			token,
			http,
			pool,
			process,
			progress,
			reconnect,
			retry,
			sandbox,
			stream_retry,
			sync,
			value,
		};

		let client = tg::Client::new(arg)?;

		Ok(client)
	}

	#[must_use]
	pub fn user_token(&self) -> Option<String> {
		if let Some(token) = self.args.token.clone() {
			return Some(token);
		}
		self.config.as_ref().and_then(|config| config.token.clone())
	}

	pub fn write_token(&self, token: String) -> tg::Result<()> {
		let mut config = self.read_config_for_write()?;
		config.token = Some(token);
		self.write_config(&config)?;
		Ok(())
	}

	pub fn delete_token(&self) -> tg::Result<()> {
		let mut config = self.read_config_for_write()?;
		if config.token.take().is_some() {
			self.write_config(&config)?;
		}
		Ok(())
	}
}

/// Check whether nothing is listening at the client's URL, as opposed to a server that the client cannot reach, such as one whose socket the user may not access.
fn is_absent(client: &tg::Client) -> bool {
	if client.url().scheme() != Some("http+unix") {
		return true;
	}
	let Some(path) = client.url().host() else {
		return true;
	};
	match std::fs::symlink_metadata(path) {
		Ok(_) => (),
		Err(error) => return error.kind() == std::io::ErrorKind::NotFound,
	}
	std::os::unix::net::UnixStream::connect(path)
		.is_err_and(|error| error.kind() == std::io::ErrorKind::ConnectionRefused)
}

/// Check whether the client's server is local, so that the CLI can start it.
fn is_local(client: &tg::Client) -> bool {
	client.url().scheme() == Some("http+unix")
		|| matches!(client.url().host_raw(), Some("localhost" | "0.0.0.0"))
}
