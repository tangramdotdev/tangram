use {
	crate::{
		Context, Server,
		context::{Client, Credentials},
		fs::{Filesystem, Mount, Root},
	},
	futures::{Stream, stream::BoxStream},
	std::{
		ops::ControlFlow,
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
	tokio::io::{AsyncBufRead, AsyncRead, AsyncWrite},
};

mod checkpoint;
mod clock;
mod grant;
mod group;
mod module;
mod object;
mod organization;
mod process;
mod remote;
mod runner;
mod sandbox;
mod secret;
mod tag;
mod token;
mod user;
mod watch;

#[derive(Clone)]
pub struct Session {
	pub context: Context,
	pub server: Server,
}

impl Session {
	#[must_use]
	pub fn new(server: Server, context: Context) -> Self {
		Self { context, server }
	}

	/// Get the client's view of the filesystem, or fail if the client may not name paths.
	pub fn filesystem(&self) -> tg::Result<Filesystem> {
		let store_paths = vec![self.server.checkout_path(), self.server.store_path()];

		// Act as the server on the host for the server itself, which names a sandbox's store at the sandbox's path of the store if it acts for a sandbox.
		let Some(client) = &self.context.client else {
			let filesystem = Filesystem::host(None).with_server_store_paths(store_paths);
			let sandbox = self
				.server
				.try_get_request_origin_sandbox(self.context.origin)
				.ok()
				.flatten()
				.and_then(|sandbox| sandbox.sandbox.clone());
			let Some(sandbox) = sandbox else {
				return Ok(filesystem);
			};
			let filesystem = filesystem
				.with_store_alias(sandbox.guest_store_path(), self.server.checkout_path());
			return Ok(filesystem);
		};

		// Resolve the paths of a client in a sandbox in the sandbox's root.
		if matches!(self.context.origin, crate::Origin::Sandbox(_)) {
			let sandbox = self
				.server
				.try_get_request_origin_sandbox(self.context.origin)?
				.ok_or_else(|| tg::error!("failed to find the origin sandbox"))?;
			let id = sandbox.id.clone();
			let sandbox = sandbox
				.sandbox
				.clone()
				.ok_or_else(|| tg::error!(%id, "failed to get the origin sandbox"))?;

			// Act with the credentials of a client on a unix socket, which are the host's credentials of the process in the sandbox, and act as the server for a client on another connection, which only the sandbox can reach, because the sandbox's root confines it to the sandbox's own files.
			let credentials = match client {
				Client::Stream | Client::Tcp => None,
				Client::Unix(credentials) => Self::filesystem_credentials(credentials)?,
			};

			let root = Self::sandbox_root(&sandbox)?;
			let filesystem = Filesystem::new(credentials, root)
				.with_server_store_paths(store_paths)
				.with_store_alias(sandbox.guest_store_path(), self.server.checkout_path());
			return Ok(filesystem);
		}

		// Refuse a client on the host that is not connected to the server's unix socket, which has no credentials.
		let Client::Unix(credentials) = client else {
			return Err(tg::error!(
				"a client that is not connected to the server's unix socket cannot name paths"
			));
		};
		let credentials = Self::filesystem_credentials(credentials)?;
		let filesystem = Filesystem::host(credentials).with_server_store_paths(store_paths);

		Ok(filesystem)
	}

	/// Get the path at which the client names a path in the server's store, which is the path in the store of the client's sandbox for a client in a sandbox.
	pub fn client_path(&self, path: &Path) -> tg::Result<PathBuf> {
		let Some(sandbox) = self
			.server
			.try_get_request_origin_sandbox(self.context.origin)?
		else {
			return Ok(path.to_owned());
		};
		let id = sandbox.id.clone();
		let sandbox = sandbox
			.sandbox
			.clone()
			.ok_or_else(|| tg::error!(%id, "failed to get the origin sandbox"))?;
		let guest_store = sandbox.guest_store_path();
		for store in [self.server.checkout_path(), self.server.store_path()] {
			if let Ok(rest) = path.strip_prefix(&store) {
				return Ok(guest_store.join(rest));
			}
		}
		Ok(path.to_owned())
	}

	// Get the credentials with which to act for a client with credentials, which are none to act as the server for a client with the server's uid, and the client's for another user if the server runs as root.
	fn filesystem_credentials(credentials: &Credentials) -> tg::Result<Option<Credentials>> {
		// SAFETY: This call has no preconditions.
		let uid = unsafe { libc::geteuid() };
		if credentials.uid == uid {
			return Ok(None);
		}
		if uid != 0 {
			return Err(tg::error!(
				uid = %credentials.uid,
				"a server that does not run as root cannot name paths for another user"
			));
		}
		#[cfg(target_os = "macos")]
		{
			Err(tg::error!(
				uid = %credentials.uid,
				"a server on macos cannot name paths for another user"
			))
		}
		#[cfg(target_os = "linux")]
		{
			Ok(Some(credentials.clone()))
		}
	}

	// Get the root of a sandbox, in which the paths of a client in the sandbox are resolved.
	fn sandbox_root(sandbox: &tangram_sandbox::Sandbox) -> tg::Result<Root> {
		let mounts = || {
			sandbox
				.directories()
				.into_iter()
				.map(|mount| Mount {
					readonly: mount.readonly,
					source: mount.source,
					target: mount.target,
				})
				.collect::<Vec<_>>()
		};
		let root = match sandbox.backend() {
			#[cfg(target_os = "linux")]
			tangram_sandbox::Backend::Builtin | tangram_sandbox::Backend::Bubblewrap { .. } => {
				let fd = sandbox
					.root()
					.ok_or_else(|| tg::error!("failed to get the sandbox's root"))?;
				Root::Chroot(fd)
			},

			#[cfg(target_os = "linux")]
			tangram_sandbox::Backend::CloudHypervisor(_)
			| tangram_sandbox::Backend::Gvisor { .. } => Root::Mounts(mounts()),

			#[cfg(target_os = "macos")]
			tangram_sandbox::Backend::Seatbelt => Root::Mounts(mounts()),

			_ => {
				return Err(tg::error!(
					"the sandbox's backend is not supported on this platform"
				));
			},
		};
		Ok(root)
	}

	pub fn verify_anonymous_ownership(&self, owner: &tg::Principal) -> tg::Result<()> {
		if owner.is_anonymous() && !self.server.config.authentication.anonymous_ownership() {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		Ok(())
	}

	/// Get whether the end of the client's connection releases the leases that the connection holds. A restart interrupts the requests of the processes in the detached sandboxes, which send the requests again with the same leases to the next runner.
	#[must_use]
	pub fn releases_leases_on_disconnect(&self) -> bool {
		let restarting = *self.server.shutdown.borrow() == Some(crate::Shutdown::Restart);
		let sandboxed = matches!(self.context.origin, crate::Origin::Sandbox(_));

		!(restarting && sandboxed)
	}

	pub fn verify_request_from_host(&self) -> tg::Result<()> {
		if self
			.server
			.try_get_request_origin_sandbox(self.context.origin)?
			.is_some()
		{
			return Err(tg::error!("the operation is not available from a sandbox"));
		}

		Ok(())
	}

	pub fn verify_request_can_access_remote_process(&self) -> tg::Result<()> {
		if self.server.origin_has_network_access(self.context.origin)?
			|| matches!(self.context.origin, crate::Origin::Sandbox(_))
				&& matches!(
					self.context.principal,
					tg::Principal::Process(_)
						| tg::Principal::Runner(_)
						| tg::Principal::Sandbox(_)
				) {
			return Ok(());
		}

		Err(tg::error!(
			"network access is disabled for the origin sandbox"
		))
	}

	pub fn verify_request_with_network_access(&self) -> tg::Result<()> {
		if !self.server.origin_has_network_access(self.context.origin)? {
			return Err(tg::error!(
				"network access is disabled for the origin sandbox"
			));
		}

		Ok(())
	}
}

impl tg::Instance for Session {
	async fn ancestors(
		&self,
		id: &tg::Id,
		arg: tg::ancestors::Arg,
	) -> tg::Result<tg::ancestors::Output> {
		self.server.components.get.ancestors(self, id, arg).await
	}

	fn arg(&self) -> tg::Arg {
		self.server.arg()
	}

	async fn check(&self, arg: tg::check::Arg) -> tg::Result<tg::check::Output> {
		self.server.components.check.check(self, arg).await
	}

	async fn checkin(
		&self,
		arg: tg::checkin::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::checkin::Output>>> + Send + 'static,
	> {
		self.server.components.checkin.checkin(self, arg).await
	}

	async fn checkout(
		&self,
		arg: tg::checkout::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::checkout::Output>>> + Send + 'static,
	> {
		self.server.components.checkout.checkout(self, arg).await
	}

	async fn clean(
		&self,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<tg::clean::Output>>> + Send + 'static,
	> {
		self.server.components.clean.clean(self).await
	}

	async fn document(&self, arg: tg::document::Arg) -> tg::Result<tg::document::Output> {
		self.server.components.document.document(self, arg).await
	}

	async fn format(&self, arg: tg::format::Arg) -> tg::Result<()> {
		self.server.components.format.format(self, arg).await
	}

	async fn health(&self, arg: tg::health::Arg) -> tg::Result<tg::Health> {
		self.server.components.health.health(self, arg).await
	}

	async fn whoami(&self, arg: tg::whoami::Arg) -> tg::Result<tg::Principal> {
		self.server.components.whoami.whoami(self, arg).await
	}

	async fn index(
		&self,
		arg: tg::index::Arg,
	) -> tg::Result<impl Stream<Item = tg::Result<tg::progress::Event<()>>> + Send + 'static> {
		self.server.components.indexer.index(self, arg).await
	}

	async fn list(&self, arg: tg::list::Arg) -> tg::Result<tg::list::Output> {
		self.server.components.list.list(self, arg).await
	}

	async fn match_(&self, arg: tg::match_::Arg) -> tg::Result<tg::match_::Output> {
		self.server.components.match_.match_(self, arg).await
	}

	async fn lsp(
		&self,
		input: impl AsyncBufRead + Send + Unpin + 'static,
		output: impl AsyncWrite + Send + Unpin + 'static,
	) -> tg::Result<()> {
		self.server
			.components
			.lsp
			.lsp(self, Box::new(input), Box::new(output))
			.await
	}

	async fn pull(
		&self,
		arg: tg::pull::Arg,
	) -> tg::Result<(
		tg::pull::Header,
		impl Stream<Item = tg::Result<tg::progress::Event<tg::pull::Output>>> + Send + 'static,
	)> {
		self.server.components.pull.pull(self, arg).await
	}

	async fn push(
		&self,
		arg: tg::push::Arg,
	) -> tg::Result<(
		tg::push::Header,
		impl Stream<Item = tg::Result<tg::progress::Event<tg::push::Output>>> + Send + 'static,
	)> {
		self.server.components.push.push(self, arg).await
	}

	async fn sync(
		&self,
		arg: tg::sync::Arg,
		stream: BoxStream<'static, tg::Result<tg::sync::Message>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sync::Header,
				impl Stream<Item = tg::Result<ControlFlow<tg::sync::Message, tg::Error>>>
				+ Send
				+ 'static,
			),
			tg::Error,
		>,
	> {
		self.server.components.sync.sync(self, arg, stream).await
	}

	async fn try_get(
		&self,
		reference: &tg::Reference,
		arg: tg::get::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::get::Output>>>> + Send + 'static,
	> {
		self.server
			.components
			.get
			.try_get(self, reference, arg)
			.await
	}

	async fn try_resolve(
		&self,
		reference: &tg::Reference,
		arg: tg::resolve::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>
		+ Send
		+ 'static,
	> {
		self.server
			.components
			.get
			.try_resolve(self, reference, arg)
			.await
	}

	async fn try_read_stream(
		&self,
		arg: tg::read::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::read::Event, tg::Error>>> + Send + 'static,
		>,
	> {
		self.server.components.read.try_read_stream(self, arg).await
	}

	async fn write(
		&self,
		arg: tg::write::Arg,
		reader: impl AsyncRead + Send + 'static,
	) -> tg::Result<tg::write::Output> {
		self.server
			.components
			.write
			.write(self, arg, Box::pin(reader))
			.await
	}
}
