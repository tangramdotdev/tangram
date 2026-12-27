use {
	crate::{Session, fs::Filesystem},
	futures::{Stream, stream::BoxStream},
	std::{
		ops::ControlFlow,
		os::fd::OwnedFd,
		path::{Path, PathBuf},
		sync::Arc,
	},
	tangram_client::prelude::*,
};

impl Session {
	/// Validate and open the sources of a sandbox's mounts through the client's view of the filesystem, which requires that the client may read each source, and write each source of a writable mount, and replace each source with its canonical path, returning the pinned descriptors so that the sandbox mounts what the client opened. A client in a sandbox names mount sources that the creation checks against its sandbox's mounts instead.
	pub async fn validate_sandbox_mounts(
		&self,
		mounts: &mut [tg::sandbox::Mount],
	) -> tg::Result<Option<tangram_server_runner_core::handoff::Handoff>> {
		// Leave the mounts of a client in a sandbox to the check against its sandbox's mounts.
		if mounts.is_empty() || matches!(self.context.origin, crate::Origin::Sandbox(_)) {
			return Ok(None);
		}

		// Resolve the client's filesystem.
		let filesystem = self
			.filesystem()
			.map_err(|error| tg::error!(!error, "failed to validate the mount sources"))?;

		// Map writable sources only for a local client whose credentials differ from the server's.
		#[cfg(target_os = "linux")]
		let mapping = filesystem
			.credentials()
			.filter(|_| mounts.iter().any(|mount| !mount.readonly))
			.map(|credentials| {
				let ids = self.server.config.runner.backend.ids();
				tangram_sandbox::MountMapping::new(credentials.uid, credentials.gid, &ids)
			});

		// Open and check each source as the client.
		let sources = mounts
			.iter()
			.map(|mount| (mount.source.clone(), mount.readonly))
			.collect::<Vec<_>>();
		let opened = tokio::task::spawn_blocking(move || {
			sources
				.into_iter()
				.map(|(source, readonly)| {
					if !source.is_absolute() {
						return Err(
							tg::error!(path = %source.display(), "the mount source must be absolute"),
						);
					}
					let (source, fd) = open_mount(&filesystem, &source, !readonly)?;
					Ok((source, Arc::new(fd)))
				})
				.collect::<tg::Result<Vec<_>>>()
		})
		.await
		.map_err(|error| tg::error!(!error, "the mount validation task panicked"))??;

		// Replace the sources and collect the pinned descriptors.
		let mut fds = Vec::with_capacity(opened.len());
		for (mount, (source, fd)) in mounts.iter_mut().zip(opened) {
			mount.source = source;
			fds.push(fd);
		}

		let mounts = tangram_sandbox::MountSources {
			fds,

			#[cfg(target_os = "linux")]
			mapping,
		};
		let handoff = tangram_server_runner_core::handoff::Handoff { mounts };

		Ok(Some(handoff))
	}
}

impl tg::instance::Sandbox for Session {
	async fn try_create_sandbox(
		&self,
		arg: tg::sandbox::create::Arg,
	) -> tg::Result<Option<tg::sandbox::create::Output>> {
		self.server
			.components
			.sandbox
			.try_create_sandbox(self, arg)
			.await
	}

	async fn try_get_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		self.server
			.components
			.sandbox
			.try_get_sandbox(self, id, arg)
			.await
	}

	async fn try_get_sandbox_processes_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::processes::get::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::processes::get::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		self.server
			.components
			.sandbox
			.try_get_sandbox_processes_stream(self, id, arg)
			.await
	}

	async fn list_sandboxes(
		&self,
		arg: tg::sandbox::list::Arg,
	) -> tg::Result<tg::sandbox::list::Output> {
		self.server
			.components
			.sandbox
			.list_sandboxes(self, arg)
			.await
	}

	async fn try_destroy_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::destroy::Arg,
	) -> tg::Result<Option<bool>> {
		self.server
			.components
			.sandbox
			.try_destroy_sandbox(self, id, arg)
			.await
	}

	async fn try_stop_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::stop::Arg,
	) -> tg::Result<Option<bool>> {
		self.server
			.components
			.sandbox
			.try_stop_sandbox(self, id, arg)
			.await
	}

	async fn try_start_sandbox(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::start::Arg,
	) -> tg::Result<Option<bool>> {
		self.server
			.components
			.sandbox
			.try_start_sandbox(self, id, arg)
			.await
	}

	async fn try_get_sandbox_status_stream(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::status::Arg,
	) -> tg::Result<
		Option<
			impl Stream<Item = tg::Result<ControlFlow<tg::sandbox::status::Event, tg::Error>>>
			+ Send
			+ 'static,
		>,
	> {
		self.server
			.components
			.sandbox
			.try_get_sandbox_status_stream(self, id, arg)
			.await
	}

	async fn try_wait_sandbox_future(
		&self,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::wait::Arg,
	) -> tg::Result<
		Option<
			impl Future<Output = tg::Result<Option<tg::sandbox::outcome::Data>>> + Send + 'static,
		>,
	> {
		self.server
			.components
			.sandbox
			.try_wait_sandbox_future(self, id, arg)
			.await
	}

	async fn get_sandbox_control_stream(
		&self,
		arg: tg::sandbox::control::Arg,
		stream: BoxStream<'static, tg::Result<tg::sandbox::control::ClientMessage>>,
	) -> tg::Result<
		ControlFlow<
			(
				tg::sandbox::control::Header,
				impl Stream<
					Item = tg::Result<ControlFlow<tg::sandbox::control::ServerMessage, tg::Error>>,
				> + Send
				+ 'static,
			),
			tg::Error,
		>,
	> {
		self.server
			.components
			.sandbox
			.get_sandbox_control_stream(self, arg, stream)
			.await
	}
}

#[cfg(target_os = "linux")]
fn open_mount(filesystem: &Filesystem, path: &Path, write: bool) -> tg::Result<(PathBuf, OwnedFd)> {
	use std::os::fd::{AsFd as _, AsRawFd as _};

	let fd = filesystem.open_path(path).map_err(
		|error| tg::error!(!error, path = %path.display(), "the path is not accessible"),
	)?;
	let stat = rustix::fs::fstat(&fd).map_err(
		|error| tg::error!(!error, path = %path.display(), "the path is not accessible"),
	)?;
	if stat.st_nlink == 0 {
		let error = std::io::Error::from(std::io::ErrorKind::NotFound);
		return Err(tg::error!(!error, path = %path.display(), "the path is not accessible"));
	}
	let exec = rustix::fs::FileType::from_raw_mode(stat.st_mode) == rustix::fs::FileType::Directory;
	filesystem
		.check_access(fd.as_fd(), true, write, exec)
		.map_err(
			|error| tg::error!(!error, path = %path.display(), "the path is not accessible"),
		)?;
	let fd_path = format!("/proc/self/fd/{}", fd.as_raw_fd());
	let resolved = std::fs::read_link(&fd_path).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path"),
	)?;
	Ok((resolved, fd))
}

#[cfg(target_os = "macos")]
fn open_mount(filesystem: &Filesystem, path: &Path, write: bool) -> tg::Result<(PathBuf, OwnedFd)> {
	let resolved = filesystem.canonicalize(path)?;
	let exec = filesystem.metadata(&resolved)?.is_dir();
	filesystem
		.check_access_path(&resolved, true, write, exec)
		.map_err(
			|error| tg::error!(!error, path = %path.display(), "the path is not accessible"),
		)?;
	let file = filesystem.open(&resolved)?;
	Ok((resolved, file.into()))
}
