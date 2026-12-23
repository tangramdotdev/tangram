use {
	crate::{Server as CoreServer, context::Origin},
	futures::future::BoxFuture,
	std::{os::fd::OwnedFd, path::Path},
	tangram_client::prelude::*,
	tangram_server_vfs_core::Server,
};

#[derive(Clone, Copy, Debug)]
pub enum Kind {
	Fskit,
	Fuse,
	Nfs,
}

pub struct MountArg<'a> {
	pub kind: Kind,
	pub options: crate::config::Vfs,
	pub origin: Origin,
	pub path: &'a Path,
	pub principal: Option<tg::Principal>,
	pub recvfd: Option<OwnedFd>,
}

/// The vfs component.
pub trait Component: crate::Component {
	fn mount<'a>(
		&'a self,
		server: &'a CoreServer,
		arg: MountArg<'a>,
	) -> BoxFuture<'a, tg::Result<Box<dyn Server>>>;

	fn mount_store<'a>(
		&'a self,
		server: &'a CoreServer,
		arg: MountArg<'a>,
	) -> BoxFuture<'a, tg::Result<()>>;

	fn mounted(&self) -> bool;

	fn store_provider(&self) -> Option<std::sync::Arc<dyn tangram_server_vfs_core::Provider>>;

	#[cfg(target_os = "linux")]
	fn reattach<'a>(
		&'a self,
		server: &'a CoreServer,
		arg: MountArg<'a>,
		detached: tangram_server_vfs_core::Detached,
	) -> BoxFuture<'a, tg::Result<Box<dyn Server>>>;

	#[cfg(target_os = "linux")]
	fn start_virtiofs<'a>(
		&'a self,
		server: &'a CoreServer,
		socket: &'a Path,
		dax: Option<u64>,
		origin: Origin,
		principal: Option<tg::Principal>,
	) -> BoxFuture<'a, tg::Result<Box<dyn Server>>>;

	fn unmount<'a>(&'a self, kind: Kind, path: &'a Path) -> BoxFuture<'a, tg::Result<()>>;
}

impl CoreServer {
	pub fn try_get_store_provider(
		&self,
		origin: Origin,
	) -> tg::Result<Option<std::sync::Arc<dyn tangram_server_vfs_core::Provider>>> {
		if let Some(sandbox) = self.try_get_request_origin_sandbox(origin)?
			&& let Some(provider) = &sandbox.vfs
		{
			return Ok(Some(provider.clone()));
		}
		Ok(self.components.vfs.store_provider())
	}
}
