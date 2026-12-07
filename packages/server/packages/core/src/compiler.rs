use {
	crate::Session,
	futures::{FutureExt as _, future::BoxFuture},
	std::{fs::Metadata, path::Path, sync::Arc},
	tangram_client::prelude::*,
};

struct Filesystem(Session);

impl Session {
	#[must_use]
	pub fn compiler_filesystem(&self) -> Arc<dyn tangram_compiler::Filesystem> {
		Arc::new(Filesystem(self.clone()))
	}

	#[must_use]
	pub fn create_compiler(&self) -> tangram_compiler::Shared {
		let filesystem = self.compiler_filesystem();
		let instance = tg::instance::dynamic::Instance::new(self.clone());
		let store_path = self.server.store_path();
		let library_path = self.server.library_path();
		let main_runtime_handle = tokio::runtime::Handle::current();
		let version = self.server.version.clone();
		tangram_compiler::Compiler::start(
			filesystem,
			instance,
			store_path,
			library_path,
			main_runtime_handle,
			version,
		)
	}
}

impl tangram_compiler::Filesystem for Filesystem {
	fn read_lock(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Vec<u8>>>> {
		let session = self.0.clone();
		let path = path.to_owned();
		async move {
			let filesystem = session.filesystem()?;
			tokio::task::spawn_blocking(move || {
				let object = filesystem.xattrs(&path)?;
				tg::file::xattrs::read_lock_with_object(&object)
			})
			.await
			.map_err(|error| tg::error!(!error, "the read lock task panicked"))?
		}
		.boxed()
	}

	fn try_exists(&self, path: &Path) -> BoxFuture<'static, tg::Result<bool>> {
		let session = self.0.clone();
		let path = path.to_owned();
		async move {
			let filesystem = session.filesystem()?;
			tokio::task::spawn_blocking(move || filesystem.try_exists(&path))
				.await
				.map_err(|error| tg::error!(!error, "the exists task panicked"))?
		}
		.boxed()
	}

	fn try_metadata(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Metadata>>> {
		let session = self.0.clone();
		let path = path.to_owned();
		async move {
			let filesystem = session.filesystem()?;
			tokio::task::spawn_blocking(move || filesystem.try_metadata(&path))
				.await
				.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
		}
		.boxed()
	}

	fn try_symlink_metadata(
		&self,
		path: &Path,
	) -> BoxFuture<'static, tg::Result<Option<Metadata>>> {
		let session = self.0.clone();
		let path = path.to_owned();
		async move {
			let filesystem = session.filesystem()?;
			tokio::task::spawn_blocking(move || filesystem.try_symlink_metadata(&path))
				.await
				.map_err(|error| tg::error!(!error, "the metadata task panicked"))?
		}
		.boxed()
	}
}
