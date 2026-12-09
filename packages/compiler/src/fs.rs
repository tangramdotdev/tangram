use {
	futures::{FutureExt as _, future::BoxFuture},
	std::{fs::Metadata, path::Path},
	tangram_client::prelude::*,
};

/// A caller's view of the filesystem, through which the compiler inspects caller-named paths.
pub trait Filesystem: Send + Sync + 'static {
	fn read_lock(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Vec<u8>>>>;

	fn try_exists(&self, path: &Path) -> BoxFuture<'static, tg::Result<bool>>;

	fn try_metadata(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Metadata>>>;

	fn try_symlink_metadata(&self, path: &Path)
	-> BoxFuture<'static, tg::Result<Option<Metadata>>>;
}

/// The host's filesystem, acting as the current process.
#[derive(Clone, Copy, Debug, Default)]
pub struct Host;

impl Filesystem for Host {
	fn read_lock(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Vec<u8>>>> {
		let path = path.to_owned();
		async move {
			tokio::task::spawn_blocking(move || tg::file::xattrs::read_lock(&path))
				.await
				.map_err(|error| tg::error!(!error, "the read lock task panicked"))?
		}
		.boxed()
	}

	fn try_exists(&self, path: &Path) -> BoxFuture<'static, tg::Result<bool>> {
		let path = path.to_owned();
		async move {
			tokio::fs::try_exists(&path).await.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to determine if the path exists"),
			)
		}
		.boxed()
	}

	fn try_metadata(&self, path: &Path) -> BoxFuture<'static, tg::Result<Option<Metadata>>> {
		let path = path.to_owned();
		async move {
			match tokio::fs::metadata(&path).await {
				Ok(metadata) => Ok(Some(metadata)),
				Err(error) if is_absent(&error) => Ok(None),
				Err(error) => {
					Err(tg::error!(!error, path = %path.display(), "failed to get the metadata"))
				},
			}
		}
		.boxed()
	}

	fn try_symlink_metadata(
		&self,
		path: &Path,
	) -> BoxFuture<'static, tg::Result<Option<Metadata>>> {
		let path = path.to_owned();
		async move {
			match tokio::fs::symlink_metadata(&path).await {
				Ok(metadata) => Ok(Some(metadata)),
				Err(error) if is_absent(&error) => Ok(None),
				Err(error) => {
					Err(tg::error!(!error, path = %path.display(), "failed to get the metadata"))
				},
			}
		}
		.boxed()
	}
}

fn is_absent(error: &std::io::Error) -> bool {
	matches!(
		error.kind(),
		std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
	)
}
