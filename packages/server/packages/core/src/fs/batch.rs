use {
	super::Filesystem,
	std::{fs::File, path::Path},
	tangram_client::prelude::*,
};
#[cfg(target_os = "linux")]
use {super::linux, std::path::PathBuf};

/// A batch of filesystem creation operations that pipelines onto `io_uring` when acting with client credentials on Linux, and executes directly otherwise.
pub struct Batch<'a> {
	files: Vec<File>,
	filesystem: &'a Filesystem,
	#[cfg(target_os = "linux")]
	ops: Vec<BatchItem>,
}

#[cfg(target_os = "linux")]
enum BatchItem {
	Create { path: PathBuf },
	Mkdir { path: PathBuf },
	Symlink { path: PathBuf, target: PathBuf },
}

impl<'a> Batch<'a> {
	#[must_use]
	pub(super) fn new(filesystem: &'a Filesystem) -> Self {
		Self {
			files: Vec::new(),
			filesystem,
			#[cfg(target_os = "linux")]
			ops: Vec::new(),
		}
	}

	/// Queue creating a directory (or execute immediately when not batching).
	pub fn mkdir(&mut self, path: &Path) -> tg::Result<()> {
		#[cfg(target_os = "linux")]
		if self.can_batch() {
			if !path.is_absolute() {
				return Err(tg::error!(path = %path.display(), "the path must be absolute"));
			}
			self.ops.push(BatchItem::Mkdir {
				path: path.to_owned(),
			});
			return Ok(());
		}
		self.filesystem.create_dir_all(path)
	}

	/// Queue creating a symlink (or execute immediately when not batching).
	pub fn symlink(&mut self, target: &Path, path: &Path) -> tg::Result<()> {
		#[cfg(target_os = "linux")]
		if self.can_batch() {
			if !path.is_absolute() {
				return Err(tg::error!(path = %path.display(), "the path must be absolute"));
			}
			self.ops.push(BatchItem::Symlink {
				path: path.to_owned(),
				target: target.to_owned(),
			});
			return Ok(());
		}
		self.filesystem.symlink(target, path)
	}

	/// Queue creating a file for writing (or execute immediately when not batching).
	pub fn create(&mut self, path: &Path) -> tg::Result<()> {
		#[cfg(target_os = "linux")]
		if self.can_batch() {
			if !path.is_absolute() {
				return Err(tg::error!(path = %path.display(), "the path must be absolute"));
			}
			self.ops.push(BatchItem::Create {
				path: path.to_owned(),
			});
			return Ok(());
		}
		let file = self.filesystem.create(path)?;
		self.files.push(file);
		Ok(())
	}

	/// Submit all queued operations and return the opened files in `create` order.
	pub fn flush(&mut self) -> tg::Result<Vec<File>> {
		#[cfg(target_os = "linux")]
		if !self.ops.is_empty() {
			return self.flush_linux();
		}
		Ok(std::mem::take(&mut self.files))
	}

	#[cfg(target_os = "linux")]
	fn can_batch(&self) -> bool {
		linux::supports_batch(self.filesystem.credentials.as_ref())
			&& !self.filesystem.is_sandbox()
			&& self.filesystem.store.alias.is_none()
	}

	#[cfg(target_os = "linux")]
	fn flush_linux(&mut self) -> tg::Result<Vec<File>> {
		let ops = std::mem::take(&mut self.ops);
		let credentials = self.filesystem.credentials.as_ref().unwrap();

		// Build the io_uring batch ops.
		let mut ring_ops = Vec::with_capacity(ops.len());
		for op in &ops {
			let ring_op = match op {
				BatchItem::Create { path } => {
					let path = linux::uring::path_to_cstring(path).map_err(
						|error| tg::error!(!error, path = %path.display(), "invalid path"),
					)?;
					linux::uring::BatchOp::CreateFile {
						dirfd: libc::AT_FDCWD,
						how: linux::create_open_how(),
						path,
					}
				},
				BatchItem::Mkdir { path } => {
					let path = linux::uring::path_to_cstring(path).map_err(
						|error| tg::error!(!error, path = %path.display(), "invalid path"),
					)?;
					linux::uring::BatchOp::Mkdir {
						dirfd: libc::AT_FDCWD,
						mode: 0o777,
						path,
					}
				},
				BatchItem::Symlink { path, target } => {
					let path = linux::uring::path_to_cstring(path).map_err(
						|error| tg::error!(!error, path = %path.display(), "invalid path"),
					)?;
					let target = linux::uring::path_to_cstring(target).map_err(
						|error| tg::error!(!error, path = %target.display(), "invalid symlink target"),
					)?;
					linux::uring::BatchOp::Symlink {
						dirfd: libc::AT_FDCWD,
						path,
						target,
					}
				},
			};
			ring_ops.push(ring_op);
		}

		// Submit all creation ops in one ring batch.
		let results = linux::uring::submit_batch(credentials, &ring_ops)
			.transpose()
			.map_err(|error| tg::error!(!error, "failed to submit the io_uring batch"))?
			.ok_or_else(|| tg::error!("io_uring is not available"))?;

		// Wrap all opened fds immediately so none leak if an error is returned, and inspect errors.
		let mut first_error = None;
		let mut files = Vec::new();
		for (op, result) in ops.into_iter().zip(results) {
			match op {
				BatchItem::Create { path } => match result {
					Ok(fd) => {
						// SAFETY: `io_uring` returned a newly opened owned descriptor.
						let file = unsafe { linux::file_from_raw_fd(fd) };
						files.push(file);
					},
					Err(error) => {
						first_error.get_or_insert_with(
							|| tg::error!(!error, path = %path.display(), "failed to create the file"),
						);
					},
				},
				BatchItem::Mkdir { path } => match result {
					Ok(_) => (),
					Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
						match self.filesystem.metadata(&path) {
							Ok(metadata) if metadata.is_dir() => (),
							Ok(_) => {
								first_error.get_or_insert_with(
									|| tg::error!(!error, path = %path.display(), "failed to create the directory"),
								);
							},
							Err(meta_error) => {
								first_error.get_or_insert(meta_error);
							},
						}
					},
					Err(error) => {
						first_error.get_or_insert_with(
							|| tg::error!(!error, path = %path.display(), "failed to create the directory"),
						);
					},
				},
				BatchItem::Symlink { path, .. } => {
					if let Err(error) = result {
						first_error.get_or_insert_with(
							|| tg::error!(!error, path = %path.display(), "failed to create the symlink"),
						);
					}
				},
			}
		}
		if let Some(error) = first_error {
			return Err(error);
		}

		Ok(files)
	}
}
