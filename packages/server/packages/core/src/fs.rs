use {
	crate::context::Credentials,
	std::{
		ffi::OsString,
		fs::{File, FileType, Metadata, OpenOptions},
		os::fd::OwnedFd,
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
	xattr::FileExt as _,
};

mod batch;
#[cfg(target_os = "macos")]
mod darwin;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(test)]
mod tests;

pub use self::batch::Batch;

/// A client's view of the filesystem, which resolves client-named paths and performs operations under the client's filesystem credentials without mutating the calling thread's credentials.
#[derive(Clone, Debug)]
pub struct Filesystem {
	// The credentials to act with, or none to act as the server.
	credentials: Option<Credentials>,
	root: Root,
}

#[derive(Clone, Debug)]
enum Root {
	Host,
}

/// An entry of a directory.
#[derive(Clone, Debug)]
pub struct Entry {
	pub file_type: FileType,
	pub name: OsString,
}

/// An xattr object backed by an open file descriptor, performing xattr operations under the client's credentials.
pub struct FileXattrs<'a> {
	file: &'a File,
	filesystem: &'a Filesystem,
}

/// An xattr object backed by a path, performing xattr operations under the client's credentials without following a final symlink.
pub struct PathXattrs<'a> {
	filesystem: &'a Filesystem,
	#[cfg(target_os = "linux")]
	file: File,
	#[cfg(target_os = "macos")]
	path: PathBuf,
}

/// Create a file as a clone of a source file, or as a copy if the filesystem cannot clone it, with the source's permissions. The server uses this to copy a file that was opened as the client into the server's directories.
pub fn clone_or_copy(source: &File, path: &Path) -> std::io::Result<()> {
	#[cfg(target_os = "linux")]
	let result = linux::clone_file(None, None, source, path);
	#[cfg(target_os = "macos")]
	let result = darwin::clone_file(source, path);
	let file = if let Ok(file) = result {
		file
	} else {
		let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
		let mut source = source;
		std::io::copy(&mut source, &mut file)?;
		file
	};
	let permissions = source.metadata()?.permissions();
	file.set_permissions(permissions)?;
	Ok(())
}

/// Clone `source` into an already-opened writable `destination` file if supported by the platform.
pub fn clone_into(source: &File, destination: &File) -> std::io::Result<()> {
	#[cfg(target_os = "linux")]
	{
		linux::clone_into(source, destination)
	}
	#[cfg(target_os = "macos")]
	{
		let _ = (source, destination);
		Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
	}
}

impl Filesystem {
	/// Create a view of the host's filesystem, which acts with the credentials if they are set, and as the server otherwise.
	#[must_use]
	pub(crate) fn host(credentials: Option<Credentials>) -> Self {
		Self {
			credentials,
			root: Root::Host,
		}
	}

	/// Get the credentials with which the filesystem acts, or none if it acts as the server.
	#[must_use]
	pub fn credentials(&self) -> Option<&Credentials> {
		self.credentials.as_ref()
	}

	/// Create a batch for pipelining file, directory, and symlink creations.
	#[must_use]
	pub fn batch(&self) -> Batch<'_> {
		Batch::new(self)
	}

	/// Open a file for reading.
	pub fn open(&self, path: &Path) -> tg::Result<File> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::open_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::OFlags::RDONLY,
			rustix::fs::Mode::empty(),
		)
		.map(File::from);
		#[cfg(target_os = "macos")]
		let result = File::open(path);
		let file = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to open the file"),
		)?;
		Ok(file)
	}

	/// Open a path as a pinned descriptor (`O_PATH` on Linux, read-only on macOS).
	pub fn open_path(&self, path: &Path) -> tg::Result<OwnedFd> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::open_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::OFlags::PATH,
			rustix::fs::Mode::empty(),
		);
		#[cfg(target_os = "macos")]
		let result = File::open(path).map(OwnedFd::from);
		let fd = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to open the path"),
		)?;
		Ok(fd)
	}

	/// Create a file for writing, truncating it if it exists.
	pub fn create(&self, path: &Path) -> tg::Result<File> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::open_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::CREATE | rustix::fs::OFlags::TRUNC,
			rustix::fs::Mode::from_raw_mode(0o666),
		)
		.map(File::from);
		#[cfg(target_os = "macos")]
		let result = File::create(path);
		let file = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the file"),
		)?;
		Ok(file)
	}

	/// Create a new file for writing, failing if it already exists.
	pub fn create_new(&self, path: &Path) -> tg::Result<File> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::open_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::OFlags::WRONLY | rustix::fs::OFlags::CREATE | rustix::fs::OFlags::EXCL,
			rustix::fs::Mode::from_raw_mode(0o666),
		)
		.map(File::from);
		#[cfg(target_os = "macos")]
		let result = OpenOptions::new().write(true).create_new(true).open(path);
		let file = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the file"),
		)?;
		Ok(file)
	}

	/// Create a directory and open it.
	pub fn create_dir(&self, path: &Path) -> tg::Result<File> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::mkdir_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::Mode::from_raw_mode(0o777),
		)
		.and_then(|()| {
			linux::open_at(
				self.credentials.as_ref(),
				None,
				path,
				rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::DIRECTORY,
				rustix::fs::Mode::empty(),
			)
			.map(File::from)
		});
		#[cfg(target_os = "macos")]
		let result = std::fs::create_dir(path).and_then(|()| File::open(path));
		let file = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the directory"),
		)?;
		Ok(file)
	}

	/// Create a directory and its missing parents.
	pub fn create_dir_all(&self, path: &Path) -> tg::Result<()> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::create_dir_all(self.credentials.as_ref(), None, path);
		#[cfg(target_os = "macos")]
		let result = std::fs::create_dir_all(path);
		result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the directory"),
		)?;
		Ok(())
	}

	/// Read the entries of a directory.
	pub fn read_dir(&self, path: &Path) -> tg::Result<Vec<Entry>> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::read_dir(self.credentials.as_ref(), None, path);
		#[cfg(target_os = "macos")]
		let result = read_dir(path);
		let entries = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to read the directory"),
		)?;
		Ok(entries)
	}

	/// Get the metadata of a path, following a final symlink.
	pub fn metadata(&self, path: &Path) -> tg::Result<Metadata> {
		let path = self.resolve(path)?;
		let metadata = self.metadata_inner(path, true).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
		)?;
		Ok(metadata)
	}

	/// Get the metadata of a path, following a final symlink, or none if the path does not exist.
	pub fn try_metadata(&self, path: &Path) -> tg::Result<Option<Metadata>> {
		let path = self.resolve(path)?;
		match self.metadata_inner(path, true) {
			Ok(metadata) => Ok(Some(metadata)),
			Err(error) if is_absent(&error) => Ok(None),
			Err(error) => {
				Err(tg::error!(!error, path = %path.display(), "failed to get the metadata"))
			},
		}
	}

	/// Get the metadata of a path, without following a final symlink.
	pub fn symlink_metadata(&self, path: &Path) -> tg::Result<Metadata> {
		let path = self.resolve(path)?;
		let metadata = self.metadata_inner(path, false).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
		)?;
		Ok(metadata)
	}

	/// Get the metadata of a path, without following a final symlink, or none if the path does not exist.
	pub fn try_symlink_metadata(&self, path: &Path) -> tg::Result<Option<Metadata>> {
		let path = self.resolve(path)?;
		match self.metadata_inner(path, false) {
			Ok(metadata) => Ok(Some(metadata)),
			Err(error) if is_absent(&error) => Ok(None),
			Err(error) => {
				Err(tg::error!(!error, path = %path.display(), "failed to get the metadata"))
			},
		}
	}

	/// Read the target of a symlink.
	pub fn read_link(&self, path: &Path) -> tg::Result<PathBuf> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::read_link(self.credentials.as_ref(), None, path);
		#[cfg(target_os = "macos")]
		let result = std::fs::read_link(path);
		let target = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to read the symlink"),
		)?;
		Ok(target)
	}

	/// Read a file.
	pub fn read(&self, path: &Path) -> tg::Result<Vec<u8>> {
		let mut file = self.open(path)?;
		let mut contents = Vec::new();
		std::io::Read::read_to_end(&mut file, &mut contents).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to read the file"),
		)?;
		Ok(contents)
	}

	/// Read a file, or get none if the file does not exist.
	pub fn try_read(&self, path: &Path) -> tg::Result<Option<Vec<u8>>> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::open_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::OFlags::RDONLY,
			rustix::fs::Mode::empty(),
		)
		.map(File::from);
		#[cfg(target_os = "macos")]
		let result = File::open(path);
		let mut file = match result {
			Ok(file) => file,
			Err(error) if is_absent(&error) => return Ok(None),
			Err(error) => {
				return Err(tg::error!(!error, path = %path.display(), "failed to read the file"));
			},
		};
		let mut contents = Vec::new();
		std::io::Read::read_to_end(&mut file, &mut contents).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to read the file"),
		)?;
		Ok(Some(contents))
	}

	/// Write a file, creating it or truncating it.
	pub fn write(&self, path: &Path, contents: &[u8]) -> tg::Result<()> {
		let mut file = self.create(path)?;
		std::io::Write::write_all(&mut file, contents).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to write the file"),
		)?;
		Ok(())
	}

	/// Create a file as a clone of a source file, failing if the filesystem cannot clone it.
	pub fn clone_file(&self, source: &File, path: &Path) -> tg::Result<File> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::clone_file(self.credentials.as_ref(), None, source, path);
		#[cfg(target_os = "macos")]
		let result = darwin::clone_file(source, path);
		let file = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to clone the file"),
		)?;
		Ok(file)
	}

	/// Create a symlink.
	pub fn symlink(&self, target: &Path, path: &Path) -> tg::Result<()> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::symlink_at(self.credentials.as_ref(), None, target, path);
		#[cfg(target_os = "macos")]
		let result = std::os::unix::fs::symlink(target, path);
		result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to create the symlink"),
		)?;
		Ok(())
	}

	/// Determine whether a path exists, following a final symlink.
	pub fn try_exists(&self, path: &Path) -> tg::Result<bool> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::try_exists(self.credentials.as_ref(), None, path);
		#[cfg(target_os = "macos")]
		let result = std::fs::exists(path);
		let exists = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to determine if the path exists"),
		)?;
		Ok(exists)
	}

	/// Canonicalize a path, resolving its symlinks and traversal components.
	pub fn canonicalize(&self, path: &Path) -> tg::Result<PathBuf> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::canonicalize(self.credentials.as_ref(), path);
		#[cfg(target_os = "macos")]
		let result = tangram_util::fs::canonicalize_sync(path);
		let resolved = result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path"),
		)?;
		Ok(resolved)
	}

	/// Canonicalize a path's parent and join its last component.
	pub fn canonicalize_parent(&self, path: &Path) -> tg::Result<PathBuf> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		if self.credentials.is_some() {
			let Some(parent) = path.parent() else {
				return Ok(path.to_owned());
			};
			let Some(file_name) = path.file_name() else {
				return self.canonicalize(path);
			};
			let parent = self.canonicalize(parent).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path's parent"),
			)?;
			return Ok(parent.join(file_name));
		}
		let resolved = tangram_util::fs::canonicalize_parent_sync(path).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path's parent"),
		)?;
		Ok(resolved)
	}

	/// Remove a file or a symlink.
	pub fn remove_file(&self, path: &Path) -> tg::Result<()> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::unlink_at(
			self.credentials.as_ref(),
			None,
			path,
			rustix::fs::AtFlags::empty(),
		);
		#[cfg(target_os = "macos")]
		let result = std::fs::remove_file(path);
		result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to remove the file"),
		)?;
		Ok(())
	}

	/// Remove a file, a symlink, or a directory and its contents.
	pub fn remove(&self, path: &Path) -> tg::Result<()> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		let result = linux::remove(self.credentials.as_ref(), None, path);
		#[cfg(target_os = "macos")]
		let result = tangram_util::fs::remove_sync(path);
		result.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to remove the path"),
		)?;
		Ok(())
	}

	/// Get the name of the root module file in a directory, if it has one.
	pub fn try_get_root_module_file_name(&self, path: &Path) -> tg::Result<Option<&'static str>> {
		let mut name = None;
		for name_ in tg::module::ROOT_MODULE_FILE_NAMES {
			if self.try_exists(&path.join(name_))? {
				if name.is_some() {
					return Err(tg::error!("found multiple root modules"));
				}
				name = Some(*name_);
			}
		}
		Ok(name)
	}

	/// Get an xattr object for an already-opened file descriptor.
	#[must_use]
	pub fn file_xattrs<'a>(&'a self, file: &'a File) -> FileXattrs<'a> {
		FileXattrs {
			file,
			filesystem: self,
		}
	}

	/// Open an xattr object for a path without following a final symlink.
	pub fn xattrs(&self, path: &Path) -> tg::Result<PathXattrs<'_>> {
		let path = self.resolve(path)?;
		#[cfg(target_os = "linux")]
		{
			let file = linux::open_object(self.credentials.as_ref(), None, path).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to open the object"),
			)?;
			Ok(PathXattrs {
				file,
				filesystem: self,
			})
		}
		#[cfg(target_os = "macos")]
		{
			Ok(PathXattrs {
				filesystem: self,
				path: path.to_owned(),
			})
		}
	}

	/// Set extended attributes on open file descriptors, batching onto `io_uring` when acting with credentials on Linux.
	#[cfg_attr(
		target_os = "macos",
		allow(
			clippy::unnecessary_wraps,
			reason = "linux may fail when submitting an io_uring xattr batch"
		)
	)]
	pub fn set_xattrs(&self, ops: &[(&File, &str, &[u8])]) -> tg::Result<Vec<std::io::Result<()>>> {
		#[cfg(target_os = "linux")]
		if let Some(credentials) = self.credentials.as_ref()
			&& !ops.is_empty()
		{
			use std::os::fd::AsRawFd as _;
			let mut xattr_ops = Vec::with_capacity(ops.len());
			for (file, name, value) in ops {
				let name = linux::name_to_cstring(name)
					.map_err(|error| tg::error!(!error, %name, "invalid xattr name"))?;
				xattr_ops.push((file.as_raw_fd(), name, *value));
			}
			if let Some(results) = linux::uring::submit_fsetxattrs(credentials, &xattr_ops) {
				let results = results
					.map_err(|error| tg::error!(!error, "failed to submit the xattr batch"))?;
				return Ok(results);
			}
		}
		let results = ops
			.iter()
			.map(|(file, name, value)| self.fset_xattr(file, name, value))
			.collect();
		Ok(results)
	}

	#[cfg_attr(
		target_os = "macos",
		allow(clippy::unused_self, reason = "linux uses self.credentials")
	)]
	fn fset_xattr(&self, file: &File, name: &str, value: &[u8]) -> std::io::Result<()> {
		#[cfg(target_os = "linux")]
		{
			linux::fset_xattr(self.credentials.as_ref(), file, name, value)
		}
		#[cfg(target_os = "macos")]
		{
			file.set_xattr(name, value)
		}
	}

	#[cfg_attr(
		target_os = "macos",
		allow(clippy::unused_self, reason = "linux uses self.credentials")
	)]
	fn fget_xattr(&self, file: &File, name: &str) -> std::io::Result<Option<Vec<u8>>> {
		#[cfg(target_os = "linux")]
		{
			linux::fget_xattr(self.credentials.as_ref(), file, name)
		}
		#[cfg(target_os = "macos")]
		{
			file.get_xattr(name)
		}
	}

	#[cfg_attr(
		target_os = "macos",
		allow(clippy::unused_self, reason = "linux uses self.credentials")
	)]
	fn fremove_xattr(&self, file: &File, name: &str) -> std::io::Result<()> {
		#[cfg(target_os = "linux")]
		{
			linux::fremove_xattr(self.credentials.as_ref(), file, name)
		}
		#[cfg(target_os = "macos")]
		{
			file.remove_xattr(name)
		}
	}

	#[cfg(target_os = "macos")]
	pub(crate) fn check_supported(&self) -> tg::Result<()> {
		if self.credentials.is_some() {
			return Err(darwin::unsupported());
		}
		Ok(())
	}

	fn metadata_inner(&self, path: &Path, follow: bool) -> std::io::Result<Metadata> {
		#[cfg(target_os = "linux")]
		{
			linux::metadata(self.credentials.as_ref(), None, path, follow)
		}
		#[cfg(target_os = "macos")]
		{
			if follow {
				std::fs::metadata(path)
			} else {
				std::fs::symlink_metadata(path)
			}
		}
	}

	fn resolve<'p>(&self, path: &'p Path) -> tg::Result<&'p Path> {
		#[cfg(target_os = "macos")]
		self.check_supported()?;
		match &self.root {
			Root::Host => {
				if !path.is_absolute() {
					return Err(tg::error!(path = %path.display(), "the path must be absolute"));
				}
				Ok(path)
			},
		}
	}
}

impl tg::file::xattrs::Object for FileXattrs<'_> {
	fn get(&self, name: &str) -> std::io::Result<Option<Vec<u8>>> {
		self.filesystem.fget_xattr(self.file, name)
	}

	fn list(&self) -> std::io::Result<Vec<OsString>> {
		let names = self.file.list_xattr()?.collect();
		Ok(names)
	}

	fn remove(&self, name: &str) -> std::io::Result<()> {
		self.filesystem.fremove_xattr(self.file, name)
	}

	fn set(&self, name: &str, value: &[u8]) -> std::io::Result<()> {
		self.filesystem.fset_xattr(self.file, name, value)
	}
}

impl tg::file::xattrs::Object for PathXattrs<'_> {
	fn get(&self, name: &str) -> std::io::Result<Option<Vec<u8>>> {
		#[cfg(target_os = "linux")]
		{
			self.filesystem.fget_xattr(&self.file, name)
		}
		#[cfg(target_os = "macos")]
		{
			let _ = self.filesystem;
			xattr::get(&self.path, name)
		}
	}

	fn list(&self) -> std::io::Result<Vec<OsString>> {
		#[cfg(target_os = "linux")]
		{
			let names = self.file.list_xattr()?.collect();
			Ok(names)
		}
		#[cfg(target_os = "macos")]
		{
			let _ = self.filesystem;
			let names = xattr::list(&self.path)?.collect();
			Ok(names)
		}
	}

	fn remove(&self, name: &str) -> std::io::Result<()> {
		#[cfg(target_os = "linux")]
		{
			self.filesystem.fremove_xattr(&self.file, name)
		}
		#[cfg(target_os = "macos")]
		{
			let _ = self.filesystem;
			xattr::remove(&self.path, name)
		}
	}

	fn set(&self, name: &str, value: &[u8]) -> std::io::Result<()> {
		#[cfg(target_os = "linux")]
		{
			self.filesystem.fset_xattr(&self.file, name, value)
		}
		#[cfg(target_os = "macos")]
		{
			let _ = self.filesystem;
			xattr::set(&self.path, name, value)
		}
	}
}

fn is_absent(error: &std::io::Error) -> bool {
	matches!(
		error.kind(),
		std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
	)
}

fn read_dir(path: &Path) -> std::io::Result<Vec<Entry>> {
	let mut entries = Vec::new();
	for entry in std::fs::read_dir(path)? {
		let entry = entry?;
		let file_type = entry.file_type()?;
		let name = entry.file_name();
		let entry = Entry { file_type, name };
		entries.push(entry);
	}
	Ok(entries)
}
