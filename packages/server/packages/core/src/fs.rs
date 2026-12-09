use {
	crate::context::Credentials,
	std::{
		borrow::Cow,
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

/// A client's view of the filesystem, which resolves client-named paths in the client's root and performs operations under the client's filesystem credentials without mutating the calling thread's credentials.
#[derive(Clone, Debug)]
pub struct Filesystem {
	// The credentials to act with, or none to act as the server.
	credentials: Option<Credentials>,

	root: Root,

	// The directories beneath which the client's paths are resolved, opened lazily as the server.
	#[cfg(target_os = "linux")]
	roots: std::sync::Arc<std::sync::OnceLock<Vec<linux::Root>>>,

	store: Store,
}

/// The root in which client-named paths are resolved.
#[derive(Clone, Debug)]
pub enum Root {
	/// Resolve paths beneath a single root directory descriptor (`openat2` `RESOLVE_IN_ROOT`).
	#[cfg(target_os = "linux")]
	Chroot(std::sync::Arc<OwnedFd>),

	/// Resolve paths directly on the host.
	Host,

	/// Resolve paths against mounted host directories (Linux `openat2` per mount; macOS allow-list).
	Mounts(Vec<Mount>),
}

/// A host directory mounted at a guest path.
#[derive(Clone, Debug)]
pub struct Mount {
	pub readonly: bool,
	pub source: PathBuf,
	pub target: PathBuf,
}

#[derive(Clone, Debug, Default)]
struct Store {
	// The path at which the client names the store, and the server's directory that it names, if the client does not name the server's store paths.
	alias: Option<Alias>,

	// The server's store paths.
	server: Vec<PathBuf>,
}

#[derive(Clone, Debug)]
struct Alias {
	client: PathBuf,
	server: PathBuf,
}

/// An entry of a directory.
#[derive(Clone, Debug)]
pub struct Entry {
	pub file_type: FileType,
	pub name: OsString,
}

// The object that a client's path names, as this thread reaches it.
enum Target<'a> {
	// A path beneath a root directory, which the kernel resolves without leaving the directory.
	#[cfg(target_os = "linux")]
	Beneath {
		path: PathBuf,
		prefix: &'a Path,
		readonly: bool,
		root: std::os::fd::BorrowedFd<'a>,
	},

	// A path that this thread uses directly.
	Path {
		path: Cow<'a, Path>,
		readonly: bool,
	},
}

/// An xattr object backed by an open file descriptor, performing xattr operations under the client's credentials.
pub struct FileXattrs<'a> {
	file: &'a File,
	filesystem: &'a Filesystem,
}

/// An xattr object backed by a path, performing xattr operations under the client's credentials without following a final symlink.
pub struct PathXattrs<'a> {
	#[cfg(target_os = "linux")]
	file: File,
	filesystem: &'a Filesystem,
	#[cfg(target_os = "macos")]
	path: PathBuf,
	readonly: bool,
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
	/// Create a view of the filesystem with the given credentials and root.
	#[must_use]
	pub(crate) fn new(credentials: Option<Credentials>, root: Root) -> Self {
		Self {
			credentials,
			root,
			#[cfg(target_os = "linux")]
			roots: std::sync::Arc::new(std::sync::OnceLock::new()),
			store: Store::default(),
		}
	}

	/// Create a view of the host's filesystem, which acts with the credentials if they are set, and as the server otherwise.
	#[must_use]
	pub(crate) fn host(credentials: Option<Credentials>) -> Self {
		Self::new(credentials, Root::Host)
	}

	/// Set the server's store paths, which the client names as the store unless it names the store at a path of its own.
	#[must_use]
	pub(crate) fn with_server_store_paths(mut self, paths: Vec<PathBuf>) -> Self {
		self.store.server = paths;
		self
	}

	/// Set the path at which the client names the store, and the server's directory that it names.
	#[must_use]
	pub(crate) fn with_store_alias(mut self, client: PathBuf, server: PathBuf) -> Self {
		self.store.alias = Some(Alias { client, server });
		#[cfg(target_os = "linux")]
		{
			self.roots = std::sync::Arc::new(std::sync::OnceLock::new());
		}
		self
	}

	/// Resolve the client's path of the store in a server directory other than the default, such as the server's mounted store, whose parents exist even without a physical checkout.
	#[must_use]
	pub fn with_store_path(mut self, server: PathBuf) -> Self {
		if let Some(alias) = &mut self.store.alias {
			alias.server = server;
			#[cfg(target_os = "linux")]
			{
				self.roots = std::sync::Arc::new(std::sync::OnceLock::new());
			}
		}
		self
	}

	/// Get the credentials with which the filesystem acts, or none if it acts as the server.
	#[must_use]
	pub fn credentials(&self) -> Option<&Credentials> {
		self.credentials.as_ref()
	}

	/// Determine whether the client's paths are resolved in a sandbox's root.
	#[must_use]
	pub fn is_sandbox(&self) -> bool {
		!matches!(self.root, Root::Host)
	}

	/// Get the paths at which the client names the store.
	#[must_use]
	pub fn store_paths(&self) -> Vec<PathBuf> {
		let alias = self.store.alias.as_ref().map(|alias| alias.client.clone());
		match &self.root {
			#[cfg(target_os = "linux")]
			Root::Chroot(_) => alias.into_iter().collect(),

			Root::Host => self.store.server.iter().cloned().chain(alias).collect(),

			Root::Mounts(_) => alias.into_iter().collect(),
		}
	}

	/// Get the path at which the client names a path in the server's store, which is the path itself if the client names the server's store paths.
	#[must_use]
	pub fn client_path(&self, path: &Path) -> PathBuf {
		let Some(alias) = &self.store.alias else {
			return path.to_owned();
		};
		for store in &self.store.server {
			if let Ok(rest) = path.strip_prefix(store) {
				return alias.client.join(rest);
			}
		}
		path.to_owned()
	}

	/// Determine if a path is in a directory that the client can name, which is every path for a client on the host, and otherwise a path in one of the directories of the client's sandbox, without resolving the path.
	#[must_use]
	pub fn is_reachable(&self, path: &Path) -> bool {
		if let Some(alias) = &self.store.alias
			&& path.starts_with(&alias.client)
		{
			return true;
		}
		match &self.root {
			#[cfg(target_os = "linux")]
			Root::Chroot(_) => path.is_absolute(),

			Root::Host => true,

			#[cfg(target_os = "linux")]
			Root::Mounts(mounts) => mounts.iter().any(|mount| path.starts_with(&mount.target)),

			#[cfg(target_os = "macos")]
			Root::Mounts(mounts) => find_mount(mounts, path).is_some(),
		}
	}

	/// Create a batch for pipelining file, directory, and symlink creations.
	#[must_use]
	pub fn batch(&self) -> Batch<'_> {
		Batch::new(self)
	}

	/// Open a file for reading.
	pub fn open(&self, path: &Path) -> tg::Result<File> {
		let file = self.open_inner(path).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to open the file"),
		)?;
		Ok(file)
	}

	/// Open a path as a pinned descriptor (`O_PATH` on Linux, read-only on macOS).
	pub fn open_path(&self, path: &Path) -> tg::Result<OwnedFd> {
		let fd = self
			.target(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::open_at(
						self.credentials.as_ref(),
						root,
						path,
						rustix::fs::OFlags::PATH,
						rustix::fs::Mode::empty(),
					)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					File::open(&path).map(OwnedFd::from)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to open the path"),
			)?;
		Ok(fd)
	}

	/// Create a file for writing, truncating it if it exists.
	pub fn create(&self, path: &Path) -> tg::Result<File> {
		let file = self
			.target_for_write(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::open_at(
						self.credentials.as_ref(),
						root,
						path,
						rustix::fs::OFlags::WRONLY
							| rustix::fs::OFlags::CREATE
							| rustix::fs::OFlags::TRUNC,
						rustix::fs::Mode::from_raw_mode(0o666),
					)
					.map(File::from)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					OpenOptions::new()
						.create(true)
						.truncate(true)
						.write(true)
						.open(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to create the file"),
			)?;
		Ok(file)
	}

	/// Create a new file for writing, failing if it already exists.
	pub fn create_new(&self, path: &Path) -> tg::Result<File> {
		let file = self
			.target_for_write(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::open_at(
						self.credentials.as_ref(),
						root,
						path,
						rustix::fs::OFlags::WRONLY
							| rustix::fs::OFlags::CREATE
							| rustix::fs::OFlags::EXCL,
						rustix::fs::Mode::from_raw_mode(0o666),
					)
					.map(File::from)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					OpenOptions::new().create_new(true).write(true).open(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to create the file"),
			)?;
		Ok(file)
	}

	/// Create a directory and open it.
	pub fn create_dir(&self, path: &Path) -> tg::Result<File> {
		let file = self
			.target_for_write(path, false)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::create_dir(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					std::fs::create_dir(&path).and_then(|()| File::open(&path))
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to create the directory"),
			)?;
		Ok(file)
	}

	/// Create a directory and its missing parents.
	pub fn create_dir_all(&self, path: &Path) -> tg::Result<()> {
		self.target_for_write(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::create_dir_all(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					std::fs::create_dir_all(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to create the directory"),
			)?;
		Ok(())
	}

	/// Read the entries of a directory.
	pub fn read_dir(&self, path: &Path) -> tg::Result<Vec<Entry>> {
		let entries = self
			.target(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::read_dir(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					read_dir(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to read the directory"),
			)?;
		Ok(entries)
	}

	/// Get the metadata of a path, following a final symlink.
	pub fn metadata(&self, path: &Path) -> tg::Result<Metadata> {
		let metadata = self.metadata_inner(path, true).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
		)?;
		Ok(metadata)
	}

	/// Get the metadata of a path, following a final symlink, or none if the path does not exist.
	pub fn try_metadata(&self, path: &Path) -> tg::Result<Option<Metadata>> {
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
		let metadata = self.metadata_inner(path, false).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the metadata"),
		)?;
		Ok(metadata)
	}

	/// Get the metadata of a path, without following a final symlink, or none if the path does not exist.
	pub fn try_symlink_metadata(&self, path: &Path) -> tg::Result<Option<Metadata>> {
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
		let target = self
			.target(path, false)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::read_link(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					std::fs::read_link(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to read the symlink"),
			)?;
		Ok(target)
	}

	/// Read a file.
	pub fn read(&self, path: &Path) -> tg::Result<Vec<u8>> {
		let contents = self.read_inner(path).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to read the file"),
		)?;
		Ok(contents)
	}

	/// Read a file, or get none if the file does not exist.
	pub fn try_read(&self, path: &Path) -> tg::Result<Option<Vec<u8>>> {
		match self.read_inner(path) {
			Ok(contents) => Ok(Some(contents)),
			Err(error) if is_absent(&error) => Ok(None),
			Err(error) => {
				Err(tg::error!(!error, path = %path.display(), "failed to read the file"))
			},
		}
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
		let file = self
			.target_for_write(path, false)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::clone_file(self.credentials.as_ref(), root, source, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					darwin::clone_file(source, &path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to clone the file"),
			)?;
		Ok(file)
	}

	/// Create a symlink.
	pub fn symlink(&self, target: &Path, path: &Path) -> tg::Result<()> {
		self.target_for_write(path, false)
			.and_then(|object| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = object.linux_parts();
					linux::symlink_at(self.credentials.as_ref(), root, target, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = object;
					std::os::unix::fs::symlink(target, &path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to create the symlink"),
			)?;
		Ok(())
	}

	/// Determine whether a path exists, following a final symlink.
	pub fn try_exists(&self, path: &Path) -> tg::Result<bool> {
		let exists = self
			.target(path, true)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::try_exists(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					std::fs::exists(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to determine if the path exists"),
			)?;
		Ok(exists)
	}

	/// Canonicalize a path, resolving its symlinks and its traversal components, which gives the path as the client names it.
	pub fn canonicalize(&self, path: &Path) -> tg::Result<PathBuf> {
		let output = self
			.target(path, true)
			.and_then(|target| match target {
				#[cfg(target_os = "linux")]
				Target::Beneath {
					path, prefix, root, ..
				} => linux::canonicalize_beneath(self.credentials.as_ref(), root, &path)
					.map(|path| prefix.join(path)),
				#[cfg(target_os = "linux")]
				Target::Path { path: resolved, .. } => {
					let output = linux::canonicalize(self.credentials.as_ref(), &resolved);
					output.map(|output| self.client_path_for_host(path, output))
				},
				#[cfg(target_os = "macos")]
				Target::Path { path: resolved, .. } => {
					let output = tangram_util::fs::canonicalize_sync(&resolved);
					output.map(|output| self.client_path_for_host(path, output))
				},
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to canonicalize the path"),
			)?;
		Ok(output)
	}

	/// Canonicalize the parent of a path, resolving its symlinks and its traversal components, which gives the path as the client names it.
	pub fn canonicalize_parent(&self, path: &Path) -> tg::Result<PathBuf> {
		if !path.is_absolute() {
			return Err(tg::error!(path = %path.display(), "the path must be absolute"));
		}
		let Some(parent) = path.parent() else {
			return Ok(path.to_owned());
		};
		let last = path.components().next_back().unwrap();
		let mut output = match last {
			std::path::Component::ParentDir => return self.canonicalize(path),
			std::path::Component::Prefix(_) | std::path::Component::RootDir => {
				return Err(tg::error!(path = %path.display(), "invalid last component"));
			},
			std::path::Component::CurDir | std::path::Component::Normal(_) => {
				self.canonicalize(parent)?
			},
		};
		if let std::path::Component::Normal(component) = last {
			output.push(component);
		}
		Ok(output)
	}

	/// Remove a file or a symlink.
	pub fn remove_file(&self, path: &Path) -> tg::Result<()> {
		self.target_for_write(path, false)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::unlink_at(
						self.credentials.as_ref(),
						root,
						path,
						rustix::fs::AtFlags::empty(),
					)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					std::fs::remove_file(&path)
				}
			})
			.map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to remove the file"),
			)?;
		Ok(())
	}

	/// Remove a file, a symlink, or a directory and its contents.
	pub fn remove(&self, path: &Path) -> tg::Result<()> {
		self.target_for_write(path, false)
			.and_then(|target| {
				#[cfg(target_os = "linux")]
				{
					let (root, path) = target.linux_parts();
					linux::remove(self.credentials.as_ref(), root, path)
				}
				#[cfg(target_os = "macos")]
				{
					let Target::Path { path, .. } = target;
					tangram_util::fs::remove_sync(&path)
				}
			})
			.map_err(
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

	/// Check read, write, and execute/search access on an open descriptor with the client's credentials.
	#[cfg(target_os = "linux")]
	pub(crate) fn check_access(
		&self,
		fd: std::os::fd::BorrowedFd<'_>,
		read: bool,
		write: bool,
		exec: bool,
	) -> std::io::Result<()> {
		linux::check_access(self.credentials.as_ref(), fd, read, write, exec)
	}

	/// Check read, write, and execute/search access on a path with the client's credentials.
	#[cfg(target_os = "macos")]
	pub(crate) fn check_access_path(
		&self,
		path: &Path,
		read: bool,
		write: bool,
		exec: bool,
	) -> std::io::Result<()> {
		let Target::Path { path, .. } = self.target(path, true)?;
		let mut access = rustix::fs::Access::empty();
		if read {
			access |= rustix::fs::Access::READ_OK;
		}
		if write {
			access |= rustix::fs::Access::WRITE_OK;
		}
		if exec {
			access |= rustix::fs::Access::EXEC_OK;
		}
		rustix::fs::accessat(
			rustix::fs::CWD,
			path.as_ref(),
			access,
			rustix::fs::AtFlags::EACCESS,
		)
		.map_err(std::io::Error::from)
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
		let target = self.target(path, false).map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to get the object"),
		)?;
		let readonly = target.readonly();
		#[cfg(target_os = "linux")]
		{
			let (root, target_path) = target.linux_parts();
			let file = linux::open_object(self.credentials.as_ref(), root, target_path).map_err(
				|error| tg::error!(!error, path = %path.display(), "failed to open the object"),
			)?;
			Ok(PathXattrs {
				file,
				filesystem: self,
				readonly,
			})
		}
		#[cfg(target_os = "macos")]
		{
			let Target::Path { path: resolved, .. } = target;
			Ok(PathXattrs {
				filesystem: self,
				path: resolved.into_owned(),
				readonly,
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

	#[cfg(target_os = "linux")]
	fn roots(&self) -> &[linux::Root] {
		self.roots.get_or_init(|| linux::roots(self))
	}

	fn open_inner(&self, path: &Path) -> std::io::Result<File> {
		let target = self.target(path, true)?;
		#[cfg(target_os = "linux")]
		{
			let (root, path) = target.linux_parts();
			linux::open_at(
				self.credentials.as_ref(),
				root,
				path,
				rustix::fs::OFlags::RDONLY,
				rustix::fs::Mode::empty(),
			)
			.map(File::from)
		}
		#[cfg(target_os = "macos")]
		{
			let Target::Path { path, .. } = target;
			File::open(&path)
		}
	}

	fn read_inner(&self, path: &Path) -> std::io::Result<Vec<u8>> {
		let mut file = self.open_inner(path)?;
		let mut contents = Vec::new();
		std::io::Read::read_to_end(&mut file, &mut contents)?;
		Ok(contents)
	}

	fn metadata_inner(&self, path: &Path, follow: bool) -> std::io::Result<Metadata> {
		let target = self.target(path, follow)?;
		#[cfg(target_os = "linux")]
		{
			let (root, path) = target.linux_parts();
			linux::metadata(self.credentials.as_ref(), root, path, follow)
		}
		#[cfg(target_os = "macos")]
		{
			let Target::Path { path, .. } = target;
			if follow {
				std::fs::metadata(&path)
			} else {
				std::fs::symlink_metadata(&path)
			}
		}
	}

	// Get the object that a client's path names for an operation that writes, which fails for a path in a read-only directory.
	fn target_for_write<'p>(&'p self, path: &'p Path, follow: bool) -> std::io::Result<Target<'p>> {
		let target = self.target(path, follow)?;
		if target.readonly() {
			return Err(std::io::Error::from_raw_os_error(libc::EROFS));
		}
		Ok(target)
	}

	// Get the object that a client's path names, as this thread reaches it.
	fn target<'p>(&'p self, path: &'p Path, follow: bool) -> std::io::Result<Target<'p>> {
		#[cfg(target_os = "macos")]
		if self.credentials.is_some() {
			return Err(std::io::Error::new(
				std::io::ErrorKind::Unsupported,
				darwin::unsupported(),
			));
		}
		if !path.is_absolute() {
			let error = tg::error!("the path must be absolute");
			return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, error));
		}
		match &self.root {
			#[cfg(target_os = "linux")]
			Root::Chroot(_) | Root::Mounts(_) => {
				let _ = follow;
				let root = self
					.roots()
					.iter()
					.filter(|root| path.starts_with(&root.prefix))
					.max_by_key(|root| root.prefix.components().count())
					.ok_or_else(|| {
						let error = tg::error!("the path is not in the sandbox");
						std::io::Error::new(std::io::ErrorKind::NotFound, error)
					})?;
				let fd = root.fd.as_ref().ok_or_else(|| {
					let error = tg::error!("the path's directory is not available");
					std::io::Error::new(std::io::ErrorKind::NotFound, error)
				})?;
				let rest = path.strip_prefix(&root.prefix).unwrap();
				let rest = if rest.as_os_str().is_empty() {
					PathBuf::from(".")
				} else {
					rest.to_owned()
				};
				Ok(Target::Beneath {
					path: rest,
					prefix: &root.prefix,
					readonly: root.readonly,
					root: std::os::fd::AsFd::as_fd(fd.as_ref()),
				})
			},

			Root::Host => {
				let _ = follow;
				let path = match &self.store.alias {
					Some(alias) if path.starts_with(&alias.client) => {
						let rest = path.strip_prefix(&alias.client).unwrap();
						Cow::Owned(alias.server.join(rest))
					},
					_ => Cow::Borrowed(path),
				};
				Ok(Target::Path {
					path,
					readonly: false,
				})
			},

			#[cfg(target_os = "macos")]
			Root::Mounts(mounts) => darwin::target(&self.store, mounts, path, follow),
		}
	}

	// Get the path at which the client names a canonical host path, for a path that the client named in the store at a path of its own.
	fn client_path_for_host(&self, path: &Path, output: PathBuf) -> PathBuf {
		let Some(alias) = &self.store.alias else {
			return output;
		};
		if !path.starts_with(&alias.client) {
			return output;
		}
		match output.strip_prefix(&alias.server) {
			Ok(rest) => alias.client.join(rest),
			Err(_) => output,
		}
	}
}

impl Target<'_> {
	#[cfg(target_os = "linux")]
	fn linux_parts(&self) -> (Option<std::os::fd::BorrowedFd<'_>>, &Path) {
		match self {
			Target::Beneath { path, root, .. } => (Some(*root), path),
			Target::Path { path, .. } => (None, path),
		}
	}

	fn readonly(&self) -> bool {
		match self {
			#[cfg(target_os = "linux")]
			Target::Beneath { readonly, .. } => *readonly,

			Target::Path { readonly, .. } => *readonly,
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
		if self.readonly {
			return Err(std::io::Error::from_raw_os_error(libc::EROFS));
		}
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
		if self.readonly {
			return Err(std::io::Error::from_raw_os_error(libc::EROFS));
		}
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

// Find the mount of a sandbox that contains a path, which is the one with the longest source path.
#[cfg_attr(
	target_os = "linux",
	allow(
		dead_code,
		reason = "only a seatbelt sandbox on macos checks its mounts"
	)
)]
fn find_mount<'a>(mounts: &'a [Mount], path: &Path) -> Option<&'a Mount> {
	mounts
		.iter()
		.filter(|mount| path.starts_with(&mount.source))
		.max_by_key(|mount| mount.source.components().count())
}

// Determine whether an error reports that a path does not exist.
fn is_absent(error: &std::io::Error) -> bool {
	matches!(
		error.kind(),
		std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
	)
}

// Read the entries of a directory at a path that this thread uses directly.
fn read_dir(path: &Path) -> std::io::Result<Vec<Entry>> {
	std::fs::read_dir(path)?
		.map(|entry| {
			let entry = entry?;
			let file_type = entry.file_type()?;
			let name = entry.file_name();
			let entry = Entry { file_type, name };
			Ok(entry)
		})
		.collect()
}
