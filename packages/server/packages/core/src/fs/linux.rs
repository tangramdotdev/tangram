use {
	super::Entry,
	crate::context::Credentials,
	io_uring::types,
	rustix::fs::{AtFlags, FileType, Mode, OFlags, ResolveFlags},
	std::{
		ffi::{CString, OsString},
		fs::{File, Metadata},
		mem::DropGuard,
		os::{
			fd::{AsFd, AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd},
			unix::ffi::OsStringExt as _,
		},
		path::{Component, Path, PathBuf},
		sync::OnceLock,
	},
	xattr::FileExt as _,
};

pub(super) mod uring;

static CREDENTIALS: OnceLock<Credentials> = OnceLock::new();

/// Check whether `io_uring` batching should be used for these credentials.
pub(super) fn supports_batch(credentials: Option<&Credentials>) -> bool {
	credentials.is_some() && uring::is_available()
}

/// Run a closure with this thread's filesystem credentials temporarily switched to `credentials`, restoring the server's credentials via a `DropGuard`. Used once per `(thread, user)` to register an `io_uring` personality, and as a fallback when `io_uring` or a specific opcode is unavailable.
pub(super) fn with_credentials<T>(
	credentials: &Credentials,
	f: impl FnOnce() -> std::io::Result<T>,
) -> std::io::Result<T> {
	let server = server_credentials()?;
	let restore: fn(&'static Credentials) = |server| {
		if let Err(error) = switch(server) {
			tracing::error!(?error, "failed to act as the server again");
			std::process::abort();
		}
	};
	let _guard = DropGuard::new(server, restore);
	switch(credentials)?;
	f()
}

/// Open a path relative to an optional root directory, using `io_uring` with a registered personality when `credentials` is set.
pub(super) fn open_at(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
	flags: OFlags,
	mode: Mode,
) -> std::io::Result<OwnedFd> {
	let flags = flags | OFlags::CLOEXEC;
	let Some(credentials) = credentials else {
		return open_at_direct(root, path, flags, mode);
	};
	let dirfd = root.map_or(libc::AT_FDCWD, |root| root.as_raw_fd());
	let resolve = if root.is_some() {
		libc::RESOLVE_BENEATH
	} else {
		0
	};
	let how = types::OpenHow::new()
		.flags(u64::from(flags.bits()))
		.mode(u64::from(mode.bits()))
		.resolve(resolve);
	if let Some(result) = uring::openat2(credentials, dirfd, path, &how) {
		return result;
	}
	with_credentials(credentials, || open_at_direct(root, path, flags, mode))
}

/// Create a directory relative to an optional root directory.
pub(super) fn mkdir_at(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
	mode: Mode,
) -> std::io::Result<()> {
	let (dir, name) = open_parent(credentials, root, path)?;
	let dirfd = dir.as_ref().map_or(rustix::fs::CWD, AsFd::as_fd);
	let Some(credentials) = credentials else {
		rustix::fs::mkdirat(dirfd, name, mode)?;
		return Ok(());
	};
	if let Some(result) = uring::mkdirat(credentials, dirfd.as_raw_fd(), name, mode.bits()) {
		return result;
	}
	with_credentials(credentials, || {
		rustix::fs::mkdirat(dirfd, name, mode).map_err(std::io::Error::from)
	})
}

/// Create a symlink relative to an optional root directory.
pub(super) fn symlink_at(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	target: &Path,
	path: &Path,
) -> std::io::Result<()> {
	let (dir, name) = open_parent(credentials, root, path)?;
	let dirfd = dir.as_ref().map_or(rustix::fs::CWD, AsFd::as_fd);
	let Some(credentials) = credentials else {
		rustix::fs::symlinkat(target, dirfd, name)?;
		return Ok(());
	};
	if let Some(result) = uring::symlinkat(credentials, dirfd.as_raw_fd(), target, name) {
		return result;
	}
	with_credentials(credentials, || {
		rustix::fs::symlinkat(target, dirfd, name).map_err(std::io::Error::from)
	})
}

/// Remove a file or empty directory relative to an optional root directory.
pub(super) fn unlink_at(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
	flags: AtFlags,
) -> std::io::Result<()> {
	let (dir, name) = open_parent(credentials, root, path)?;
	let dirfd = dir.as_ref().map_or(rustix::fs::CWD, AsFd::as_fd);
	let Some(credentials) = credentials else {
		rustix::fs::unlinkat(dirfd, name, flags)?;
		return Ok(());
	};
	let raw_flags = if flags.contains(AtFlags::REMOVEDIR) {
		libc::AT_REMOVEDIR
	} else {
		0
	};
	if let Some(result) = uring::unlinkat(credentials, dirfd.as_raw_fd(), name, raw_flags) {
		return result;
	}
	with_credentials(credentials, || {
		rustix::fs::unlinkat(dirfd, name, flags).map_err(std::io::Error::from)
	})
}

/// Create a directory and its missing parents.
pub(super) fn create_dir_all(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<()> {
	if credentials.is_none() && root.is_none() {
		return std::fs::create_dir_all(path);
	}
	let mut current = PathBuf::new();
	for component in path.components() {
		match component {
			Component::RootDir => {
				current.push(component.as_os_str());
				continue;
			},
			Component::CurDir => continue,
			_ => current.push(component.as_os_str()),
		}
		match mkdir_at(credentials, root, &current, Mode::from_raw_mode(0o777)) {
			Ok(()) => (),
			Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
				let meta = metadata(credentials, root, &current, true)?;
				if !meta.is_dir() {
					return Err(error);
				}
			},
			Err(error) => return Err(error),
		}
	}
	Ok(())
}

/// Read the entries of a directory.
pub(super) fn read_dir(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<Vec<Entry>> {
	if credentials.is_none() && root.is_none() {
		return super::read_dir(path);
	}
	let fd = open_at(
		credentials,
		root,
		path,
		OFlags::RDONLY | OFlags::DIRECTORY,
		Mode::empty(),
	)?;
	super::read_dir(&descriptor_path(&fd))
}

/// Get the metadata of a path.
pub(super) fn metadata(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
	follow: bool,
) -> std::io::Result<Metadata> {
	if credentials.is_none() && root.is_none() {
		return if follow {
			std::fs::metadata(path)
		} else {
			std::fs::symlink_metadata(path)
		};
	}
	let flags = if follow {
		OFlags::PATH
	} else {
		OFlags::PATH | OFlags::NOFOLLOW
	};
	let fd = open_at(credentials, root, path, flags, Mode::empty())?;
	File::from(fd).metadata()
}

/// Read the target of a symlink.
pub(super) fn read_link(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<PathBuf> {
	if credentials.is_none() && root.is_none() {
		return std::fs::read_link(path);
	}
	let fd = open_at(
		credentials,
		root,
		path,
		OFlags::PATH | OFlags::NOFOLLOW,
		Mode::empty(),
	)?;
	let target = rustix::fs::readlinkat(&fd, "", Vec::new())?;
	let target = PathBuf::from(OsString::from_vec(target.into_bytes()));
	Ok(target)
}

/// Determine whether a path exists, following a final symlink.
pub(super) fn try_exists(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<bool> {
	if credentials.is_none() && root.is_none() {
		return std::fs::exists(path);
	}
	match open_at(credentials, root, path, OFlags::PATH, Mode::empty()) {
		Ok(_) => Ok(true),
		Err(error) if super::is_absent(&error) => Ok(false),
		Err(error) => Err(error),
	}
}

/// Canonicalize a host path, resolving its symlinks and traversal components.
pub(super) fn canonicalize(
	credentials: Option<&Credentials>,
	path: &Path,
) -> std::io::Result<PathBuf> {
	if credentials.is_none() {
		return tangram_util::fs::canonicalize_sync(path);
	}
	let fd = open_at(credentials, None, path, OFlags::PATH, Mode::empty())?;
	std::fs::read_link(descriptor_path(&fd))
}

/// Create a file as a clone of a source file, removing it if the filesystem cannot clone it.
pub(super) fn clone_file(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	source: &File,
	path: &Path,
) -> std::io::Result<File> {
	let fd = open_at(
		credentials,
		root,
		path,
		OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL,
		Mode::from_raw_mode(0o666),
	)?;
	let destination = File::from(fd);
	if let Err(error) = clone_into(source, &destination) {
		drop(destination);
		unlink_at(credentials, root, path, AtFlags::empty()).ok();
		return Err(error);
	}
	Ok(destination)
}

/// Clone `source` into an already-opened writable `destination` file via `FICLONE`.
pub(super) fn clone_into(source: &File, destination: &File) -> std::io::Result<()> {
	// SAFETY: Both descriptors are open files and `FICLONE` takes the source descriptor as its argument.
	let ret = unsafe { libc::ioctl(destination.as_raw_fd(), libc::FICLONE, source.as_raw_fd()) };
	if ret != 0 {
		return Err(std::io::Error::last_os_error());
	}
	Ok(())
}

/// Remove a file, a symlink, or a directory and its contents.
pub(super) fn remove(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<()> {
	if credentials.is_none() && root.is_none() {
		return tangram_util::fs::remove_sync(path);
	}
	remove_inner(credentials, root, path)
}

fn remove_inner(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<()> {
	let fd = open_at(
		credentials,
		root,
		path,
		OFlags::PATH | OFlags::NOFOLLOW,
		Mode::empty(),
	)?;
	let stat = rustix::fs::fstat(&fd)?;
	let file_type = FileType::from_raw_mode(stat.st_mode);
	if file_type != FileType::Symlink {
		let mode = if file_type == FileType::Directory {
			0o700
		} else {
			0o600
		};
		if stat.st_mode & mode != mode {
			let permissions =
				std::os::unix::fs::PermissionsExt::from_mode((stat.st_mode & 0o7777) | mode);
			let fd_path = descriptor_path(&fd);
			if let Some(credentials) = credentials {
				with_credentials(credentials, || {
					std::fs::set_permissions(&fd_path, permissions)
				})
				.ok();
			} else {
				std::fs::set_permissions(&fd_path, permissions).ok();
			}
		}
	}
	drop(fd);
	if file_type == FileType::Directory {
		for entry in read_dir(credentials, root, path)? {
			remove_inner(credentials, root, &path.join(entry.name))?;
		}
		unlink_at(credentials, root, path, AtFlags::REMOVEDIR)?;
	} else {
		unlink_at(credentials, root, path, AtFlags::empty())?;
	}
	Ok(())
}

/// Open an object without following a final symlink, for reading or writing its extended attributes.
pub(super) fn open_object(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &Path,
) -> std::io::Result<File> {
	let fd = open_at(
		credentials,
		root,
		path,
		OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK,
		Mode::empty(),
	)?;
	Ok(File::from(fd))
}

/// Get an extended attribute from an open file descriptor.
pub(super) fn fget_xattr(
	credentials: Option<&Credentials>,
	file: &File,
	name: &str,
) -> std::io::Result<Option<Vec<u8>>> {
	let Some(credentials) = credentials else {
		return file.get_xattr(name);
	};
	let cname = CString::new(name).map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
	if let Some(result) = uring::fgetxattr(credentials, file.as_raw_fd(), &cname) {
		return result;
	}
	with_credentials(credentials, || file.get_xattr(name))
}

/// Set an extended attribute on an open file descriptor.
pub(super) fn fset_xattr(
	credentials: Option<&Credentials>,
	file: &File,
	name: &str,
	value: &[u8],
) -> std::io::Result<()> {
	let Some(credentials) = credentials else {
		return file.set_xattr(name, value);
	};
	let cname = CString::new(name).map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
	if let Some(result) = uring::fsetxattr(credentials, file.as_raw_fd(), &cname, value) {
		return result;
	}
	with_credentials(credentials, || file.set_xattr(name, value))
}

/// Remove an extended attribute from an open file descriptor.
pub(super) fn fremove_xattr(
	credentials: Option<&Credentials>,
	file: &File,
	name: &str,
) -> std::io::Result<()> {
	let Some(credentials) = credentials else {
		return file.remove_xattr(name);
	};
	with_credentials(credentials, || file.remove_xattr(name))
}

/// Construct a `/proc/self/fd/<fd>` path for an open file descriptor.
pub(super) fn descriptor_path(fd: impl AsFd) -> PathBuf {
	PathBuf::from(format!("/proc/self/fd/{}", fd.as_fd().as_raw_fd()))
}

/// Convert an owned `CString` name for `FSETXATTR`.
pub(super) fn name_to_cstring(name: &str) -> std::io::Result<CString> {
	CString::new(name).map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))
}

/// Construct an `OpenHow` for `BatchOp::CreateFile`.
pub(super) fn create_open_how(beneath: bool) -> types::OpenHow {
	let flags = OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::CLOEXEC;
	let resolve = if beneath { libc::RESOLVE_BENEATH } else { 0 };
	types::OpenHow::new()
		.flags(u64::from(flags.bits()))
		.mode(0o666)
		.resolve(resolve)
}

/// Convert a raw fd returned by `io_uring` into a `File`.
pub(super) unsafe fn file_from_raw_fd(fd: i32) -> File {
	// SAFETY: Caller guarantees `fd` is a newly opened valid file descriptor.
	unsafe { File::from_raw_fd(fd) }
}

fn open_at_direct(
	root: Option<BorrowedFd<'_>>,
	path: &Path,
	flags: OFlags,
	mode: Mode,
) -> std::io::Result<OwnedFd> {
	if let Some(root) = root {
		let fd = rustix::fs::openat2(root, path, flags, mode, ResolveFlags::BENEATH)?;
		return Ok(fd);
	}
	let fd = rustix::fs::openat(rustix::fs::CWD, path, flags, mode)?;
	Ok(fd)
}

// Open the parent directory beneath `root` when confined, or return `(None, path)` for a host path.
fn open_parent<'a>(
	credentials: Option<&Credentials>,
	root: Option<BorrowedFd<'_>>,
	path: &'a Path,
) -> std::io::Result<(Option<OwnedFd>, &'a Path)> {
	let Some(root) = root else {
		return Ok((None, path));
	};
	let (parent, name) = split(path)?;
	let dir = open_at(
		credentials,
		Some(root),
		parent,
		OFlags::PATH | OFlags::DIRECTORY,
		Mode::empty(),
	)?;
	Ok((Some(dir), Path::new(name)))
}

fn split(path: &Path) -> std::io::Result<(&Path, &std::ffi::OsStr)> {
	let name = path
		.file_name()
		.ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
	let parent = match path.parent() {
		Some(parent) if !parent.as_os_str().is_empty() => parent,
		_ => Path::new("."),
	};
	Ok((parent, name))
}

// Get the server's credentials, cached once for the process.
fn server_credentials() -> std::io::Result<&'static Credentials> {
	if let Some(credentials) = CREDENTIALS.get() {
		return Ok(credentials);
	}
	// SAFETY: These calls have no preconditions.
	let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
	let groups = groups()?;
	let credentials = Credentials { gid, groups, uid };
	let credentials = CREDENTIALS.get_or_init(|| credentials);
	Ok(credentials)
}

// Switch the filesystem identity of this thread, which is its fsuid, its fsgid, and its supplementary groups, and confirm that the switch took effect.
fn switch(credentials: &Credentials) -> std::io::Result<()> {
	// Set the supplementary groups of only this thread with the raw syscall, because the libc wrapper sets the groups of every thread in the process.
	// SAFETY: The pointer and the length describe a valid slice of gids.
	let ret = unsafe {
		libc::syscall(
			libc::SYS_setgroups,
			credentials.groups.len(),
			credentials.groups.as_ptr(),
		)
	};
	if ret != 0 {
		return Err(std::io::Error::last_os_error());
	}

	// Set the fsgid and the fsuid, last, so that the thread keeps the capability to set its groups and its fsgid until then. Each call returns only the previous value, so a second call with an invalid value, which changes nothing, gets the current value.
	// SAFETY: These calls have no preconditions.
	let (gid, uid) = unsafe {
		libc::setfsgid(credentials.gid);
		let gid = libc::setfsgid(u32::MAX);
		libc::setfsuid(credentials.uid);
		let uid = libc::setfsuid(u32::MAX);
		(gid, uid)
	};

	// Confirm the switch.
	if u32::try_from(gid).ok() != Some(credentials.gid) {
		return Err(std::io::Error::other("failed to set the fsgid"));
	}
	if u32::try_from(uid).ok() != Some(credentials.uid) {
		return Err(std::io::Error::other("failed to set the fsuid"));
	}

	Ok(())
}

// Get the supplementary groups of this thread.
fn groups() -> std::io::Result<Vec<u32>> {
	loop {
		// SAFETY: A size of zero returns the number of groups without writing.
		let count = unsafe { libc::getgroups(0, std::ptr::null_mut()) };
		let count = usize::try_from(count).map_err(|_| std::io::Error::last_os_error())?;
		let mut groups = vec![0; count];
		let size = libc::c_int::try_from(count).map_err(std::io::Error::other)?;
		// SAFETY: The buffer is valid for writes of the size that is passed.
		let ret = unsafe { libc::getgroups(size, groups.as_mut_ptr()) };
		if ret >= 0 {
			let len = usize::try_from(ret).map_err(std::io::Error::other)?;
			groups.truncate(len);
			return Ok(groups);
		}
		let error = std::io::Error::last_os_error();
		if error.raw_os_error() != Some(libc::EINVAL) {
			return Err(error);
		}
	}
}
