use {
	futures::FutureExt as _,
	std::{
		os::unix::fs::{MetadataExt as _, PermissionsExt as _},
		path::{Path, PathBuf},
	},
};

#[derive(Debug)]
pub struct Temp {
	path: Option<PathBuf>,
	preserve: bool,
}

impl Temp {
	pub fn new() -> std::io::Result<Self> {
		Self::new_in(std::env::temp_dir())
	}

	pub fn new_in(path: impl AsRef<Path>) -> std::io::Result<Self> {
		const ENCODING: data_encoding::Encoding = data_encoding_macro::new_encoding! {
			symbols: "0123456789abcdefghjkmnpqrstvwxyz",
		};
		let id = uuid::Uuid::now_v7();
		let id = ENCODING.encode(&id.into_bytes());
		let path = path.as_ref().join(id);
		Ok(Self {
			path: Some(path),
			preserve: false,
		})
	}

	#[must_use]
	pub fn preserve(mut self, preserve: bool) -> Self {
		self.preserve = preserve;
		self
	}

	#[must_use]
	pub fn path(&self) -> &Path {
		self.path
			.as_deref()
			.expect("expected the temp path to exist")
	}

	#[must_use]
	pub fn into_path(mut self) -> PathBuf {
		self.path.take().expect("expected the temp path to exist")
	}
}

impl AsRef<Path> for Temp {
	fn as_ref(&self) -> &Path {
		self.path()
	}
}

impl Drop for Temp {
	fn drop(&mut self) {
		if self.preserve {
			return;
		}
		if let Some(path) = self.path.take() {
			remove_sync(&path).ok();
		}
	}
}

pub async fn canonicalize(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	let path = path.as_ref().to_owned();
	let output = tokio::task::spawn_blocking(move || canonicalize_sync(path))
		.await
		.map_err(std::io::Error::other)??;
	Ok(output)
}

pub fn canonicalize_sync(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	let path = path.as_ref();
	#[cfg(target_os = "linux")]
	if let Some(output) = try_canonicalize_descriptor_path(path)? {
		return Ok(output);
	}
	std::fs::canonicalize(path)
}

pub async fn canonicalize_parent(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	let path = std::path::absolute(path)?;
	let Some(parent) = path.parent() else {
		return Ok(path);
	};
	let last = path.components().next_back().unwrap();
	if last == std::path::Component::ParentDir {
		return canonicalize(&path).await;
	}
	let mut path = canonicalize(parent).await?;
	match last {
		std::path::Component::Prefix(_) | std::path::Component::RootDir => {
			return Err(std::io::Error::other("invalid last component"));
		},
		std::path::Component::CurDir => (),
		std::path::Component::ParentDir => unreachable!(),
		std::path::Component::Normal(component) => {
			path.push(component);
		},
	}
	Ok(path)
}

pub fn canonicalize_parent_sync(path: impl AsRef<Path>) -> std::io::Result<PathBuf> {
	let path = std::path::absolute(path)?;
	let Some(parent) = path.parent() else {
		return Ok(path);
	};
	let last = path.components().next_back().unwrap();
	if last == std::path::Component::ParentDir {
		return canonicalize_sync(&path);
	}
	let mut path = canonicalize_sync(parent)?;
	match last {
		std::path::Component::Prefix(_) | std::path::Component::RootDir => {
			return Err(std::io::Error::other("invalid last component"));
		},
		std::path::Component::CurDir => (),
		std::path::Component::ParentDir => unreachable!(),
		std::path::Component::Normal(component) => {
			path.push(component);
		},
	}
	Ok(path)
}

/// Return whether any process has the file open for writing, which is the condition under which Linux refuses to execute it. On other platforms, this is always false.
pub fn has_writers_sync(path: impl AsRef<Path>) -> std::io::Result<bool> {
	#[cfg(target_os = "linux")]
	{
		let file = std::fs::File::open(path)?;
		has_writers_with_file_sync(&file)
	}
	#[cfg(not(target_os = "linux"))]
	{
		let _ = path;
		Ok(false)
	}
}

/// Return whether any process has a file open for writing, given the file opened for reading. On other platforms, this is always false.
pub fn has_writers_with_file_sync(file: &std::fs::File) -> std::io::Result<bool> {
	#[cfg(target_os = "linux")]
	{
		use std::os::fd::AsRawFd as _;

		// Handle the signal that the kernel sends if another process opens the file for writing while the lease is held.
		static HANDLER: std::sync::Once = std::sync::Once::new();
		HANDLER.call_once(handle_lease_break_signal);

		// Attempt to acquire a read lease, which the kernel grants only if no process has the file open for writing.
		let fd = file.as_raw_fd();
		// SAFETY: The file descriptor is open for the duration of the call.
		let result = unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_RDLCK) };
		if result != 0 {
			let error = std::io::Error::last_os_error();
			if error.raw_os_error() == Some(libc::EAGAIN) {
				return Ok(true);
			}
			return Err(error);
		}

		// Release the lease, so that a copy of the file descriptor in a forked child process does not keep it.
		// SAFETY: The file descriptor is open for the duration of the call.
		unsafe { libc::fcntl(fd, libc::F_SETLEASE, libc::F_UNLCK) };

		Ok(false)
	}
	#[cfg(not(target_os = "linux"))]
	{
		let _ = file;
		Ok(false)
	}
}

pub async fn remove(path: impl AsRef<Path>) -> std::io::Result<()> {
	let path = path.as_ref().to_owned();
	tokio::task::spawn_blocking(move || remove_sync(&path))
		.map(|result| match result {
			Err(error) if error.is_cancelled() => {
				tracing::error!(?error);
				Ok(Ok(()))
			},
			_ => result,
		})
		.await
		.unwrap()
}

pub fn remove_sync(path: impl AsRef<Path>) -> std::io::Result<()> {
	remove_sync_with_callback(path, |_| {})?;
	Ok(())
}

/// Remove a path recursively, calling the callback with each entry's metadata after deleting it.
pub fn remove_sync_with_callback(
	path: impl AsRef<Path>,
	mut callback: impl FnMut(&std::fs::Metadata),
) -> std::io::Result<()> {
	fn inner(path: &Path, callback: &mut impl FnMut(&std::fs::Metadata)) -> std::io::Result<()> {
		// Get the metadata.
		let metadata = std::fs::symlink_metadata(path)?;

		// Restore access only to directories because changing a file's permissions would affect its other hard links.
		if metadata.is_dir() {
			let permissions = std::fs::Permissions::from_mode(metadata.mode() | 0o700);
			std::fs::set_permissions(path, permissions)?;
			for entry in std::fs::read_dir(path)? {
				inner(&entry?.path(), callback)?;
			}
			std::fs::remove_dir(path)?;
		} else {
			std::fs::remove_file(path)?;
		}
		callback(&metadata);

		Ok(())
	}

	inner(path.as_ref(), &mut callback)?;

	Ok(())
}

/// Atomically exchange two existing files or directories.
pub fn rename_exchange_sync(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> std::io::Result<()> {
	rustix::fs::renameat_with(
		rustix::fs::CWD,
		src.as_ref(),
		rustix::fs::CWD,
		dst.as_ref(),
		rustix::fs::RenameFlags::EXCHANGE,
	)
	.map_err(std::io::Error::from)?;

	Ok(())
}

/// Rename a file or directory atomically, failing if the destination already exists.
pub fn rename_noreplace_sync(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> std::io::Result<()> {
	// On macOS, rustix maps NOREPLACE to renameatx_np's RENAME_EXCL, so both platforms report EEXIST when the destination exists.
	rustix::fs::renameat_with(
		rustix::fs::CWD,
		src.as_ref(),
		rustix::fs::CWD,
		dst.as_ref(),
		rustix::fs::RenameFlags::NOREPLACE,
	)
	.map_err(std::io::Error::from)?;

	Ok(())
}

/// Rename a file or directory atomically, failing if the destination already exists.
pub async fn rename_noreplace(src: impl AsRef<Path>, dst: impl AsRef<Path>) -> std::io::Result<()> {
	let src = src.as_ref().to_owned();
	let dst = dst.as_ref().to_owned();
	tokio::task::spawn_blocking(move || rename_noreplace_sync(&src, &dst))
		.await
		.map_err(std::io::Error::other)?
}

/// Set a path's modification time and synchronize the change.
pub fn set_modified_sync(
	path: impl AsRef<Path>,
	modified: std::time::SystemTime,
) -> std::io::Result<()> {
	let file = std::fs::File::open(path)?;
	let times = std::fs::FileTimes::new().set_modified(modified);
	file.set_times(times)?;
	file.sync_all()?;
	Ok(())
}

/// Synchronize a path and all regular files and directories beneath it.
pub fn sync_recursive_sync(path: impl AsRef<Path>) -> std::io::Result<()> {
	fn inner(path: &Path) -> std::io::Result<()> {
		let metadata = std::fs::symlink_metadata(path)?;
		if metadata.is_dir() {
			for entry in std::fs::read_dir(path)? {
				inner(&entry?.path())?;
			}
		} else if !metadata.is_file() {
			return Ok(());
		}

		std::fs::File::open(path)?.sync_all()?;
		Ok(())
	}

	inner(path.as_ref())
}

/// Install a handler that does nothing for the signal that the kernel sends to break a lease, whose default action is to terminate the process, unless a handler is already installed.
#[cfg(target_os = "linux")]
fn handle_lease_break_signal() {
	extern "C" fn handler(_: libc::c_int) {}

	// SAFETY: The actions are valid for the duration of the calls, and the handler does nothing, so it is safe to run at any time.
	unsafe {
		let mut action = std::mem::zeroed::<libc::sigaction>();
		if libc::sigaction(libc::SIGIO, std::ptr::null(), &raw mut action) != 0
			|| action.sa_sigaction != libc::SIG_DFL
		{
			return;
		}
		action.sa_sigaction = handler as extern "C" fn(libc::c_int) as libc::sighandler_t;
		action.sa_flags = libc::SA_RESTART;
		libc::sigemptyset(&raw mut action.sa_mask);
		libc::sigaction(libc::SIGIO, &raw const action, std::ptr::null_mut());
	}
}

#[cfg(target_os = "linux")]
fn try_canonicalize_descriptor_path(path: &Path) -> std::io::Result<Option<PathBuf>> {
	use {
		rustix::fs::{AtFlags, Mode, OFlags, StatxFlags},
		std::os::fd::AsRawFd as _,
	};

	let Ok(suffix) = path.strip_prefix("/proc/self/fd") else {
		return Ok(None);
	};
	let Some(std::path::Component::Normal(number)) = suffix.components().next() else {
		return Ok(None);
	};
	if number
		.to_str()
		.and_then(|number| number.parse::<u32>().ok())
		.is_none()
	{
		return Ok(None);
	}

	// Preserve the descriptor anchor when the resolved path stays in its mount.
	// Detached mounts have no host pathname, so realpath would resolve their paths in the wrong filesystem.
	let root = Path::new("/proc/self/fd").join(number);
	let root_fd = rustix::fs::open(&root, OFlags::PATH | OFlags::CLOEXEC, Mode::empty())?;
	let fd = rustix::fs::open(path, OFlags::PATH | OFlags::CLOEXEC, Mode::empty())?;
	let root_stat = rustix::fs::statx(&root_fd, "", AtFlags::EMPTY_PATH, StatxFlags::MNT_ID)?;
	let stat = rustix::fs::statx(
		&fd,
		"",
		AtFlags::EMPTY_PATH,
		StatxFlags::MNT_ID | StatxFlags::INO,
	)?;
	if root_stat.stx_mask & StatxFlags::MNT_ID.bits() == 0
		|| stat.stx_mask & StatxFlags::MNT_ID.bits() == 0
	{
		return Err(std::io::Error::other(
			"the filesystem does not report mount IDs",
		));
	}
	let root_target = std::fs::read_link(format!("/proc/self/fd/{}", root_fd.as_raw_fd()))?;
	let target = std::fs::read_link(format!("/proc/self/fd/{}", fd.as_raw_fd()))?;
	if root_stat.stx_mnt_id == stat.stx_mnt_id
		&& let Ok(suffix) = target.strip_prefix(root_target)
	{
		return Ok(Some(root.join(suffix)));
	}

	// A symlink can leave the anchor, but its target must have a reachable host path.
	let output = std::fs::canonicalize(target)?;
	let target_stat = rustix::fs::statx(
		rustix::fs::CWD,
		&output,
		AtFlags::empty(),
		StatxFlags::MNT_ID | StatxFlags::INO,
	)?;
	if target_stat.stx_mnt_id != stat.stx_mnt_id || target_stat.stx_ino != stat.stx_ino {
		return Err(std::io::Error::other(
			"the resolved path is outside the descriptor mount and has no matching host path",
		));
	}

	Ok(Some(output))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
	use {
		super::*,
		std::os::{fd::AsRawFd as _, unix::fs::symlink},
	};

	#[test]
	fn canonicalize_descriptor_paths() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir_all(temp.path().join("directory")).unwrap();
		std::fs::write(temp.path().join("directory/file"), b"contents").unwrap();
		symlink("directory", temp.path().join("link")).unwrap();
		symlink("missing", temp.path().join("dangling")).unwrap();
		symlink("loop", temp.path().join("loop")).unwrap();
		symlink("/dev/null", temp.path().join("outside")).unwrap();
		let directory = std::fs::File::open(temp.path()).unwrap();
		let root = PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));

		assert_eq!(
			canonicalize_sync(root.join("link/../directory/file")).unwrap(),
			root.join("directory/file")
		);
		assert_eq!(
			canonicalize_parent_sync(root.join("link/new")).unwrap(),
			root.join("directory/new")
		);
		assert_eq!(
			canonicalize_parent_sync(root.join("directory/..")).unwrap(),
			root
		);
		assert_eq!(
			canonicalize_parent_sync(root.join("dangling")).unwrap(),
			root.join("dangling")
		);
		assert_eq!(
			canonicalize_sync(root.join("outside")).unwrap(),
			Path::new("/dev/null")
		);
		assert_eq!(
			canonicalize_sync(root.join("..")).unwrap(),
			temp.path().parent().unwrap()
		);
		assert!(canonicalize_sync(root.join("dangling")).is_err());
		assert!(canonicalize_sync(root.join("loop")).is_err());
		assert_eq!(
			canonicalize_sync(temp.path().join("link/file")).unwrap(),
			temp.path().join("directory/file")
		);
	}

	#[test]
	fn has_writers() {
		let temp = Temp::new().unwrap();
		let file = std::fs::File::create(temp.path()).unwrap();
		assert!(has_writers_sync(temp.path()).unwrap());
		drop(file);
		assert!(!has_writers_sync(temp.path()).unwrap());
	}

	#[test]
	fn removing_a_tree_preserves_permissions_on_other_hard_links() {
		let temp = Temp::new().unwrap();
		let tree = temp.path().join("tree");
		std::fs::create_dir_all(&tree).unwrap();
		let source = temp.path().join("source");
		std::fs::write(&source, b"contents").unwrap();
		std::fs::hard_link(&source, tree.join("link")).unwrap();
		std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o444)).unwrap();
		std::fs::set_permissions(&tree, std::fs::Permissions::from_mode(0o500)).unwrap();
		remove_sync(&tree).unwrap();
		let metadata = std::fs::metadata(&source).unwrap();
		assert_eq!(metadata.nlink(), 1);
		assert_eq!(metadata.mode() & 0o777, 0o444);
	}
}
