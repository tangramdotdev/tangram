use {
	bytes::Bytes,
	std::{
		ffi::{CString, OsStr},
		os::{
			fd::{AsFd as _, AsRawFd as _, FromRawFd as _, OwnedFd, RawFd},
			unix::ffi::OsStrExt as _,
		},
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
};

const AT_RECURSIVE: libc::c_uint = 0x8000;
const RESOLVE_BENEATH: u64 = 0x08;
const RESOLVE_NO_MAGICLINKS: u64 = 0x02;
const RESOLVE_NO_SYMLINKS: u64 = 0x04;
const MOUNT_ATTR_NODEV: u64 = 0x0000_0004;
const MOUNT_ATTR_NOEXEC: u64 = 0x0000_0008;
const MOUNT_ATTR_NOSUID: u64 = 0x0000_0002;
const MOUNT_ATTR_RDONLY: u64 = 0x0000_0001;

pub(crate) type Sources = std::collections::BTreeMap<RawFd, (OwnedFd, bool)>;

/// The caller's on-disk identities and the host identities of the sandbox workload.
#[derive(
	Clone, Copy, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct MountMapping {
	pub(crate) gid: u32,
	pub(crate) uid: u32,
	pub(crate) workload_gid: u32,
	pub(crate) workload_uid: u32,
}

#[derive(Clone, Copy, Debug, Default)]
struct MountAttributes {
	nodev: bool,
	noexec: bool,
	nosuid: bool,
	readonly: bool,
}

#[derive(
	Clone,
	Debug,
	Default,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
)]
#[deser(default, deny_unknown_fields)]
#[serde(default, deny_unknown_fields)]
pub struct Arg {
	pub binds: Vec<Bind>,
	pub devs: Vec<PathBuf>,
	pub filesystem_mount_fd: Option<RawFd>,
	pub nodev: bool,
	pub nosuid: bool,
	pub overlay_sources: Vec<PathBuf>,
	pub overlays: Vec<Overlay>,
	pub procs: Vec<PathBuf>,
	pub ro_binds: Vec<Bind>,
	pub tmpfs: Vec<PathBuf>,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Bind {
	#[deser(default)]
	#[serde(default)]
	pub devices: bool,

	#[deser(default)]
	#[serde(default)]
	pub fd: Option<RawFd>,

	pub source: PathBuf,

	pub target: PathBuf,
}

#[derive(
	Clone, Debug, deser::Deserialize, deser::Serialize, serde::Deserialize, serde::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct Overlay {
	pub target: PathBuf,
	pub upperdir: PathBuf,
	pub workdir: PathBuf,
}

pub(crate) fn validate(arg: &Arg) -> tg::Result<()> {
	// Validate the sources and inherited descriptors.
	if let Some(fd) = arg.filesystem_mount_fd {
		crate::linux::validate_descriptor(fd)?;
	}
	for bind in arg.binds.iter().chain(&arg.ro_binds) {
		if let Some(fd) = bind.fd {
			crate::linux::validate_descriptor(fd)?;
		} else {
			validate_path(&bind.source, false)?;
		}
	}
	if !arg.overlays.is_empty() && arg.overlay_sources.is_empty() {
		return Err(tg::error!(
			"an overlay requires at least one overlay source"
		));
	}
	for path in &arg.overlay_sources {
		validate_path(path, false)?;
	}
	for overlay in &arg.overlays {
		validate_path(&overlay.upperdir, false)?;
		validate_path(&overlay.workdir, false)?;
		if overlay.upperdir == overlay.workdir {
			return Err(tg::error!(
				"the overlay upper and work directories must differ"
			));
		}
	}

	// Validate the targets before performing any mount operations.
	let mut targets = std::collections::BTreeSet::new();
	for target in arg
		.binds
		.iter()
		.chain(&arg.ro_binds)
		.map(|bind| &bind.target)
		.chain(arg.overlays.iter().map(|overlay| &overlay.target))
		.chain(&arg.devs)
		.chain(&arg.procs)
		.chain(&arg.tmpfs)
	{
		validate_path(target, true)?;
		if !targets.insert(target) {
			return Err(
				tg::error!(target = %target.display(), "duplicate mount targets are not supported"),
			);
		}
	}
	if arg
		.devs
		.iter()
		.chain(&arg.procs)
		.any(|path| path == Path::new("/"))
	{
		return Err(tg::error!("device and proc mounts cannot replace the root"));
	}

	Ok(())
}

/// Clone the caller's pinned sources while they still belong to the current mount namespace, before the sandbox loses permission to traverse their parents.
pub(crate) fn prepare_sources(
	fds: impl Iterator<Item = (RawFd, bool)>,
	mapping: Option<MountMapping>,
) -> tg::Result<Sources> {
	// Leave the sources to a rootless launcher to reopen and verify in its private mount namespace.
	let mut sources = Sources::new();
	let mut fds = fds.peekable();
	if fds.peek().is_none() {
		return Ok(sources);
	}
	let capabilities = rustix::thread::capabilities(None)
		.map_err(|error| tg::error!(!error, "failed to read the capabilities"))?;
	if !capabilities
		.effective
		.contains(rustix::thread::CapabilitySet::SYS_ADMIN)
	{
		return Ok(sources);
	}

	// Share one ID map across the caller's writable mounts.
	let namespace = mapping
		.as_ref()
		.map(crate::host::mount_user_namespace)
		.transpose()?;

	// Clone each live source directly from the descriptor that the server validated.
	for (fd, readonly) in fds {
		// SAFETY: The launcher validated the descriptor and keeps it open throughout setup.
		let source = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
		let stat = rustix::fs::fstat(source)
			.map_err(|error| tg::error!(!error, "failed to inspect the mount source"))?;
		if stat.st_nlink == 0 {
			return Err(tg::error!("the mount source has been deleted"));
		}
		let directory =
			rustix::fs::FileType::from_raw_mode(stat.st_mode) == rustix::fs::FileType::Directory;
		let mount = clone_mount(fd, directory)
			.map_err(|error| tg::error!(!error, "failed to clone the mount source"))?;

		// Give the workload the caller's identity on the writable mount.
		if !readonly && let Some(namespace) = &namespace {
			crate::filesystem::map(&mount, namespace, directory).map_err(|error| {
				tg::error!(!error, "failed to map the writable mount to the caller; a writable mount for a caller other than the user of the server requires ID-mapped mount support in the backing filesystem and in every filesystem mounted beneath it")
			})?;
		}
		sources.insert(fd, (mount, directory));
	}

	Ok(sources)
}

pub(crate) fn clone_source(
	sources: &mut Sources,
	path: &Path,
	fd: Option<RawFd>,
	filesystem: Option<RawFd>,
) -> tg::Result<(OwnedFd, bool)> {
	// Take the detached mount if the launcher cloned it in the host namespace.
	if let Some(mount) = fd.and_then(|fd| sources.remove(&fd)) {
		return Ok(mount);
	}

	// Resolve and clone the remaining sources in the private mount namespace.
	let source = fd
		.map_or_else(|| open_bind_source(path, filesystem), open_bind_descriptor)
		.map_err(
			|error| tg::error!(!error, path = %path.display(), "failed to securely open the bind source"),
		)?;
	let directory = fd_is_directory(source.as_raw_fd()).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to inspect the mount source"),
	)?;
	let mount = clone_mount(source.as_raw_fd(), directory).map_err(
		|error| tg::error!(!error, path = %path.display(), "failed to clone the mount source"),
	)?;

	Ok((mount, directory))
}

pub(crate) fn clone_target(root: RawFd, target: &Path) -> tg::Result<OwnedFd> {
	let target = target
		.strip_prefix("/")
		.map_err(|error| tg::error!(!error, "the mount target must be absolute"))?;
	let source = openat2(
		root,
		target,
		libc::O_PATH | libc::O_CLOEXEC,
		RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
	)
	.map_err(|error| tg::error!(!error, "failed to open a mandatory sandbox mount"))?;
	let directory = fd_is_directory(source.as_raw_fd())
		.map_err(|error| tg::error!(!error, "failed to inspect a mandatory sandbox mount"))?;
	let source = clone_mount(source.as_raw_fd(), directory)
		.map_err(|error| tg::error!(!error, "failed to clone a mandatory sandbox mount"))?;
	Ok(source)
}

pub(crate) fn bind_descriptor(
	source: &OwnedFd,
	root: RawFd,
	target: &Path,
	readonly: bool,
) -> tg::Result<()> {
	let directory = fd_is_directory(source.as_raw_fd())
		.map_err(|error| tg::error!(!error, "failed to inspect the mount source"))?;
	let target_path = target;
	let target = target
		.strip_prefix("/")
		.map_err(|error| tg::error!(!error, "the mount target must be absolute"))?;
	let target = create_mount_target(root, target, directory)
		.map_err(|error| tg::error!(!error, "failed to create the mount target"))?;
	let attributes = MountAttributes {
		nodev: true,
		noexec: false,
		nosuid: true,
		readonly,
	};
	attach_mount(source, target.as_raw_fd(), directory, attributes).map_err(
		|error| tg::error!(!error, target = %target_path.display(), "failed to attach the sandbox mount"),
	)?;
	Ok(())
}

pub fn apply(arg: &Arg, root: Option<&Path>) -> tg::Result<()> {
	apply_with_sources(arg, root, &mut Sources::new())?;
	Ok(())
}

pub(crate) fn apply_with_sources(
	arg: &Arg,
	root: Option<&Path>,
	sources: &mut Sources,
) -> tg::Result<()> {
	// Make the mount tree private.
	make_mounts_private()?;
	if let Some(root) = root {
		std::fs::create_dir_all(root).map_err(|error| {
			tg::error!(
				!error,
				path = %root.display(),
				"failed to create the root mountpoint"
			)
		})?;
	}

	// Prepare the root overlay.
	let mut overlays = arg.overlays.iter().collect::<Vec<_>>();
	overlays.sort_unstable_by_key(|overlay| path_depth(&overlay.target));
	if let Some(overlay) = overlays
		.iter()
		.find(|overlay| overlay.target == Path::new("/"))
	{
		let root = root.ok_or_else(|| tg::error!("an overlay to / requires a scratch path"))?;
		mount_overlay(&arg.overlay_sources, overlay, root)?;
	}

	// Bind the root filesystem.
	for (bind, readonly) in arg
		.binds
		.iter()
		.map(|bind| (bind, false))
		.chain(arg.ro_binds.iter().map(|bind| (bind, true)))
		.filter(|(bind, _)| bind.target == Path::new("/"))
	{
		let mount_root = open_mount_root(root)?;
		let attributes = MountAttributes {
			nodev: !bind.devices,
			noexec: false,
			nosuid: true,
			readonly,
		};
		mount_bind(
			bind,
			sources,
			arg.filesystem_mount_fd,
			mount_root.as_raw_fd(),
			root.unwrap_or(Path::new("/")),
			attributes,
		)?;
	}

	// Open the mount root.
	let mount_root = open_mount_root(root)?;

	// Mount the temporary filesystems.
	let mut tmpfs = arg.tmpfs.iter().collect::<Vec<_>>();
	tmpfs.sort_unstable_by_key(|path| path_depth(path));
	for target in tmpfs {
		mount_tmpfs(&map_path_target(root, target)?)?;
	}

	// Mount the device filesystems.
	let mut devs = arg.devs.iter().collect::<Vec<_>>();
	devs.sort_unstable_by_key(|path| path_depth(path));
	for target in devs {
		mount_dev(&map_path_target(root, target)?)?;
	}

	// Mount the proc filesystems.
	let mut procs = arg.procs.iter().collect::<Vec<_>>();
	procs.sort_unstable_by_key(|path| path_depth(path));
	for target in procs {
		mount_proc(&map_path_target(root, target)?)?;
	}

	// Mount the remaining overlays.
	for overlay in overlays
		.into_iter()
		.filter(|overlay| overlay.target != Path::new("/"))
	{
		let target = map_path_target(root, &overlay.target)?;
		mount_overlay(&arg.overlay_sources, overlay, &target)?;
	}

	// Mount the remaining bind sources.
	let mut binds = arg
		.binds
		.iter()
		.map(|bind| (bind, false))
		.chain(arg.ro_binds.iter().map(|bind| (bind, true)))
		.collect::<Vec<_>>();
	binds.sort_unstable_by_key(|(bind, _)| path_depth(&bind.target));
	for (bind, readonly) in binds
		.into_iter()
		.filter(|(bind, _)| bind.target != Path::new("/"))
	{
		let target = map_target(root, &bind.target)?;
		let attributes = MountAttributes {
			nodev: arg.nodev && !bind.devices,
			noexec: false,
			nosuid: arg.nosuid,
			readonly,
		};
		mount_bind(
			bind,
			sources,
			arg.filesystem_mount_fd,
			mount_root.as_raw_fd(),
			&target,
			attributes,
		)?;
	}

	Ok(())
}

pub fn pivot_root_into(root: &Path) -> tg::Result<()> {
	change_directory(root)?;

	// Stack the old root on the new root so a read-only bind does not need a staging directory.
	// SAFETY: The terminated path strings remain live for the syscall.
	if unsafe { libc::syscall(libc::SYS_pivot_root, c".".as_ptr(), c".".as_ptr()) } != 0 {
		return Err(
			tg::error!(source = std::io::Error::last_os_error(), root = %root.display(), "failed to pivot into the builtin root"),
		);
	}

	// SAFETY: The terminated path names the stacked old root in this private mount namespace.
	if unsafe { libc::umount2(c".".as_ptr(), libc::MNT_DETACH) } != 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			"failed to unmount the old root"
		));
	}
	change_directory(Path::new("/"))?;

	Ok(())
}

pub fn change_directory(path: &Path) -> tg::Result<()> {
	let ret = unsafe { libc::chdir(cstring(path.as_os_str()).as_ptr()) };
	if ret != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(
			!error,
			path = %path.display(),
			"failed to change directories"
		));
	}
	Ok(())
}

impl MountMapping {
	/// Map the caller to the sandbox's root, which runs as the runner or the first subordinate identity of a root runner.
	#[must_use]
	pub fn new(uid: u32, gid: u32, ids: &crate::Ids) -> Self {
		let (workload_uid, workload_gid) = match ids {
			crate::Ids::Mapped(maps) => (maps.uid.host, maps.gid.host),
			crate::Ids::Rootless(_) | crate::Ids::Single => {
				// SAFETY: These calls have no preconditions.
				unsafe { (libc::geteuid(), libc::getegid()) }
			},
		};
		Self {
			gid,
			uid,
			workload_gid,
			workload_uid,
		}
	}
}

fn validate_path(path: &Path, target: bool) -> tg::Result<()> {
	if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
		return Err(
			tg::error!(path = %path.display(), "mount paths must be absolute and contain no null bytes"),
		);
	}
	if target
		&& path
			.components()
			.any(|component| component == std::path::Component::ParentDir)
	{
		return Err(
			tg::error!(path = %path.display(), "mount targets must not contain parent directory components"),
		);
	}
	Ok(())
}

fn map_target(root: Option<&Path>, target: &Path) -> tg::Result<PathBuf> {
	if let Some(root) = root {
		if target == Path::new("/") {
			return Ok(root.to_owned());
		}
		let suffix = target.strip_prefix("/").map_err(|error| {
			tg::error!(
				!error,
				path = %target.display(),
				"expected an absolute target path"
			)
		})?;
		Ok(root.join(suffix))
	} else {
		Ok(target.to_owned())
	}
}

fn map_path_target(root: Option<&Path>, target: &Path) -> tg::Result<PathBuf> {
	let target = map_target(root, target)?;
	if let Some(root) = root {
		validate_target_path(root, &target)?;
	}
	Ok(target)
}

fn validate_target_path(root: &Path, target: &Path) -> tg::Result<()> {
	let suffix = target.strip_prefix(root).unwrap();
	let mut path = root.to_owned();
	for component in suffix.components() {
		path.push(component);
		match std::fs::symlink_metadata(&path) {
			Ok(metadata) if metadata.file_type().is_symlink() => {
				return Err(tg::error!(
					path = %path.display(),
					"mount targets may not traverse symbolic links"
				));
			},
			Ok(_) => {},
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => break,
			Err(error) => {
				return Err(tg::error!(
					!error,
					path = %path.display(),
					"failed to inspect a mount target"
				));
			},
		}
	}
	Ok(())
}

fn mount_bind(
	bind: &Bind,
	sources: &mut Sources,
	filesystem: Option<RawFd>,
	root: RawFd,
	target_path: &Path,
	attributes: MountAttributes,
) -> tg::Result<()> {
	// Clone the bind source.
	let (source, directory) = clone_source(sources, &bind.source, bind.fd, filesystem)?;

	// Create the mount target.
	let target = bind.target.strip_prefix("/").unwrap();
	let target_fd = if target.as_os_str().is_empty() {
		duplicate_fd(root)
	} else {
		create_mount_target(root, target, directory)
	}
	.map_err(|error| {
		tg::error!(
			!error,
			path = %bind.target.display(),
			"failed to securely create the bind target"
		)
	})?;

	// Attach the bind mount.
	attach_mount(&source, target_fd.as_raw_fd(), directory, attributes).map_err(|error| {
		tg::error!(
			!error,
			source = %bind.source.display(),
			target = %target_path.display(),
			"failed to create the bind mount"
		)
	})?;

	Ok(())
}

fn open_bind_descriptor(fd: RawFd) -> std::io::Result<OwnedFd> {
	// Resolve the inherited descriptor in the current mount namespace before cloning its mount.
	let path = std::fs::read_link(format!("/proc/self/fd/{fd}"))?;
	let source = open_absolute_path(&path)?;

	// SAFETY: The inherited descriptor is borrowed for the identity check and remains owned by the launcher.
	let inherited = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
	let inherited = rustix::fs::fstat(inherited)?;
	let current = rustix::fs::fstat(&source)?;
	if inherited.st_dev != current.st_dev || inherited.st_ino != current.st_ino {
		return Err(std::io::Error::other(
			"the inherited bind source changed while resolving its path",
		));
	}

	Ok(source)
}

fn open_bind_source(path: &Path, filesystem: Option<RawFd>) -> std::io::Result<OwnedFd> {
	if let Some(filesystem) = filesystem {
		let root = PathBuf::from(format!("/proc/self/fd/{filesystem}"));
		if let Ok(path) = path.strip_prefix(root) {
			let path = if path.as_os_str().is_empty() {
				Path::new(".")
			} else {
				path
			};
			return openat2(
				filesystem,
				path,
				libc::O_PATH | libc::O_CLOEXEC,
				RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
			);
		}
	}
	open_absolute_path(path)
}

fn mount_bind_path(bind: &Bind, target: &Path) -> tg::Result<()> {
	create_mountpoint_if_not_exists(&bind.source, target).map_err(|error| {
		tg::error!(!error, source = %bind.source.display(), target = %target.display(), "failed to create the bind mountpoint")
	})?;
	let source = cstring(&bind.source);
	let target_cstring = cstring(target);
	let flags = libc::MS_BIND | libc::MS_REC;
	mount_raw(
		Some(&source),
		&target_cstring,
		None,
		flags,
		std::ptr::null_mut(),
	)
	.map_err(|error| {
		tg::error!(!error, source = %bind.source.display(), target = %target.display(), "failed to create the bind mount")
	})?;
	Ok(())
}

fn open_mount_root(root: Option<&Path>) -> tg::Result<OwnedFd> {
	let path = root.unwrap_or_else(|| Path::new("/"));
	open_absolute_path(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to securely open the mount root"
		)
	})
}

fn open_absolute_path(path: &Path) -> std::io::Result<OwnedFd> {
	let suffix = path
		.strip_prefix("/")
		.map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
	let root = crate::cgroup::open_path(Path::new("/"), rustix::fs::OFlags::empty())?;
	let suffix = if suffix.as_os_str().is_empty() {
		Path::new(".")
	} else {
		suffix
	};
	openat2(
		root.as_raw_fd(),
		suffix,
		libc::O_PATH | libc::O_CLOEXEC,
		RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
	)
}

fn create_mount_target(root: RawFd, target: &Path, directory: bool) -> std::io::Result<OwnedFd> {
	let components = target
		.components()
		.map(|component| match component {
			std::path::Component::Normal(component) => Ok(component),
			_ => Err(std::io::Error::from_raw_os_error(libc::EINVAL)),
		})
		.collect::<std::io::Result<Vec<_>>>()?;
	let (name, parents) = components
		.split_last()
		.ok_or_else(|| std::io::Error::from_raw_os_error(libc::EINVAL))?;
	let mut parent = duplicate_fd(root)?;
	for component in parents {
		parent = open_or_create_directory(parent.as_raw_fd(), component)?;
	}
	if directory {
		open_or_create_directory(parent.as_raw_fd(), name)
	} else {
		open_or_create_file(parent.as_raw_fd(), name)
	}
}

fn open_or_create_directory(parent: RawFd, name: &OsStr) -> std::io::Result<OwnedFd> {
	match openat2(
		parent,
		Path::new(name),
		libc::O_DIRECTORY | libc::O_PATH | libc::O_CLOEXEC,
		RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
	) {
		Ok(fd) => Ok(fd),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			let name_cstring = cstring(name);

			// SAFETY: The parent descriptor and component string are valid for the syscall.
			let result = unsafe { libc::mkdirat(parent, name_cstring.as_ptr(), 0o755) };
			if result != 0 {
				let error = std::io::Error::last_os_error();
				if error.kind() != std::io::ErrorKind::AlreadyExists {
					return Err(error);
				}
			}

			openat2(
				parent,
				Path::new(name),
				libc::O_DIRECTORY | libc::O_PATH | libc::O_CLOEXEC,
				RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
			)
		},
		Err(error) => Err(error),
	}
}

fn open_or_create_file(parent: RawFd, name: &OsStr) -> std::io::Result<OwnedFd> {
	match openat2(
		parent,
		Path::new(name),
		libc::O_PATH | libc::O_CLOEXEC,
		RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
	) {
		Ok(fd) if !fd_is_directory(fd.as_raw_fd())? => Ok(fd),
		Ok(_) => Err(std::io::Error::from_raw_os_error(libc::EISDIR)),
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			let name_cstring = cstring(name);

			// SAFETY: The parent descriptor and component string are valid for the syscall.
			let fd = unsafe {
				libc::openat(
					parent,
					name_cstring.as_ptr(),
					libc::O_WRONLY
						| libc::O_CREAT
						| libc::O_EXCL
						| libc::O_CLOEXEC
						| libc::O_NOFOLLOW,
					0o644,
				)
			};
			if fd >= 0 {
				// SAFETY: A nonnegative result from openat is a newly owned descriptor.
				return Ok(unsafe { OwnedFd::from_raw_fd(fd) });
			}
			let error = std::io::Error::last_os_error();
			if error.kind() != std::io::ErrorKind::AlreadyExists {
				return Err(error);
			}
			let fd = openat2(
				parent,
				Path::new(name),
				libc::O_PATH | libc::O_CLOEXEC,
				RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_SYMLINKS,
			)?;
			if fd_is_directory(fd.as_raw_fd())? {
				return Err(std::io::Error::from_raw_os_error(libc::EISDIR));
			}

			Ok(fd)
		},
		Err(error) => Err(error),
	}
}

fn openat2(
	parent: RawFd,
	path: &Path,
	flags: libc::c_int,
	resolve: u64,
) -> std::io::Result<OwnedFd> {
	let path = cstring(path);

	// SAFETY: The open_how type is valid when zero initialized.
	let mut how: libc::open_how = unsafe { std::mem::zeroed() };
	how.flags = flags.try_into().unwrap();
	how.resolve = resolve;

	// SAFETY: The path and open_how pointers remain valid for the syscall.
	let fd = unsafe {
		libc::syscall(
			libc::SYS_openat2,
			parent,
			path.as_ptr(),
			&raw const how,
			std::mem::size_of::<libc::open_how>(),
		)
	};
	if fd < 0 {
		return Err(std::io::Error::last_os_error());
	}

	// SAFETY: A nonnegative result from openat2 is a newly owned descriptor.
	Ok(unsafe { OwnedFd::from_raw_fd(fd.try_into().unwrap()) })
}

fn duplicate_fd(fd: RawFd) -> std::io::Result<OwnedFd> {
	// SAFETY: fcntl does not retain the descriptor argument.
	let fd = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 0) };
	if fd < 0 {
		return Err(std::io::Error::last_os_error());
	}

	// SAFETY: F_DUPFD_CLOEXEC returned a newly owned descriptor.
	Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn fd_is_directory(fd: RawFd) -> std::io::Result<bool> {
	let mut stat = std::mem::MaybeUninit::zeroed();

	// SAFETY: The stat buffer is writable and valid for the syscall.
	let result = unsafe { libc::fstat(fd, stat.as_mut_ptr()) };
	if result != 0 {
		return Err(std::io::Error::last_os_error());
	}

	// SAFETY: A successful fstat initialized the complete stat buffer.
	let stat = unsafe { stat.assume_init() };

	Ok(stat.st_mode & libc::S_IFMT == libc::S_IFDIR)
}

fn mount_bind_modern(
	source: RawFd,
	target: RawFd,
	recursive: bool,
	attributes: MountAttributes,
) -> std::io::Result<()> {
	let mount = clone_mount(source, recursive)?;
	attach_mount(&mount, target, recursive, attributes)
}

fn clone_mount(source: RawFd, recursive: bool) -> std::io::Result<OwnedFd> {
	let recursive_flag = if recursive { AT_RECURSIVE } else { 0 };
	let flags = libc::OPEN_TREE_CLONE | libc::OPEN_TREE_CLOEXEC | libc::AT_EMPTY_PATH as u32;
	let flags = flags | recursive_flag;

	// SAFETY: The empty path selects the valid source descriptor for the syscall.
	let mount = unsafe { libc::syscall(libc::SYS_open_tree, source, c"".as_ptr(), flags) };
	if mount < 0 {
		let error = std::io::Error::last_os_error();
		return Err(std::io::Error::new(
			error.kind(),
			format!("open_tree failed: {error}"),
		));
	}

	// SAFETY: A nonnegative result from open_tree is a newly owned descriptor.
	let mount = unsafe { OwnedFd::from_raw_fd(mount.try_into().unwrap()) };

	Ok(mount)
}

fn attach_mount(
	mount: &OwnedFd,
	target: RawFd,
	recursive: bool,
	attributes: MountAttributes,
) -> std::io::Result<()> {
	// Apply the mount attributes.
	let recursive_flag = if recursive { AT_RECURSIVE } else { 0 };
	let attributes = mount_attributes(attributes);

	// Make the detached mount private with every set of attributes, so that a mount cloned from a shared host mount never propagates to the host.
	let attributes = [attributes, 0, libc::MS_PRIVATE, 0];
	let flags = libc::AT_EMPTY_PATH as u32 | recursive_flag;

	// SAFETY: The attribute array remains valid for the syscall.
	let result = unsafe {
		libc::syscall(
			libc::SYS_mount_setattr,
			mount.as_raw_fd(),
			c"".as_ptr(),
			flags,
			attributes.as_ptr(),
			std::mem::size_of_val(&attributes),
		)
	};
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(std::io::Error::new(
			error.kind(),
			format!("mount_setattr failed: {error}"),
		));
	}

	// Attach the mount to its target.
	let flags = libc::MOVE_MOUNT_F_EMPTY_PATH | libc::MOVE_MOUNT_T_EMPTY_PATH;

	// SAFETY: The empty paths select the valid detached mount and target descriptors.
	let result = unsafe {
		libc::syscall(
			libc::SYS_move_mount,
			mount.as_raw_fd(),
			c"".as_ptr(),
			target,
			c"".as_ptr(),
			flags,
		)
	};
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(std::io::Error::new(
			error.kind(),
			format!("move_mount failed: {error}"),
		));
	}

	Ok(())
}

fn mount_attributes(attributes: MountAttributes) -> u64 {
	let mut attribute_set = 0;
	if attributes.nodev {
		attribute_set |= MOUNT_ATTR_NODEV;
	}
	if attributes.noexec {
		attribute_set |= MOUNT_ATTR_NOEXEC;
	}
	if attributes.nosuid {
		attribute_set |= MOUNT_ATTR_NOSUID;
	}
	if attributes.readonly {
		attribute_set |= MOUNT_ATTR_RDONLY;
	}
	attribute_set
}

fn mount_overlay(lowerdirs: &[PathBuf], overlay: &Overlay, target: &Path) -> tg::Result<()> {
	// Validate the overlay sources.
	if lowerdirs.is_empty() {
		return Err(tg::error!(
			"an overlay requires at least one overlay source"
		));
	}

	// Create the overlay directories.
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the overlay target"
		)
	})?;
	std::fs::create_dir_all(&overlay.upperdir).map_err(|error| {
		tg::error!(
			!error,
			path = %overlay.upperdir.display(),
			"failed to create the overlay upperdir"
		)
	})?;

	// Replace the workdir from an earlier mount, because overlayfs requires an empty workdir.
	match std::fs::remove_dir_all(&overlay.workdir) {
		Ok(()) => {},
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
		Err(error) => {
			return Err(tg::error!(
				!error,
				path = %overlay.workdir.display(),
				"failed to remove the overlay workdir"
			));
		},
	}
	std::fs::create_dir_all(&overlay.workdir).map_err(|error| {
		tg::error!(
			!error,
			path = %overlay.workdir.display(),
			"failed to create the overlay workdir"
		)
	})?;

	// Mount the overlay filesystem.
	let source = cstring("overlay");
	let target = cstring(target);
	let fstype = cstring("overlay");
	let data = overlay_mount_data(lowerdirs, &overlay.upperdir, &overlay.workdir);
	mount_raw(
		Some(&source),
		&target,
		Some(&fstype),
		libc::MS_NODEV | libc::MS_NOSUID,
		data.as_ptr().cast::<std::ffi::c_void>().cast_mut(),
	)
	.map_err(|error| {
		tg::error!(
			!error,
			target = %overlay.target.display(),
			"failed to create the overlay mount"
		)
	})?;

	Ok(())
}

pub(crate) fn mount_proc(target: &Path) -> tg::Result<()> {
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the proc mountpoint"
		)
	})?;
	let source = cstring("proc");
	let target = cstring(target);
	let fstype = cstring("proc");
	mount_raw(
		Some(&source),
		&target,
		Some(&fstype),
		libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the proc mount"))?;
	Ok(())
}

pub(crate) fn mount_cgroup(target: &Path, readonly: bool) -> tg::Result<()> {
	// Create the mount target.
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the cgroup mountpoint"
		)
	})?;
	let target = cstring(target);

	// Mount a tmpfs first. An enclosing sandbox mounts cgroup2 at this path too, and the kernel refuses to mount a filesystem on its own mountpoint. That mount cannot be detached instead, because a mount inherited into an unprivileged mount namespace is locked.
	let underlay_source = cstring("tmpfs");
	let underlay_fstype = cstring("tmpfs");
	mount_raw(
		Some(&underlay_source),
		&target,
		Some(&underlay_fstype),
		libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_NOSUID,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the cgroup underlay mount"))?;

	// Mount the cgroup filesystem.
	let source = cstring("cgroup2");
	let fstype = cstring("cgroup2");
	let mut flags = libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_NOSUID;
	if readonly {
		flags |= libc::MS_RDONLY;
	}
	mount_raw(
		Some(&source),
		&target,
		Some(&fstype),
		flags,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the cgroup mount"))?;

	Ok(())
}

pub(crate) fn mount_sys(target: &Path) -> tg::Result<()> {
	// Create the mount target.
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the sysfs mountpoint"
		)
	})?;
	let target_cstring = cstring(target);

	// Mount a fresh read-only sysfs, which the kernel permits only when the sandbox owns its network namespace.
	let source = cstring("sysfs");
	let fstype = cstring("sysfs");
	let flags = libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_NOSUID | libc::MS_RDONLY;
	let result = mount_raw(
		Some(&source),
		&target_cstring,
		Some(&fstype),
		flags,
		std::ptr::null_mut(),
	);
	match result {
		Ok(()) => return Ok(()),
		Err(error) if error.raw_os_error() == Some(libc::EPERM) => (),
		Err(error) => return Err(tg::error!(!error, "failed to create the sysfs mount")),
	}

	// Open the host sysfs.
	let source = open_absolute_path(Path::new("/sys"))
		.map_err(|error| tg::error!(!error, "failed to open the host sysfs"))?;

	// Mount an empty sysfs when the host /sys is not a sysfs, as when a parent sandbox mounts a tmpfs over it.
	let kind = crate::filesystem::kind(source.as_fd())
		.map_err(|error| tg::error!(!error, "failed to inspect the host sysfs"))?;
	if kind != libc::SYSFS_MAGIC {
		mount_sys_tmpfs(target)?;
		return Ok(());
	}

	// Bind the host sysfs recursively and read-only when a fresh sysfs is not permitted.
	let target_fd = open_absolute_path(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to open the sysfs mountpoint"
		)
	})?;
	let attributes = MountAttributes {
		nodev: true,
		noexec: true,
		nosuid: true,
		readonly: true,
	};
	mount_bind_modern(source.as_raw_fd(), target_fd.as_raw_fd(), true, attributes)
		.map_err(|error| tg::error!(!error, "failed to bind the host sysfs"))?;

	// Mask the host kernel directory with an empty read-only tmpfs.
	let source = cstring("tmpfs");
	let target = cstring(target.join("kernel"));
	let fstype = cstring("tmpfs");
	mount_raw(
		Some(&source),
		&target,
		Some(&fstype),
		flags,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to mask the host sysfs kernel directory"))?;

	Ok(())
}

pub(crate) fn mount_tmpfs(target: &Path) -> tg::Result<()> {
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the tmpfs mountpoint"
		)
	})?;
	let source = cstring("tmpfs");
	let target = cstring(target);
	let fstype = cstring("tmpfs");
	let data = cstring("mode=0755");
	mount_raw(
		Some(&source),
		&target,
		Some(&fstype),
		libc::MS_NOSUID | libc::MS_NODEV,
		data.as_ptr().cast::<std::ffi::c_void>().cast_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the tmpfs mount"))?;
	Ok(())
}

fn mount_sys_tmpfs(target: &Path) -> tg::Result<()> {
	// Mount a tmpfs.
	let source = cstring("tmpfs");
	let target_cstring = cstring(target);
	let fstype = cstring("tmpfs");
	mount_raw(
		Some(&source),
		&target_cstring,
		Some(&fstype),
		libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_NOSUID,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the sysfs tmpfs"))?;

	// Create the cgroup mountpoint.
	std::fs::create_dir_all(target.join("fs/cgroup")).map_err(|error| {
		tg::error!(
			!error,
			"failed to create the cgroup mountpoint in the sysfs tmpfs"
		)
	})?;

	// Make the tmpfs read-only.
	mount_raw(
		None,
		&target_cstring,
		None,
		libc::MS_REMOUNT | libc::MS_NODEV | libc::MS_NOEXEC | libc::MS_NOSUID | libc::MS_RDONLY,
		std::ptr::null_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to make the sysfs tmpfs read-only"))?;

	Ok(())
}

fn mount_dev(target: &Path) -> tg::Result<()> {
	// Open the host device nodes, skipping the optional devices that the host lacks.
	let mut devices = Vec::new();
	for (path, optional) in [
		("/dev/null", false),
		("/dev/zero", false),
		("/dev/full", false),
		("/dev/random", false),
		("/dev/urandom", false),
		("/dev/tty", false),
		("/dev/fuse", true),
		("/dev/net/tun", true),
	] {
		let file = match crate::cgroup::open_path(Path::new(path), rustix::fs::OFlags::empty()) {
			Ok(file) => file,
			Err(error) if optional && error.kind() == std::io::ErrorKind::NotFound => {
				continue;
			},
			Err(error) => return Err(tg::error!(!error, %path, "failed to open the device")),
		};
		devices.push((path, file));
	}

	// Mount the device filesystem.
	std::fs::create_dir_all(target).map_err(|error| {
		tg::error!(
			!error,
			path = %target.display(),
			"failed to create the dev mountpoint"
		)
	})?;
	let source = cstring("tmpfs");
	let target_cstring = cstring(target);
	let fstype = cstring("tmpfs");
	let data = cstring("mode=0755,size=64k");
	mount_raw(
		Some(&source),
		&target_cstring,
		Some(&fstype),
		libc::MS_NOSUID | libc::MS_STRICTATIME,
		data.as_ptr().cast::<std::ffi::c_void>().cast_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the dev mount"))?;

	// Mount the terminal filesystem.
	let pts = target.join("pts");
	std::fs::create_dir_all(&pts)
		.map_err(|error| tg::error!(!error, "failed to create the devpts mountpoint"))?;
	let pts_source = cstring("devpts");
	let pts_target = cstring(&pts);
	let pts_fstype = cstring("devpts");
	let pts_data = cstring("newinstance,ptmxmode=0666,mode=0620");
	mount_raw(
		Some(&pts_source),
		&pts_target,
		Some(&pts_fstype),
		libc::MS_NOSUID | libc::MS_NOEXEC,
		pts_data.as_ptr().cast::<std::ffi::c_void>().cast_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the devpts mount"))?;

	// Mount the shared memory filesystem.
	let shm = target.join("shm");
	std::fs::create_dir_all(&shm)
		.map_err(|error| tg::error!(!error, "failed to create the shm mountpoint"))?;
	let shm_source = cstring("tmpfs");
	let shm_target = cstring(&shm);
	let shm_fstype = cstring("tmpfs");
	let shm_data = cstring("mode=1777");
	mount_raw(
		Some(&shm_source),
		&shm_target,
		Some(&shm_fstype),
		libc::MS_NODEV | libc::MS_NOSUID,
		shm_data.as_ptr().cast::<std::ffi::c_void>().cast_mut(),
	)
	.map_err(|error| tg::error!(!error, "failed to create the shm mount"))?;

	// Attach the device nodes.
	for (path, file) in &devices {
		let source = PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()));
		let target = target.join(Path::new(path).strip_prefix("/dev").unwrap());
		let entry = Bind {
			devices: true,
			fd: None,
			source,
			target: target.clone(),
		};
		mount_bind_path(&entry, &target)?;
	}

	configure_dev(target)
}

pub fn make_mounts_private() -> tg::Result<()> {
	let result = unsafe {
		libc::mount(
			std::ptr::null(),
			c"/".as_ptr(),
			std::ptr::null(),
			libc::MS_REC | libc::MS_PRIVATE,
			std::ptr::null(),
		)
	};
	if result < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(
			!error,
			"failed to make the mount namespace private"
		));
	}
	Ok(())
}

fn configure_dev(target: &Path) -> tg::Result<()> {
	for name in ["fd", "stdin", "stdout", "stderr", "ptmx"] {
		let path = target.join(name);
		if path.exists() {
			std::fs::remove_file(&path).ok();
		}
	}
	std::os::unix::fs::symlink("../proc/self/fd", target.join("fd"))
		.map_err(|error| tg::error!(!error, "failed to create /dev/fd"))?;
	std::os::unix::fs::symlink("../proc/self/fd/0", target.join("stdin"))
		.map_err(|error| tg::error!(!error, "failed to create /dev/stdin"))?;
	std::os::unix::fs::symlink("../proc/self/fd/1", target.join("stdout"))
		.map_err(|error| tg::error!(!error, "failed to create /dev/stdout"))?;
	std::os::unix::fs::symlink("../proc/self/fd/2", target.join("stderr"))
		.map_err(|error| tg::error!(!error, "failed to create /dev/stderr"))?;
	std::os::unix::fs::symlink("pts/ptmx", target.join("ptmx"))
		.map_err(|error| tg::error!(!error, "failed to create /dev/ptmx"))?;
	Ok(())
}

fn create_mountpoint_if_not_exists(
	source: impl AsRef<Path>,
	target: impl AsRef<Path>,
) -> std::io::Result<()> {
	let source = source.as_ref();
	let metadata = std::fs::metadata(source)?;
	if metadata.is_dir() {
		std::fs::create_dir_all(target)?;
	} else {
		let target = target.as_ref();
		if target.exists() {
			return Ok(());
		}
		if let Some(parent) = target.parent() {
			std::fs::create_dir_all(parent)?;
		}
		std::fs::File::create(target)?;
	}
	Ok(())
}

fn overlay_mount_data(lowerdirs: &[PathBuf], upperdir: &Path, workdir: &Path) -> Bytes {
	fn escape(out: &mut Vec<u8>, path: &[u8]) {
		for byte in path.iter().copied() {
			if byte == 0 {
				break;
			}
			if byte == b':' {
				out.push(b'\\');
			}
			out.push(byte);
		}
	}

	let mut data = Vec::new();
	data.extend_from_slice(b"volatile,xino=off,userxattr,lowerdir=");
	for (index, dir) in lowerdirs.iter().enumerate() {
		escape(&mut data, dir.as_os_str().as_bytes());
		if index + 1 != lowerdirs.len() {
			data.push(b':');
		}
	}
	data.extend_from_slice(b",upperdir=");
	data.extend_from_slice(upperdir.as_os_str().as_bytes());
	data.extend_from_slice(b",workdir=");
	data.extend_from_slice(workdir.as_os_str().as_bytes());
	data.push(0);

	data.into()
}

fn mount_raw(
	source: Option<&CString>,
	target: &CString,
	fstype: Option<&CString>,
	flags: u64,
	data: *mut std::ffi::c_void,
) -> std::io::Result<()> {
	let source = source.map_or(std::ptr::null(), |value| value.as_ptr());
	let fstype = fstype.map_or(std::ptr::null(), |value| value.as_ptr());
	let result = unsafe { libc::mount(source, target.as_ptr(), fstype, flags, data) };
	if result != 0 {
		return Err(std::io::Error::last_os_error());
	}
	Ok(())
}

fn path_depth(path: &Path) -> usize {
	path.components().count()
}

fn cstring(value: impl AsRef<OsStr>) -> CString {
	CString::new(value.as_ref().as_bytes()).unwrap()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn open_absolute_path_rejects_symbolic_links() {
		let temp = tangram_util::fs::Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let directory = temp.path().join("directory");
		std::fs::create_dir(&directory).unwrap();
		let link = temp.path().join("link");
		std::os::unix::fs::symlink(&directory, &link).unwrap();

		let error = open_absolute_path(&link).unwrap_err();

		assert_eq!(error.raw_os_error(), Some(libc::ELOOP));
	}

	#[test]
	fn create_mount_target_rejects_symbolic_link_escape() {
		let temp = tangram_util::fs::Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let root = temp.path().join("root");
		let outside = temp.path().join("outside");
		std::fs::create_dir(&root).unwrap();
		std::fs::create_dir(&outside).unwrap();
		std::os::unix::fs::symlink(&outside, root.join("escape")).unwrap();
		let root = open_absolute_path(&root).unwrap();

		let error =
			create_mount_target(root.as_raw_fd(), Path::new("escape/file"), false).unwrap_err();

		assert_eq!(error.raw_os_error(), Some(libc::ELOOP));
		assert!(!outside.join("file").exists());
	}

	#[test]
	fn create_mount_target_creates_expected_types() {
		let temp = tangram_util::fs::Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let root = open_absolute_path(temp.path()).unwrap();

		let directory =
			create_mount_target(root.as_raw_fd(), Path::new("a/directory"), true).unwrap();
		let file = create_mount_target(root.as_raw_fd(), Path::new("a/file"), false).unwrap();

		assert!(fd_is_directory(directory.as_raw_fd()).unwrap());
		assert!(!fd_is_directory(file.as_raw_fd()).unwrap());
	}
}
