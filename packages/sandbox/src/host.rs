use {
	std::{
		ffi::CString,
		io::Read as _,
		os::{
			fd::{AsRawFd as _, FromRawFd as _, OwnedFd},
			unix::net::UnixStream,
		},
		path::{Path, PathBuf},
	},
	tangram_client::prelude::*,
};

const AT_RECURSIVE: libc::c_uint = 0x8000;
const CAP_SYS_ADMIN: u32 = 21;
const CAP_SYS_RESOURCE: u32 = 24;
const MOUNT_ATTR_NODEV: u64 = 0x0000_0004;

#[derive(Clone, Copy, Debug)]
pub struct Options {
	pub harden: bool,
	pub id_mapped_mounts: bool,
}

#[derive(Debug)]
struct NamespaceProbeError {
	error: std::io::Error,
	stage: libc::c_int,
}

pub fn validate(filesystem_path: &Path, options: &Options) -> tg::Result<()> {
	if options.harden {
		validate_user_namespaces()?;
		validate_cgroup_v2()?;
		validate_seccomp()?;
		validate_mount_syscalls()?;
		validate_filesystem(filesystem_path)?;
	}
	if options.id_mapped_mounts {
		validate_id_mapped_mount(filesystem_path)?;
	}

	Ok(())
}

/// Find the default subordinate identities, which are the first ranges in `/etc/subuid` and `/etc/subgid` of the `tangram` entry in the mapped layout for a runner that runs as root, and of the runner's user, by name or by ID, in the rootless layout otherwise, so that a runner whose user has no passwd record finds its ranges by ID.
#[must_use]
pub fn subordinate_ids() -> Option<crate::Ids> {
	// Find the owner of the ranges and the helpers that install them, which a runner that runs as root does not need.
	// SAFETY: This function has no preconditions.
	let root = unsafe { libc::geteuid() } == 0;
	let (owner, runner, uid_helper, gid_helper) = if root {
		let owner = Some("tangram".to_owned());
		let uid_helper = PathBuf::from("/usr/bin/newuidmap");
		let gid_helper = PathBuf::from("/usr/bin/newgidmap");
		(owner, None, uid_helper, gid_helper)
	} else {
		let owner = crate::run::try_user_name().ok()?;

		// SAFETY: This function has no preconditions.
		let uid = unsafe { libc::getuid() };
		let path = std::env::var_os("PATH")?;
		let uid_helper =
			crate::util::which(Path::new(&path), Path::new("newuidmap"), Path::new("/"))?;
		let gid_helper =
			crate::util::which(Path::new(&path), Path::new("newgidmap"), Path::new("/"))?;
		(owner, Some(uid), uid_helper, gid_helper)
	};

	// Find the ranges.
	let subuid = std::fs::read_to_string("/etc/subuid").ok()?;
	let subgid = std::fs::read_to_string("/etc/subgid").ok()?;
	let (host, count) = subordinate_range(&subuid, owner.as_deref(), runner)?;
	let uid = crate::IdMap {
		count,
		helper: uid_helper,
		host,
	};
	let (host, count) = subordinate_range(&subgid, owner.as_deref(), runner)?;
	let gid = crate::IdMap {
		count,
		helper: gid_helper,
		host,
	};
	let maps = crate::IdMaps { gid, uid };
	let ids = if root {
		crate::Ids::Mapped(maps)
	} else {
		crate::Ids::Rootless(maps)
	};

	Some(ids)
}

/// Check that the runner can install the mapped layout's maps in a user namespace and map the filesystem at the path into it.
pub async fn validate_mapped_ids(path: &Path, maps: &crate::IdMaps) -> tg::Result<()> {
	// Create a user namespace in a child that waits for its maps.
	let (pid, parent) = spawn_user_namespace(false)?;

	// Install the maps, and map the filesystem without attaching a mount to the host namespace.
	let result = async {
		crate::ids::write_mapped(pid, maps).await?;
		let namespace = std::fs::File::open(format!("/proc/{pid}/ns/user"))
			.map_err(|error| tg::error!(!error, "failed to open the user namespace"))?
			.into();
		crate::filesystem::open_mapped(path, &namespace)?;
		Ok::<_, tg::Error>(())
	}
	.await;

	// Release and reap the child even if the probe failed.
	let finished = finish_user_namespace(pid, parent);
	result?;
	finished?;

	Ok(())
}

fn validate_id_mapped_mount(path: &Path) -> tg::Result<()> {
	// Create a user namespace in a child that maps the runner's identity.
	let (pid, parent) = spawn_user_namespace(true)?;

	// Probe the backing filesystem without attaching a mount to the host namespace.
	let result = (|| {
		let namespace = std::fs::File::open(format!("/proc/{pid}/ns/user"))
			.map_err(|error| tg::error!(!error, "failed to open the user namespace"))?
			.into();
		crate::filesystem::open_mapped(path, &namespace)?;
		Ok::<_, tg::Error>(())
	})();

	// Release and reap the child even if the probe failed.
	let finished = finish_user_namespace(pid, parent);
	result?;
	finished?;

	Ok(())
}

/// Create a mount ID map with just the caller's identities, so that new files belong to the caller on the host.
pub(crate) fn mount_user_namespace(mapping: &crate::MountMapping) -> tg::Result<OwnedFd> {
	let (pid, parent) = spawn_user_namespace(false)?;
	let result = (|| {
		let uid_map = format!("{} {} 1\n", mapping.uid, mapping.workload_uid);
		let gid_map = format!("{} {} 1\n", mapping.gid, mapping.workload_gid);
		std::fs::write(format!("/proc/{pid}/uid_map"), uid_map)
			.map_err(|error| tg::error!(!error, "failed to write the mount uid map"))?;
		std::fs::write(format!("/proc/{pid}/gid_map"), gid_map)
			.map_err(|error| tg::error!(!error, "failed to write the mount gid map"))?;
		let namespace = std::fs::File::open(format!("/proc/{pid}/ns/user"))
			.map_err(|error| tg::error!(!error, "failed to open the mount user namespace"))?;
		Ok::<_, tg::Error>(OwnedFd::from(namespace))
	})();

	// Reap the child even if the map could not be installed.
	let finished = finish_user_namespace(pid, parent);
	let namespace = result?;
	finished?;

	Ok(namespace)
}

/// Fork a child that creates a user namespace, maps the runner's identity in it if `map` is set, and waits until the returned socket closes, while the parent retains its filesystem privileges.
fn spawn_user_namespace(map: bool) -> tg::Result<(libc::pid_t, UnixStream)> {
	// Encode the identity maps before forking the child.
	// SAFETY: These functions have no preconditions.
	let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
	let uid_map = CString::new(format!("0 {uid} 1\n")).unwrap();
	let gid_map = CString::new(format!("0 {gid} 1\n")).unwrap();

	// Create a user namespace in the child.
	let (mut parent, child) = UnixStream::pair()
		.map_err(|error| tg::error!(!error, "failed to create the user namespace socket pair"))?;
	let pid = crate::linux::fork()?;
	if pid == 0 {
		// SAFETY: The child only calls async-signal-safe functions with live descriptors and valid buffers before exiting without running destructors.
		unsafe {
			libc::close(parent.as_raw_fd());

			// Make the child's mapping files writable after an executable with file capabilities disables dumpability.
			let error = if libc::unshare(libc::CLONE_NEWUSER) == 0
				&& libc::prctl(libc::PR_SET_DUMPABLE, 1, 0, 0, 0) == 0
				&& (!map
					|| (write_probe_file(c"/proc/self/uid_map", uid_map.as_bytes_with_nul()) == 0
						&& write_probe_file(c"/proc/self/setgroups", b"deny\0") == 0
						&& write_probe_file(c"/proc/self/gid_map", gid_map.as_bytes_with_nul())
							== 0))
			{
				0
			} else {
				*libc::__errno_location()
			};
			if libc::write(
				child.as_raw_fd(),
				(&raw const error).cast(),
				std::mem::size_of_val(&error),
			) != std::mem::size_of_val(&error).cast_signed()
			{
				libc::_exit(1);
			}
			let mut byte = 0u8;
			while libc::read(child.as_raw_fd(), (&raw mut byte).cast(), 1) < 0 {
				if *libc::__errno_location() != libc::EINTR {
					break;
				}
			}
			libc::_exit(0);
		}
	}

	// Wait for the child to create the namespace, and reap the child if it failed.
	drop(child);
	let mut bytes = [0; std::mem::size_of::<libc::c_int>()];
	let result = parent
		.read_exact(&mut bytes)
		.map_err(|error| tg::error!(!error, "failed to wait for the user namespace"))
		.and_then(|()| {
			let error = libc::c_int::from_ne_bytes(bytes);
			if error != 0 {
				return Err(tg::error!(
					source = std::io::Error::from_raw_os_error(error),
					"failed to create the user namespace"
				));
			}
			Ok(())
		});
	if let Err(error) = result {
		finish_user_namespace(pid, parent).ok();
		return Err(error);
	}

	Ok((pid, parent))
}

/// Release the child holding the user namespace and reap it.
fn finish_user_namespace(pid: libc::pid_t, parent: UnixStream) -> tg::Result<()> {
	drop(parent);
	let status = crate::linux::wait_for_child(pid)?;
	if status != 0 {
		return Err(tg::error!(%status, "the user namespace child failed"));
	}
	Ok(())
}

/// Find the first range in the contents of `/etc/subuid` or `/etc/subgid` that belongs to the owner, which an entry names by the owner's name or by its numeric uid.
fn subordinate_range(contents: &str, owner: Option<&str>, uid: Option<u32>) -> Option<(u32, u32)> {
	contents.lines().find_map(|line| {
		let mut fields = line.trim().split(':');
		let (Some(name), Some(start), Some(count), None) =
			(fields.next(), fields.next(), fields.next(), fields.next())
		else {
			return None;
		};
		let owned =
			owner == Some(name) || uid.is_some_and(|uid| name.parse::<u32>().ok() == Some(uid));
		if !owned {
			return None;
		}
		let start = start.parse::<u32>().ok()?;
		let count = count.parse::<u32>().ok()?;
		if count == 0 || start.checked_add(count).is_none() {
			return None;
		}
		Some((start, count))
	})
}

fn validate_filesystem(root: &Path) -> tg::Result<()> {
	// Check that the filesystem enforces project quotas.
	crate::filesystem::check_project_quotas(root).map_err(|error| {
		tg::error!(
			!error,
			path = %root.display(),
			"the hardened container filesystem requires a disk-backed ext4 or XFS filesystem with enforced project quotas"
		)
	})?;

	// Check that the server can set project quotas and cannot exceed them, because the kernel does not enforce quotas for a process with CAP_SYS_RESOURCE.
	let capabilities = effective_capabilities()?;
	if capabilities & (1 << CAP_SYS_ADMIN) == 0 {
		return Err(tg::error!(
			"the hardened container filesystem requires CAP_SYS_ADMIN to set project quotas"
		));
	}
	if capabilities & (1 << CAP_SYS_RESOURCE) != 0 {
		return Err(tg::error!(
			"the hardened container filesystem project quotas are not enforced for a server with CAP_SYS_RESOURCE"
		));
	}

	Ok(())
}

/// Read this process's effective capabilities.
fn effective_capabilities() -> tg::Result<u64> {
	let status = std::fs::read_to_string("/proc/self/status")
		.map_err(|error| tg::error!(!error, "failed to read the process status"))?;
	let value = status
		.lines()
		.find_map(|line| line.strip_prefix("CapEff:"))
		.ok_or_else(|| tg::error!("the process status has no effective capabilities"))?;
	let capabilities = u64::from_str_radix(value.trim(), 16)
		.map_err(|error| tg::error!(!error, "invalid effective capabilities"))?;
	Ok(capabilities)
}

fn validate_user_namespaces() -> tg::Result<()> {
	// Check the user namespace limit.
	let path = Path::new("/proc/sys/user/max_user_namespaces");
	let value = std::fs::read_to_string(path).map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to read the user namespace limit; enable user namespaces for hardened container isolation"
		)
	})?;
	let value = value.trim().parse::<u64>().map_err(|error| {
		tg::error!(
			!error,
			path = %path.display(),
			"failed to parse the user namespace limit"
		)
	})?;
	if value == 0 {
		return Err(tg::error!(
			path = %path.display(),
			"user namespaces are disabled; set user.max_user_namespaces to a positive value"
		));
	}

	// Check whether unprivileged user namespaces are enabled.
	// SAFETY: geteuid has no arguments or memory safety requirements.
	if unsafe { libc::geteuid() } != 0 {
		let path = Path::new("/proc/sys/kernel/unprivileged_userns_clone");
		match std::fs::read_to_string(path) {
			Ok(value) if value.trim() == "0" => {
				return Err(tg::error!(
					path = %path.display(),
					"unprivileged user namespaces are disabled; enable kernel.unprivileged_userns_clone or run the runner with the required privilege"
				));
			},
			Ok(_) => {},
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
			Err(error) => {
				return Err(tg::error!(
					!error,
					path = %path.display(),
					"failed to read the unprivileged user namespace setting"
				));
			},
		}
	}

	// Probe the required namespace operations.
	probe_container_namespaces().map_err(|error| {
		let stage = namespace_probe_stage(error.stage);
		tg::error!(
			source = error.error,
			%stage,
			"the hardened container namespace probe failed during {stage}; ensure user and mount namespaces and modern mount syscalls are allowed by the kernel, seccomp, and the host security policy"
		)
	})?;

	Ok(())
}

fn probe_container_namespaces() -> Result<(), NamespaceProbeError> {
	// Encode the identity maps.
	// SAFETY: getuid and getgid have no arguments or memory safety requirements.
	let uid = unsafe { libc::getuid() };
	let gid = unsafe { libc::getgid() };
	let uid_map = CString::new(format!("0 {uid} 1\n")).unwrap();
	let gid_map = CString::new(format!("0 {gid} 1\n")).unwrap();

	// Create the probe result pipe.
	let mut pipe = [0; 2];

	// SAFETY: The pipe array is valid for both returned descriptors.
	if unsafe { libc::pipe2(pipe.as_mut_ptr(), libc::O_CLOEXEC) } != 0 {
		return Err(NamespaceProbeError {
			error: std::io::Error::last_os_error(),
			stage: 0,
		});
	}

	// Fork the namespace probe.
	// SAFETY: fork duplicates the process and returns in both branches.
	let pid = unsafe { libc::fork() };
	if pid < 0 {
		let error = std::io::Error::last_os_error();

		// SAFETY: Both descriptors were created by pipe2 and remain owned here.
		unsafe {
			libc::close(pipe[0]);
			libc::close(pipe[1]);
		}
		return Err(NamespaceProbeError { error, stage: 0 });
	}
	if pid == 0 {
		// SAFETY: The child only calls async-signal-safe functions before exiting.
		unsafe {
			libc::close(pipe[0]);
			if libc::unshare(libc::CLONE_NEWUSER) != 0 {
				probe_child_fail(pipe[1], 1);
			}
			if write_probe_file(c"/proc/self/uid_map", uid_map.as_bytes_with_nul()) != 0 {
				probe_child_fail(pipe[1], 2);
			}
			if write_probe_file(c"/proc/self/setgroups", b"deny\0") != 0 {
				probe_child_fail(pipe[1], 3);
			}
			if write_probe_file(c"/proc/self/gid_map", gid_map.as_bytes_with_nul()) != 0 {
				probe_child_fail(pipe[1], 4);
			}
			if libc::unshare(libc::CLONE_NEWNS) != 0 {
				probe_child_fail(pipe[1], 5);
			}
			if libc::mount(
				std::ptr::null(),
				c"/".as_ptr(),
				std::ptr::null(),
				libc::MS_REC | libc::MS_PRIVATE,
				std::ptr::null(),
			) != 0
			{
				probe_child_fail(pipe[1], 6);
			}
			let flags = libc::OPEN_TREE_CLONE | libc::OPEN_TREE_CLOEXEC | AT_RECURSIVE;
			let mount = libc::syscall(libc::SYS_open_tree, libc::AT_FDCWD, c"/tmp".as_ptr(), flags);
			if mount < 0 {
				probe_child_fail(pipe[1], 7);
			}
			let attributes = [MOUNT_ATTR_NODEV, 0, 0, 0];
			if libc::syscall(
				libc::SYS_mount_setattr,
				mount,
				c"".as_ptr(),
				u32::try_from(libc::AT_EMPTY_PATH).unwrap() | AT_RECURSIVE,
				attributes.as_ptr(),
				std::mem::size_of_val(&attributes),
			) != 0
			{
				probe_child_fail(pipe[1], 8);
			}
			if libc::syscall(
				libc::SYS_move_mount,
				mount,
				c"".as_ptr(),
				libc::AT_FDCWD,
				c"/tmp".as_ptr(),
				libc::MOVE_MOUNT_F_EMPTY_PATH,
			) != 0
			{
				probe_child_fail(pipe[1], 9);
			}
			libc::close(mount.try_into().unwrap());
			libc::_exit(0);
		}
	}

	// Read the probe result.
	// SAFETY: The parent owns the read end and no longer needs the write end.
	unsafe { libc::close(pipe[1]) };

	// SAFETY: The read descriptor is uniquely owned by the parent.
	let mut reader = unsafe { std::fs::File::from_raw_fd(pipe[0]) };
	let mut bytes = [0; std::mem::size_of::<[libc::c_int; 2]>()];
	let mut length = 0;
	while length < bytes.len() {
		match reader.read(&mut bytes[length..]) {
			Ok(0) => break,
			Ok(value) => length += value,
			Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {},
			Err(error) => return Err(NamespaceProbeError { error, stage: 0 }),
		}
	}

	// Wait for the probe process.
	let mut status = 0;
	loop {
		// SAFETY: The pid identifies the child created above and status is writable.
		let result = unsafe { libc::waitpid(pid, &raw mut status, 0) };
		if result >= 0 {
			break;
		}
		let error = std::io::Error::last_os_error();
		if error.kind() != std::io::ErrorKind::Interrupted {
			return Err(NamespaceProbeError { error, stage: 0 });
		}
	}

	// Report the probe failure.
	if libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0 {
		return Ok(());
	}
	let (stage, error) = if length == bytes.len() {
		let stage = libc::c_int::from_ne_bytes(bytes[..4].try_into().unwrap());
		let errno = libc::c_int::from_ne_bytes(bytes[4..].try_into().unwrap());
		(stage, std::io::Error::from_raw_os_error(errno))
	} else {
		(
			0,
			std::io::Error::other("the container namespace probe child failed"),
		)
	};

	Err(NamespaceProbeError { error, stage })
}

unsafe fn probe_child_fail(pipe: libc::c_int, stage: libc::c_int) -> ! {
	let error = unsafe { *libc::__errno_location() };
	let values = [stage, error];
	unsafe {
		libc::write(pipe, values.as_ptr().cast(), std::mem::size_of_val(&values));
		libc::_exit(1);
	}
}

fn namespace_probe_stage(stage: libc::c_int) -> &'static str {
	match stage {
		1 => "creating a user namespace",
		2 => "mapping the user ID",
		3 => "disabling setgroups",
		4 => "mapping the group ID",
		5 => "creating a mount namespace",
		6 => "making mounts private",
		7 => "cloning a detached mount with open_tree",
		8 => "setting recursive mount attributes with mount_setattr",
		9 => "attaching a detached mount with move_mount",
		_ => "starting the namespace probe",
	}
}

unsafe fn write_probe_file(path: &std::ffi::CStr, bytes: &[u8]) -> libc::c_int {
	let fd = unsafe { libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC) };
	if fd < 0 {
		return -1;
	}
	let length = bytes.len().saturating_sub(1);
	let result = unsafe { libc::write(fd, bytes.as_ptr().cast(), length) };
	let error = unsafe { *libc::__errno_location() };
	unsafe { libc::close(fd) };
	if result == isize::try_from(length).unwrap() {
		0
	} else {
		unsafe { *libc::__errno_location() = error };
		-1
	}
}

fn validate_cgroup_v2() -> tg::Result<()> {
	// Probe a child so the hierarchy root need not expose per-cgroup limits itself.
	let name = format!("tangram-probe-{:016x}", rand::random::<u64>());
	let options = crate::cgroup::Options {
		cpu: Some(1),
		cpu_request: None,
		memory: Some((64 * 1024 * 1024).into()),
		memory_oom_group: true,
		pids: Some(32),
		..Default::default()
	};
	let cgroup = crate::cgroup::Cgroup::new(&name, &options)?;
	let directory = cgroup.handle()?.open_fd()?;
	let path = std::path::PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd()));
	validate_cgroup_features(&path)?;
	cgroup.cleanup()?;
	Ok(())
}

fn validate_cgroup_features(current: &Path) -> tg::Result<()> {
	for name in [
		"cgroup.events",
		"cgroup.kill",
		"cgroup.procs",
		"cpu.max",
		"memory.max",
		"memory.oom.group",
		"memory.swap.max",
		"pids.max",
	] {
		let path = current.join(name);
		if !path.exists() {
			return Err(tg::error!(
				path = %path.display(),
				"the hardened runner requires the cgroup v2 {name} feature"
			));
		}
	}

	Ok(())
}

fn validate_seccomp() -> tg::Result<()> {
	let mut action = libc::SECCOMP_RET_ERRNO;

	// SAFETY: The kernel only reads and may normalize the action value.
	let result = unsafe {
		libc::syscall(
			libc::SYS_seccomp,
			libc::SECCOMP_GET_ACTION_AVAIL,
			0,
			&raw mut action,
		)
	};
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(
			!error,
			"seccomp filtering is unavailable; use a kernel with seccomp filter support and allow the seccomp syscall"
		));
	}

	Ok(())
}

fn validate_mount_syscalls() -> tg::Result<()> {
	probe_openat2()?;

	Ok(())
}

fn probe_openat2() -> tg::Result<()> {
	// Encode the path resolution options.
	let path = CString::new(".").unwrap();

	// SAFETY: The open_how type is valid when zero initialized.
	let mut how: libc::open_how = unsafe { std::mem::zeroed() };
	how.flags = u64::try_from(libc::O_PATH | libc::O_CLOEXEC).unwrap();
	how.resolve = 0x08 | 0x02 | 0x04;

	// Open the probe root.
	let root = std::fs::File::open("/")
		.map_err(|error| tg::error!(!error, "failed to open the root for the openat2 probe"))?;

	// Probe the constrained path lookup.
	// SAFETY: The path and open_how pointers remain valid for the syscall.
	let fd = unsafe {
		libc::syscall(
			libc::SYS_openat2,
			root.as_raw_fd(),
			path.as_ptr(),
			&raw const how,
			std::mem::size_of::<libc::open_how>(),
		)
	};
	if fd < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(
			!error,
			"openat2 is unavailable or blocked; hardened container mounts require openat2"
		));
	}

	// Close the probe descriptor.
	// SAFETY: The syscall returned a newly owned descriptor.
	unsafe { libc::close(fd.try_into().unwrap()) };

	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn find_the_subordinate_range() {
		let contents = indoc::indoc!(
			"
				# A comment.
				other:100000:65536
				nitsky:abc:65536
				nitsky:200000:0
				nitsky:165536:65536
				nitsky:300000:65536
			"
		);
		assert_eq!(
			subordinate_range(contents, Some("nitsky"), None),
			Some((165_536, 65_536))
		);
		assert_eq!(
			subordinate_range(contents, Some("other"), Some(1001)),
			Some((100_000, 65_536))
		);
		assert_eq!(subordinate_range(contents, Some("tangram"), None), None);
	}

	#[test]
	fn find_the_subordinate_range_by_uid() {
		let contents = "1001:400000:1000\nnitsky:165536:65536\n";
		assert_eq!(
			subordinate_range(contents, Some("nitsky"), Some(1001)),
			Some((400_000, 1000))
		);
		assert_eq!(
			subordinate_range(contents, Some("nitsky"), None),
			Some((165_536, 65_536))
		);
		assert_eq!(subordinate_range(contents, Some("other"), Some(1002)), None);
		assert_eq!(
			subordinate_range(contents, None, Some(1001)),
			Some((400_000, 1000))
		);
		assert_eq!(subordinate_range(contents, None, Some(1002)), None);
	}

	#[test]
	fn skip_a_subordinate_range_that_overflows() {
		let contents = "tangram:4294967295:2\ntangram:4294901760:65535\n";
		assert_eq!(
			subordinate_range(contents, Some("tangram"), None),
			Some((4_294_901_760, 65_535))
		);
	}

	#[test]
	fn validate_required_cgroup_features() {
		let temp = tangram_util::fs::Temp::new().unwrap();
		let current = temp.path().join("runner");
		std::fs::create_dir_all(&current).unwrap();
		for name in [
			"cgroup.events",
			"cgroup.kill",
			"cgroup.procs",
			"cpu.max",
			"memory.max",
			"memory.oom.group",
			"memory.swap.max",
			"pids.max",
		] {
			std::fs::write(current.join(name), "").unwrap();
		}

		validate_cgroup_features(&current).unwrap();
		std::fs::remove_file(current.join("cgroup.kill")).unwrap();
		let error = validate_cgroup_features(&current).unwrap_err();
		assert!(error.trace().to_string().contains("cgroup.kill"));
	}

	#[test]
	fn mount_syscalls_are_available() {
		probe_container_namespaces().unwrap();
		validate_mount_syscalls().unwrap();
	}

	#[test]
	fn seccomp_is_available() {
		validate_seccomp().unwrap();
	}

	#[test]
	fn user_namespaces_are_usable() {
		if std::fs::read_to_string("/proc/sys/user/max_user_namespaces")
			.ok()
			.and_then(|value| value.trim().parse::<u64>().ok())
			.is_some_and(|value| value > 0)
		{
			probe_container_namespaces().unwrap();
		}
	}
}
