use {
	num::ToPrimitive as _,
	rustix::thread::{
		CapabilitySet, CapabilitySets, clear_ambient_capability_set,
		configure_capability_in_ambient_set, set_capabilities,
	},
	std::{
		io::{Read as _, Write as _},
		os::{
			fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd},
			unix::net::UnixStream,
		},
	},
	tangram_client::prelude::*,
};

/// The capabilities that a root workload keeps, which match podman's default capabilities.
pub(crate) const CAPABILITIES: CapabilitySet = CapabilitySet::CHOWN
	.union(CapabilitySet::DAC_OVERRIDE)
	.union(CapabilitySet::FOWNER)
	.union(CapabilitySet::FSETID)
	.union(CapabilitySet::KILL)
	.union(CapabilitySet::NET_BIND_SERVICE)
	.union(CapabilitySet::SETFCAP)
	.union(CapabilitySet::SETGID)
	.union(CapabilitySet::SETPCAP)
	.union(CapabilitySet::SETUID)
	.union(CapabilitySet::SYS_CHROOT);

pub(crate) fn fork() -> tg::Result<libc::pid_t> {
	let pid = unsafe { libc::fork() };
	if pid < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to fork the sandbox child"));
	}
	Ok(pid)
}

/// Validate that the process has one thread, so that a forked child that does not execute a new program cannot inherit a lock that another thread held.
pub(crate) fn validate_single_threaded() -> tg::Result<()> {
	let threads = std::fs::read_dir("/proc/self/task")
		.map_err(|error| tg::error!(!error, "failed to read the threads of the process"))?
		.count();
	if threads != 1 {
		return Err(tg::error!(
			%threads,
			"the process must have one thread to fork without executing"
		));
	}
	Ok(())
}

pub(crate) fn validate_descriptor(fd: RawFd) -> tg::Result<()> {
	// Check the descriptor without taking ownership of it.
	// SAFETY: fcntl accepts a numeric descriptor and does not retain any pointers.
	if unsafe { libc::fcntl(fd, libc::F_GETFD) } < 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			%fd,
			"the launch descriptor is not open"
		));
	}
	Ok(())
}

/// Open a pidfd for each descendant of a process, skipping those that exit or that this process cannot inspect.
pub(crate) fn descendants(pid: u32) -> Vec<OwnedFd> {
	let mut output = Vec::new();
	let mut pending = vec![pid];
	while let Some(pid) = pending.pop() {
		let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
			continue;
		};
		for task in tasks.flatten() {
			let Ok(children) = std::fs::read_to_string(task.path().join("children")) else {
				continue;
			};
			let children = children
				.split_ascii_whitespace()
				.filter_map(|child| child.parse::<u32>().ok());
			for child in children {
				// SAFETY: pidfd_open takes scalar arguments and returns a new descriptor.
				let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, child, 0) };
				if let Ok(fd) = RawFd::try_from(fd)
					&& fd >= 0
				{
					// SAFETY: The syscall returned a new descriptor that nothing else owns.
					output.push(unsafe { OwnedFd::from_raw_fd(fd) });
				}
				pending.push(child);
			}
		}
	}
	output
}

/// Wait for the processes of pidfds to exit.
pub(crate) fn wait_for_exit(pidfds: &[OwnedFd], timeout: std::time::Duration) -> tg::Result<()> {
	let deadline = std::time::Instant::now() + timeout;
	for pidfd in pidfds {
		loop {
			let remaining = deadline.saturating_duration_since(std::time::Instant::now());
			let milliseconds = i32::try_from(remaining.as_millis()).unwrap_or(i32::MAX);
			let mut poll = libc::pollfd {
				events: libc::POLLIN,
				fd: pidfd.as_raw_fd(),
				revents: 0,
			};

			// SAFETY: The pointer refers to one valid pollfd for the duration of the call.
			let ready = unsafe { libc::poll(&raw mut poll, 1, milliseconds) };
			if ready > 0 {
				break;
			}
			if ready == 0 {
				return Err(tg::error!(
					"timed out waiting for the sandbox processes to exit"
				));
			}
			let error = std::io::Error::last_os_error();
			if error.kind() != std::io::ErrorKind::Interrupted {
				return Err(tg::error!(
					!error,
					"failed to wait for the sandbox processes"
				));
			}
		}
	}
	Ok(())
}

pub(crate) fn open_pidfd() -> tg::Result<OwnedFd> {
	// SAFETY: Both system calls take only scalar arguments.
	let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, libc::getpid(), 0) };
	if fd < 0 {
		return Err(tg::error!(
			source = std::io::Error::last_os_error(),
			"failed to open the launcher pidfd"
		));
	}

	// SAFETY: The successful syscall returned a newly owned descriptor.
	let fd = unsafe { OwnedFd::from_raw_fd(fd.try_into().unwrap()) };

	Ok(fd)
}

pub(crate) fn validate_parent(parent: &OwnedFd) -> tg::Result<()> {
	let mut descriptor = libc::pollfd {
		events: libc::POLLIN,
		fd: parent.as_raw_fd(),
		revents: 0,
	};
	loop {
		// SAFETY: The pollfd is valid for one descriptor and poll does not retain its address.
		let result = unsafe { libc::poll(&raw mut descriptor, 1, 0) };
		if result == 0 {
			return Ok(());
		}
		if result > 0 {
			return Err(tg::error!(
				"the parent exited while changing the sandbox identity"
			));
		}
		let error = std::io::Error::last_os_error();
		if error.kind() != std::io::ErrorKind::Interrupted {
			return Err(tg::error!(!error, "failed to query the launcher pidfd"));
		}
	}
}

pub(crate) fn set_rlimit_nofile(limit: Option<u64>) -> tg::Result<()> {
	let Some(limit) = limit else {
		return Ok(());
	};
	#[allow(unreachable_code, reason = "rlim_t is u64 on some Linux targets")]
	let limit = libc::rlim_t::try_from(limit)
		.map_err(|error| tg::error!(!error, "the open file limit is too large"))?;
	let rlimit = libc::rlimit {
		rlim_cur: limit,
		rlim_max: limit,
	};
	let result = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raw const rlimit) };
	if result < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to set the open file limit"));
	}

	Ok(())
}

pub(crate) fn enter_user_namespace(uid: libc::uid_t, gid: libc::gid_t) -> tg::Result<()> {
	let host_uid = unsafe { libc::getuid() };
	let host_gid = unsafe { libc::getgid() };
	unshare(libc::CLONE_NEWUSER, "failed to unshare the user namespace")?;
	std::fs::write("/proc/self/uid_map", format!("{uid} {host_uid} 1\n"))
		.map_err(|error| tg::error!(!error, "failed to write the uid map"))?;
	std::fs::write("/proc/self/setgroups", "deny")
		.map_err(|error| tg::error!(!error, "failed to deny setgroups"))?;
	std::fs::write("/proc/self/gid_map", format!("{gid} {host_gid} 1\n"))
		.map_err(|error| tg::error!(!error, "failed to write the gid map"))?;
	Ok(())
}

pub(crate) fn enter_user_namespace_with_parent(
	fd: RawFd,
	count: usize,
) -> tg::Result<Vec<OwnedFd>> {
	// Validate the synchronization descriptor.
	if fd < 0 {
		return Err(tg::error!(fd = %fd, "the user namespace requires a valid sync fd"));
	}

	// Create the user namespace.
	unshare(libc::CLONE_NEWUSER, "failed to unshare the user namespace")?;

	// Send the process identity to the parent.
	// SAFETY: The descriptor is inherited from the parent and is exclusively owned here.
	let fd = unsafe { OwnedFd::from_raw_fd(fd) };
	let mut socket = UnixStream::from(fd);

	// SAFETY: This function has no preconditions.
	let pid = unsafe { libc::getpid() };
	socket
		.write_all(&pid.to_ne_bytes())
		.map_err(|error| tg::error!(!error, "failed to signal user namespace readiness"))?;

	// Wait for the parent to install the identity maps and send the ID-mapped mounts.
	let filesystems = if count == 0 {
		let mut buffer = [0];
		socket
			.read_exact(&mut buffer)
			.map_err(|error| tg::error!(!error, "failed to wait for the user namespace mapping"))?;
		Vec::new()
	} else {
		let socket = socket.into();
		(0..count)
			.map(|_| crate::filesystem::receive(&socket))
			.collect::<tg::Result<Vec<_>>>()?
	};

	// Clear the supplementary groups.
	let result = unsafe { libc::setgroups(0, std::ptr::null()) };
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to clear supplementary groups"));
	}

	Ok(filesystems)
}

pub(crate) fn unshare(flags: libc::c_int, message: &'static str) -> tg::Result<()> {
	let result = unsafe { libc::unshare(flags) };
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "{}", message));
	}
	Ok(())
}

pub(crate) fn set_hostname(hostname: &str) -> tg::Result<()> {
	let result = unsafe { libc::sethostname(hostname.as_ptr().cast(), hostname.len()) };
	if result != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to set the hostname"));
	}
	Ok(())
}

pub(crate) fn start_session() -> tg::Result<()> {
	let ret = unsafe { libc::setsid() };
	if ret < 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to start a new session"));
	}
	Ok(())
}

pub(crate) fn setresuid(uid: libc::uid_t) -> tg::Result<()> {
	let ret = unsafe { libc::setresuid(uid, uid, uid) };
	if ret != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, uid = %uid, "failed to set the uid"));
	}
	Ok(())
}

pub(crate) fn setresgid(gid: libc::gid_t) -> tg::Result<()> {
	let ret = unsafe { libc::setresgid(gid, gid, gid) };
	if ret != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, gid = %gid, "failed to set the gid"));
	}
	Ok(())
}

pub(crate) fn set_filesystem_ids(uid: libc::uid_t, gid: libc::gid_t) -> tg::Result<()> {
	// SAFETY: These calls change only this process's filesystem credentials, and the all-ones ID queries them without changing them.
	unsafe {
		libc::setfsgid(gid);
		if libc::setfsgid(libc::gid_t::MAX).cast_unsigned() != gid {
			return Err(tg::error!(%gid, "failed to set the filesystem gid"));
		}
		libc::setfsuid(uid);
		if libc::setfsuid(libc::uid_t::MAX).cast_unsigned() != uid {
			return Err(tg::error!(%uid, "failed to set the filesystem uid"));
		}
	}
	Ok(())
}

pub(crate) fn set_no_new_privs() -> tg::Result<()> {
	let ret = unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) };
	if ret != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to set no_new_privs"));
	}
	Ok(())
}

pub(crate) fn set_securebits() -> tg::Result<()> {
	const SECBIT_NOROOT: libc::c_int = 1 << 0;
	const SECBIT_NOROOT_LOCKED: libc::c_int = 1 << 1;
	const SECBIT_NO_SETUID_FIXUP: libc::c_int = 1 << 2;
	const SECBIT_NO_SETUID_FIXUP_LOCKED: libc::c_int = 1 << 3;
	const SECBIT_KEEP_CAPS_LOCKED: libc::c_int = 1 << 5;
	const SECBIT_NO_CAP_AMBIENT_RAISE: libc::c_int = 1 << 6;
	const SECBIT_NO_CAP_AMBIENT_RAISE_LOCKED: libc::c_int = 1 << 7;
	const PR_SET_SECUREBITS: libc::c_int = 28;

	// Compute the securebits mask.
	let securebits = SECBIT_NOROOT
		| SECBIT_NOROOT_LOCKED
		| SECBIT_NO_SETUID_FIXUP
		| SECBIT_NO_SETUID_FIXUP_LOCKED
		| SECBIT_KEEP_CAPS_LOCKED
		| SECBIT_NO_CAP_AMBIENT_RAISE
		| SECBIT_NO_CAP_AMBIENT_RAISE_LOCKED;

	// Lock the securebits.
	let ret = unsafe { libc::prctl(PR_SET_SECUREBITS, securebits, 0, 0, 0) };
	if ret != 0 {
		let error = std::io::Error::last_os_error();
		return Err(tg::error!(!error, "failed to set securebits"));
	}

	Ok(())
}

#[must_use]
pub(crate) fn capabilities(uid: libc::uid_t) -> CapabilitySet {
	if uid == 0 {
		CAPABILITIES
	} else {
		CapabilitySet::empty()
	}
}

#[must_use]
pub(crate) fn capability_names(capabilities: CapabilitySet) -> Vec<String> {
	capabilities
		.iter_names()
		.map(|(name, _)| format!("CAP_{name}"))
		.collect()
}

pub(crate) fn set_ambient_capabilities(capabilities: CapabilitySet) -> tg::Result<()> {
	// Clear the ambient capabilities.
	clear_ambient_capability_set()
		.map_err(|error| tg::error!(!error, "failed to clear ambient capabilities"))?;

	// Add the capabilities to the inheritable set, which must contain every ambient capability.
	let mut sets = rustix::thread::capabilities(None)
		.map_err(|error| tg::error!(!error, "failed to read the capabilities"))?;
	sets.inheritable = capabilities;
	set_capabilities(None, sets)
		.map_err(|error| tg::error!(!error, "failed to set the inheritable capabilities"))?;

	// Raise the ambient capabilities, so that they survive execve.
	for capability in capabilities {
		configure_capability_in_ambient_set(capability, true).map_err(|error| {
			tg::error!(
				!error,
				capability = ?capability,
				"failed to raise an ambient capability"
			)
		})?;
	}

	Ok(())
}

pub(crate) fn restrict_capabilities(capabilities: CapabilitySet) -> tg::Result<()> {
	const PR_CAPBSET_DROP: libc::c_int = 24;

	// Drop every capability outside the default capabilities from the bounding set.
	for capability in 0..64 {
		// SAFETY: prctl takes scalar arguments and the operation does not retain pointers.
		if unsafe { libc::prctl(libc::PR_CAPBSET_READ, capability, 0, 0, 0) } < 0 {
			let error = std::io::Error::last_os_error();
			if error.raw_os_error() == Some(libc::EINVAL) {
				break;
			}
			return Err(tg::error!(
				!error,
				"failed to read the capability bounding set"
			));
		}
		if CAPABILITIES.bits() & (1 << capability) != 0 {
			continue;
		}

		// SAFETY: prctl takes scalar arguments and the operation does not retain pointers.
		if unsafe { libc::prctl(PR_CAPBSET_DROP, capability, 0, 0, 0) } != 0 {
			return Err(tg::error!(
				source = std::io::Error::last_os_error(),
				capability = %capability,
				"failed to drop a capability from the bounding set"
			));
		}
	}

	// Restrict the effective, permitted, and inheritable capabilities.
	let sets = CapabilitySets {
		effective: capabilities,
		inheritable: capabilities,
		permitted: capabilities,
	};
	set_capabilities(None, sets)
		.map_err(|error| tg::error!(!error, "failed to restrict the capabilities"))?;

	Ok(())
}

pub(crate) fn close_non_std_fds() -> tg::Result<()> {
	const CLOSE_RANGE_UNSHARE: libc::c_uint = 1 << 1;
	let max = libc::c_uint::MAX;
	let result = unsafe { libc::syscall(libc::SYS_close_range, 3u32, max, CLOSE_RANGE_UNSHARE) };
	if result == 0 {
		return Ok(());
	}
	let error = std::io::Error::last_os_error();
	if !matches!(
		error.raw_os_error(),
		Some(libc::ENOSYS | libc::EINVAL | libc::EPERM)
	) {
		return Err(tg::error!(!error, "failed to close extra file descriptors"));
	}
	close_non_std_fds_fallback()
}

pub(crate) fn close_non_std_fds_fallback() -> tg::Result<()> {
	let entries = std::fs::read_dir("/proc/self/fd")
		.map_err(|error| tg::error!(!error, "failed to enumerate file descriptors"))?;
	let mut fds = Vec::new();
	for entry in entries {
		let entry =
			entry.map_err(|error| tg::error!(!error, "failed to read a directory entry"))?;
		let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
			continue;
		};
		let Ok(fd) = name.parse::<RawFd>() else {
			continue;
		};
		if fd <= libc::STDERR_FILENO {
			continue;
		}
		fds.push(fd);
	}
	for fd in fds {
		unsafe {
			libc::close(fd);
		}
	}
	Ok(())
}

pub(crate) fn wait_for_child(child: libc::pid_t) -> tg::Result<u8> {
	loop {
		let mut status = 0;
		let result = unsafe { libc::waitpid(child, std::ptr::addr_of_mut!(status), 0) };
		if result < 0 {
			let error = std::io::Error::last_os_error();
			if error.raw_os_error() == Some(libc::EINTR) {
				continue;
			}
			return Err(tg::error!(!error, "failed to wait for the sandbox child"));
		}
		if libc::WIFEXITED(status) {
			return Ok(libc::WEXITSTATUS(status).min(255).to_u8().unwrap());
		}
		if libc::WIFSIGNALED(status) {
			let signal = libc::WTERMSIG(status);
			return Ok((128 + signal).min(255).to_u8().unwrap());
		}
		return Ok(1);
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn wait_for_descendants() {
		// Start a process with a child.
		let mut parent = std::process::Command::new("sh")
			.args(["-c", "sleep 30 & wait"])
			.spawn()
			.unwrap();
		let mut pidfds = descendants(parent.id());
		while pidfds.is_empty() {
			std::thread::sleep(std::time::Duration::from_millis(10));
			pidfds = descendants(parent.id());
		}

		// The child outlives its parent.
		parent.kill().unwrap();
		parent.wait().unwrap();
		let timeout = std::time::Duration::from_millis(10);
		assert!(wait_for_exit(&pidfds, timeout).is_err());

		// The wait ends when the child exits.
		for pidfd in &pidfds {
			// SAFETY: The arguments are a valid pidfd and a null signal info.
			let result = unsafe {
				libc::syscall(
					libc::SYS_pidfd_send_signal,
					pidfd.as_raw_fd(),
					libc::SIGKILL,
					std::ptr::null::<libc::siginfo_t>(),
					0,
				)
			};
			assert_eq!(result, 0);
		}
		wait_for_exit(&pidfds, std::time::Duration::from_secs(5)).unwrap();
	}
}
