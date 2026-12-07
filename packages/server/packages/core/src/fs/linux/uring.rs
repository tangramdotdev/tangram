use {
	crate::context::Credentials,
	io_uring::{IoUring, Probe, opcode, squeue, types},
	std::{
		cell::RefCell,
		ffi::{CStr, CString},
		os::{
			fd::{FromRawFd as _, OwnedFd, RawFd},
			unix::ffi::OsStrExt as _,
		},
		path::Path,
		sync::OnceLock,
	},
};

const MAX_PERSONALITIES: usize = 64;
const RING_ENTRIES: u32 = 128;

static AVAILABLE: OnceLock<bool> = OnceLock::new();

thread_local! {
	static RING: RefCell<Option<Ring>> = const { RefCell::new(None) };
}

pub(in crate::fs) enum BatchOp {
	CreateFile {
		dirfd: RawFd,
		how: types::OpenHow,
		path: CString,
	},
	Mkdir {
		dirfd: RawFd,
		mode: u32,
		path: CString,
	},
	Symlink {
		dirfd: RawFd,
		path: CString,
		target: CString,
	},
}

struct Ring {
	inner: IoUring,
	personalities: Vec<(Credentials, u16)>,
	supports_xattr: bool,
}

impl Ring {
	fn new() -> std::io::Result<Self> {
		let inner = IoUring::new(RING_ENTRIES)?;
		let mut probe = Probe::new();
		inner.submitter().register_probe(&mut probe)?;
		let supported = probe.is_supported(opcode::OpenAt2::CODE)
			&& probe.is_supported(opcode::MkDirAt::CODE)
			&& probe.is_supported(opcode::SymlinkAt::CODE)
			&& probe.is_supported(opcode::UnlinkAt::CODE);
		if !supported {
			return Err(std::io::Error::from_raw_os_error(libc::ENOSYS));
		}
		let supports_xattr = probe.is_supported(opcode::FGetXattr::CODE)
			&& probe.is_supported(opcode::FSetXattr::CODE);
		let ring = Self {
			inner,
			personalities: Vec::new(),
			supports_xattr,
		};
		Ok(ring)
	}

	fn personality(&mut self, credentials: &Credentials) -> std::io::Result<u16> {
		if let Some((_, id)) = self
			.personalities
			.iter()
			.find(|(existing, _)| existing == credentials)
		{
			return Ok(*id);
		}
		if self.personalities.len() >= MAX_PERSONALITIES {
			let (_, evicted) = self.personalities.remove(0);
			self.inner.submitter().unregister_personality(evicted).ok();
		}
		let id = super::with_credentials(credentials, || {
			self.inner.submitter().register_personality()
		})?;
		self.personalities.push((credentials.clone(), id));
		Ok(id)
	}

	fn submit_one(&mut self, entry: &squeue::Entry) -> std::io::Result<i32> {
		// SAFETY: All pointers in the entry remain valid until the completion is reaped below.
		unsafe {
			self.inner
				.submission()
				.push(entry)
				.map_err(|_| std::io::Error::other("the io_uring submission queue is full"))?;
		}
		self.submit_and_wait(1)?;
		let cqe = self
			.inner
			.completion()
			.next()
			.ok_or_else(|| std::io::Error::other("expected an io_uring completion"))?;
		Ok(cqe.result())
	}

	fn submit_and_wait(&mut self, want: usize) -> std::io::Result<()> {
		loop {
			match self.inner.submit_and_wait(want) {
				Ok(_) => return Ok(()),
				Err(error) if error.kind() == std::io::ErrorKind::Interrupted => (),
				Err(error) => return Err(error),
			}
		}
	}
}

pub(super) fn is_available() -> bool {
	if let Some(available) = AVAILABLE.get() {
		return *available;
	}
	let available = with_ring(|_| ()).is_some();
	*AVAILABLE.get_or_init(|| available)
}

pub(super) fn openat2(
	credentials: &Credentials,
	dirfd: RawFd,
	path: &Path,
	how: &types::OpenHow,
) -> Option<std::io::Result<OwnedFd>> {
	let path = match path_to_cstring(path) {
		Ok(path) => path,
		Err(error) => return Some(Err(error)),
	};
	with_ring(|ring| {
		let personality = ring.personality(credentials)?;
		let entry = opcode::OpenAt2::new(types::Fd(dirfd), path.as_ptr(), how)
			.build()
			.personality(personality);
		let result = ring.submit_one(&entry)?;
		if result < 0 {
			return Err(std::io::Error::from_raw_os_error(-result));
		}
		// SAFETY: `openat2` returned a new owned file descriptor.
		let fd = unsafe { OwnedFd::from_raw_fd(result) };
		Ok(fd)
	})
}

pub(super) fn mkdirat(
	credentials: &Credentials,
	dirfd: RawFd,
	path: &Path,
	mode: u32,
) -> Option<std::io::Result<()>> {
	let path = match path_to_cstring(path) {
		Ok(path) => path,
		Err(error) => return Some(Err(error)),
	};
	with_ring(|ring| {
		let personality = ring.personality(credentials)?;
		let entry = opcode::MkDirAt::new(types::Fd(dirfd), path.as_ptr())
			.mode(mode)
			.build()
			.personality(personality);
		let result = ring.submit_one(&entry)?;
		if result < 0 {
			return Err(std::io::Error::from_raw_os_error(-result));
		}
		Ok(())
	})
}

pub(super) fn symlinkat(
	credentials: &Credentials,
	dirfd: RawFd,
	target: &Path,
	path: &Path,
) -> Option<std::io::Result<()>> {
	let target = match path_to_cstring(target) {
		Ok(target) => target,
		Err(error) => return Some(Err(error)),
	};
	let path = match path_to_cstring(path) {
		Ok(path) => path,
		Err(error) => return Some(Err(error)),
	};
	with_ring(|ring| {
		let personality = ring.personality(credentials)?;
		let entry = opcode::SymlinkAt::new(types::Fd(dirfd), target.as_ptr(), path.as_ptr())
			.build()
			.personality(personality);
		let result = ring.submit_one(&entry)?;
		if result < 0 {
			return Err(std::io::Error::from_raw_os_error(-result));
		}
		Ok(())
	})
}

pub(super) fn unlinkat(
	credentials: &Credentials,
	dirfd: RawFd,
	path: &Path,
	flags: i32,
) -> Option<std::io::Result<()>> {
	let path = match path_to_cstring(path) {
		Ok(path) => path,
		Err(error) => return Some(Err(error)),
	};
	with_ring(|ring| {
		let personality = ring.personality(credentials)?;
		let entry = opcode::UnlinkAt::new(types::Fd(dirfd), path.as_ptr())
			.flags(flags)
			.build()
			.personality(personality);
		let result = ring.submit_one(&entry)?;
		if result < 0 {
			return Err(std::io::Error::from_raw_os_error(-result));
		}
		Ok(())
	})
}

pub(super) fn fgetxattr(
	credentials: &Credentials,
	fd: RawFd,
	name: &CStr,
) -> Option<std::io::Result<Option<Vec<u8>>>> {
	let result = with_ring(
		|ring| -> std::io::Result<Option<std::io::Result<Option<Vec<u8>>>>> {
			if !ring.supports_xattr {
				return Ok(None);
			}
			let personality = ring.personality(credentials)?;
			let mut buffer = vec![0u8; 4096];
			let len = u32::try_from(buffer.len()).unwrap();
			let entry = opcode::FGetXattr::new(
				types::Fd(fd),
				name.as_ptr(),
				buffer.as_mut_ptr().cast(),
				len,
			)
			.build()
			.personality(personality);
			let result = ring.submit_one(&entry)?;
			if result >= 0 {
				let len = usize::try_from(result).unwrap();
				buffer.truncate(len);
				return Ok(Some(Ok(Some(buffer))));
			}
			let errno = -result;
			if errno == libc::ENODATA {
				return Ok(Some(Ok(None)));
			}
			if errno != libc::ERANGE {
				return Ok(Some(Err(std::io::Error::from_raw_os_error(errno))));
			}

			// Query the exact attribute size and retry.
			let entry =
				opcode::FGetXattr::new(types::Fd(fd), name.as_ptr(), std::ptr::null_mut(), 0)
					.build()
					.personality(personality);
			let size = ring.submit_one(&entry)?;
			if size < 0 {
				let errno = -size;
				if errno == libc::ENODATA {
					return Ok(Some(Ok(None)));
				}
				return Ok(Some(Err(std::io::Error::from_raw_os_error(errno))));
			}
			let size = usize::try_from(size).unwrap();
			let mut buffer = vec![0u8; size];
			let len = u32::try_from(buffer.len()).map_err(std::io::Error::other)?;
			let entry = opcode::FGetXattr::new(
				types::Fd(fd),
				name.as_ptr(),
				buffer.as_mut_ptr().cast(),
				len,
			)
			.build()
			.personality(personality);
			let result = ring.submit_one(&entry)?;
			if result < 0 {
				let errno = -result;
				if errno == libc::ENODATA {
					return Ok(Some(Ok(None)));
				}
				return Ok(Some(Err(std::io::Error::from_raw_os_error(errno))));
			}
			let len = usize::try_from(result).unwrap();
			buffer.truncate(len);
			Ok(Some(Ok(Some(buffer))))
		},
	)?;
	match result {
		Ok(Some(value)) => Some(value),
		Ok(None) => None,
		Err(error) => Some(Err(error)),
	}
}

pub(super) fn fsetxattr(
	credentials: &Credentials,
	fd: RawFd,
	name: &CStr,
	value: &[u8],
) -> Option<std::io::Result<()>> {
	let len = match u32::try_from(value.len()) {
		Ok(len) => len,
		Err(error) => return Some(Err(std::io::Error::other(error))),
	};
	let result = with_ring(|ring| -> std::io::Result<Option<std::io::Result<()>>> {
		if !ring.supports_xattr {
			return Ok(None);
		}
		let personality = ring.personality(credentials)?;
		let entry =
			opcode::FSetXattr::new(types::Fd(fd), name.as_ptr(), value.as_ptr().cast(), len)
				.build()
				.personality(personality);
		let result = ring.submit_one(&entry)?;
		if result < 0 {
			return Ok(Some(Err(std::io::Error::from_raw_os_error(-result))));
		}
		Ok(Some(Ok(())))
	})?;
	match result {
		Ok(Some(value)) => Some(value),
		Ok(None) => None,
		Err(error) => Some(Err(error)),
	}
}

pub(in crate::fs) fn submit_batch(
	credentials: &Credentials,
	ops: &[BatchOp],
) -> Option<std::io::Result<Vec<std::io::Result<i32>>>> {
	with_ring(|ring| {
		let personality = ring.personality(credentials)?;
		let mut results = Vec::with_capacity(ops.len());
		let chunk_size = usize::try_from(RING_ENTRIES).unwrap();
		for chunk in ops.chunks(chunk_size) {
			let mut chunk_results: Vec<Option<std::io::Result<i32>>> =
				(0..chunk.len()).map(|_| None).collect();
			for (index, op) in chunk.iter().enumerate() {
				let entry = match op {
					BatchOp::CreateFile { dirfd, how, path } => {
						opcode::OpenAt2::new(types::Fd(*dirfd), path.as_ptr(), how).build()
					},
					BatchOp::Mkdir { dirfd, mode, path } => {
						opcode::MkDirAt::new(types::Fd(*dirfd), path.as_ptr())
							.mode(*mode)
							.build()
					},
					BatchOp::Symlink {
						dirfd,
						path,
						target,
					} => opcode::SymlinkAt::new(types::Fd(*dirfd), target.as_ptr(), path.as_ptr())
						.build(),
				};
				let entry = entry.personality(personality).user_data(index as u64);
				// SAFETY: Every pointer in `chunk` stays alive until all completions in this chunk are reaped below.
				unsafe {
					ring.inner.submission().push(&entry).map_err(|_| {
						std::io::Error::other("the io_uring submission queue is full")
					})?;
				}
			}
			let mut reaped = 0;
			while reaped < chunk.len() {
				ring.submit_and_wait(chunk.len() - reaped)?;
				for cqe in ring.inner.completion() {
					let index = usize::try_from(cqe.user_data()).unwrap();
					let result = cqe.result();
					let result = if result < 0 {
						Err(std::io::Error::from_raw_os_error(-result))
					} else {
						Ok(result)
					};
					chunk_results[index] = Some(result);
					reaped += 1;
				}
			}
			for result in chunk_results {
				results.push(result.unwrap());
			}
		}
		Ok(results)
	})
}

pub(in crate::fs) fn submit_fsetxattrs(
	credentials: &Credentials,
	ops: &[(RawFd, CString, &[u8])],
) -> Option<std::io::Result<Vec<std::io::Result<()>>>> {
	let result = with_ring(
		|ring| -> std::io::Result<Option<Vec<std::io::Result<()>>>> {
			if !ring.supports_xattr {
				return Ok(None);
			}
			let personality = ring.personality(credentials)?;
			let mut results = Vec::with_capacity(ops.len());
			let chunk_size = usize::try_from(RING_ENTRIES).unwrap();
			for chunk in ops.chunks(chunk_size) {
				let mut chunk_results: Vec<Option<std::io::Result<()>>> =
					(0..chunk.len()).map(|_| None).collect();
				for (index, (fd, name, value)) in chunk.iter().enumerate() {
					let len = u32::try_from(value.len()).map_err(std::io::Error::other)?;
					let entry = opcode::FSetXattr::new(
						types::Fd(*fd),
						name.as_ptr(),
						value.as_ptr().cast(),
						len,
					)
					.build()
					.personality(personality)
					.user_data(index as u64);
					// SAFETY: Every pointer in `chunk` stays alive until all completions in this chunk are reaped below.
					unsafe {
						ring.inner.submission().push(&entry).map_err(|_| {
							std::io::Error::other("the io_uring submission queue is full")
						})?;
					}
				}
				let mut reaped = 0;
				while reaped < chunk.len() {
					ring.submit_and_wait(chunk.len() - reaped)?;
					for cqe in ring.inner.completion() {
						let index = usize::try_from(cqe.user_data()).unwrap();
						let result = cqe.result();
						let result = if result < 0 {
							Err(std::io::Error::from_raw_os_error(-result))
						} else {
							Ok(())
						};
						chunk_results[index] = Some(result);
						reaped += 1;
					}
				}
				for result in chunk_results {
					results.push(result.unwrap());
				}
			}
			Ok(Some(results))
		},
	)?;
	match result {
		Ok(Some(value)) => Some(Ok(value)),
		Ok(None) => None,
		Err(error) => Some(Err(error)),
	}
}

pub(in crate::fs) fn path_to_cstring(path: &Path) -> std::io::Result<CString> {
	CString::new(path.as_os_str().as_bytes())
		.map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))
}

fn with_ring<T>(f: impl FnOnce(&mut Ring) -> T) -> Option<T> {
	if matches!(AVAILABLE.get(), Some(false)) {
		return None;
	}
	RING.with(|cell| {
		let mut slot = cell.borrow_mut();
		if slot.is_none() {
			if let Ok(ring) = Ring::new() {
				let _ = AVAILABLE.set(true);
				*slot = Some(ring);
			} else {
				let _ = AVAILABLE.set(false);
				return None;
			}
		}
		Some(f(slot.as_mut().unwrap()))
	})
}
