use super::*;

#[derive(serde::Deserialize, serde::Serialize)]
pub struct Detached {
	pub(super) address: usize,
	pub(super) backings: PassthroughBackings,
	pub(super) connection_id: u64,
	pub(super) features: Features,
	pub(super) owner: Owner,
	pub(super) payload: usize,
	pub(super) requests: Vec<u64>,
}

pub(super) struct Handoff {
	pub(super) buffers: Arc<Buffers>,
	connection_id: u64,
	pub(super) control_stop: OwnedFd,
	pub(super) disabled: AtomicBool,
	fd: Arc<OwnedFd>,
	pub(super) parked: tokio::sync::watch::Sender<Option<Vec<u64>>>,
	pub(super) prefix: std::sync::OnceLock<String>,
	pub(super) resume: Option<Vec<u64>>,
	pub(super) stopped: AtomicBool,
}

pub(super) struct Buffers {
	address: usize,
	file: std::fs::File,
	len: usize,
	payload: usize,
	stride: usize,
}

impl Handoff {
	pub(super) fn new(
		connection_id: u64,
		fd: Arc<OwnedFd>,
		config: ring::RingConfig,
		restore: Option<(usize, OwnedFd, Vec<u64>)>,
	) -> Result<Self> {
		let payload = config.limits.payload_size;
		let stride = (payload + size_of::<sys::fuse_uring_req_header>()).next_multiple_of(8);
		let len = stride
			.checked_mul(config.queue_count)
			.ok_or_else(|| Error::other("the buffer size overflowed"))?;
		let (file, addr, flags, resume) = if let Some((addr, fd, requests)) = restore {
			let file = std::fs::File::from(fd);
			if file.metadata()?.len() != len as u64 || requests.len() != config.queue_count {
				return Err(Error::other("the FUSE queue layout changed"));
			}
			(file, addr, libc::MAP_FIXED_NOREPLACE, Some(requests))
		} else {
			let fd = rustix::fs::memfd_create(
				c"tangram-fuse",
				rustix::fs::MemfdFlags::CLOEXEC | rustix::fs::MemfdFlags::ALLOW_SEALING,
			)?;
			let file = std::fs::File::from(fd);
			file.set_len(len as u64)?;
			rustix::fs::fcntl_add_seals(
				&file,
				rustix::fs::SealFlags::SHRINK
					| rustix::fs::SealFlags::GROW
					| rustix::fs::SealFlags::SEAL,
			)?;
			(file, 0, 0, None)
		};
		// SAFETY: The sealed file has the checked length and MAP_FIXED_NOREPLACE never overwrites another mapping.
		let ptr = unsafe {
			libc::mmap(
				addr as *mut _,
				len,
				libc::PROT_READ | libc::PROT_WRITE,
				libc::MAP_SHARED | flags,
				file.as_raw_fd(),
				0,
			)
		};
		if ptr == libc::MAP_FAILED {
			return Err(Error::last_os_error());
		}
		let buffers = Arc::new(Buffers {
			address: ptr as usize,
			file,
			len,
			payload,
			stride,
		});
		if addr != 0 && buffers.address != addr {
			return Err(Error::other("could not restore the FUSE buffer address"));
		}
		Ok(Self {
			buffers,
			connection_id,
			control_stop: rustix::event::eventfd(0, EventfdFlags::CLOEXEC)?,
			disabled: AtomicBool::new(false),
			fd,
			parked: tokio::sync::watch::channel(None).0,
			prefix: std::sync::OnceLock::new(),
			resume,
			stopped: AtomicBool::new(false),
		})
	}
}

impl Buffers {
	pub(super) fn slot(&self, qid: u16) -> (*mut sys::fuse_uring_req_header, *mut [u8]) {
		let offset = usize::from(qid) * self.stride;
		assert!(offset + self.stride <= self.len);
		let header = (self.address + offset) as *mut sys::fuse_uring_req_header;
		let payload =
			std::ptr::slice_from_raw_parts_mut(header.wrapping_add(1).cast(), self.payload);
		(header, payload)
	}
}

impl Drop for Buffers {
	fn drop(&mut self) {
		// SAFETY: The last reference owns the entire mapping and the worker has dropped its ring.
		unsafe {
			libc::munmap(self.address as *mut _, self.len);
		}
	}
}

impl<P: Provider + Send + Sync + 'static> Server<P> {
	#[must_use]
	pub fn can_detach(&self) -> bool {
		self.handoff
			.as_ref()
			.is_some_and(|handoff| !handoff.disabled.load(Ordering::Acquire))
	}

	pub fn prepare_detach(&self, prefix: String) -> Result<usize> {
		let handoff = self
			.handoff
			.as_ref()
			.ok_or_else(|| Error::other("the mount cannot detach"))?;
		handoff
			.prefix
			.set(prefix)
			.map_err(|_| Error::other("the mount is already detaching"))?;
		Ok(handoff.buffers.len / handoff.buffers.stride)
	}

	pub async fn detach(&self) -> Result<(Detached, Vec<OwnedFd>)> {
		let handoff = self
			.handoff
			.as_ref()
			.ok_or_else(|| Error::other("the mount cannot detach"))?;
		let mut receiver = handoff.parked.subscribe();
		let requests = tokio::time::timeout(
			self.options.mount_ready_timeout,
			receiver.wait_for(Option::is_some),
		)
		.await
		.map_err(|_| Error::other("timed out parking the FUSE queues"))?
		.map_err(Error::other)?
		.clone()
		.unwrap();
		let files = vec![
			handoff.fd.try_clone()?,
			handoff.buffers.file.try_clone()?.into(),
		];
		handoff.stopped.store(true, Ordering::Release);
		session::signal_eventfd(&handoff.control_stop)?;
		self.stop();
		self.wait().await;
		let detached = Detached {
			address: handoff.buffers.address,
			backings: std::mem::take(&mut *self.passthrough_backings.lock().unwrap()),
			connection_id: handoff.connection_id,
			features: Features {
				no_opendir_support: self.no_opendir_support,
				over_io_uring: true,
				passthrough: self.passthrough_enabled,
			},
			owner: self.owner.unwrap(),
			payload: handoff.buffers.payload,
			requests,
		};
		Ok((detached, files))
	}
}
