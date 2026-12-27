use super::*;

// Keep the registered buffers away from the randomized LMDB mappings on the next runner.
// Use the lower range on machines with fewer virtual address bits.
pub const BUFFER_RANGES: [std::ops::Range<usize>; 2] = [
	(65_usize << 40)..(73_usize << 40),
	(128_usize << 30)..(192_usize << 30),
];

#[derive(deser::Deserialize, deser::Serialize)]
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
		let (file, address, resume) = if let Some((addr, fd, requests)) = restore {
			let file = std::fs::File::from(fd);
			if file.metadata()?.len() != len as u64 || requests.len() != config.queue_count {
				return Err(Error::other("the FUSE queue layout changed"));
			}
			(file, Some(addr), Some(requests))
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
			(file, None, None)
		};
		let address = match address {
			None => Buffers::allocate(&file, len, connection_id)?,
			Some(address) => Buffers::map(&file, len, address)?,
		};
		let buffers = Arc::new(Buffers {
			address,
			file,
			len,
			payload,
			stride,
		});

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
	fn allocate(file: &std::fs::File, len: usize, connection_id: u64) -> Result<usize> {
		// Leave room for the default payload budget and queue headers without mapping unused pages.
		let stride = len
			.max(512 << 20)
			.checked_next_power_of_two()
			.ok_or_else(|| Error::other("the buffer size overflowed"))?;
		let mut last_error = None;
		for range in BUFFER_RANGES {
			let slots = range.len() / stride;
			if slots == 0 {
				continue;
			}

			// Start each connection in its own slot so concurrent starts and restores need not run in order.
			let first = usize::try_from(connection_id % slots as u64).unwrap();
			for offset in 0..slots {
				let address = range.start + (first + offset) % slots * stride;
				match Self::map(file, len, address) {
					Err(error) if error.raw_os_error() == Some(libc::EEXIST) => {
						last_error = Some(error);
					},
					Err(error) if error.raw_os_error() == Some(libc::ENOMEM) => {
						last_error = Some(error);
						break;
					},
					result => return result,
				}
			}
		}

		Err(last_error
			.unwrap_or_else(|| Error::other("the FUSE buffers exceed the address ranges")))
	}

	fn map(file: &std::fs::File, len: usize, address: usize) -> Result<usize> {
		// SAFETY: The sealed file has the checked length and MAP_FIXED_NOREPLACE never overwrites another mapping.
		let ptr = unsafe {
			libc::mmap(
				address as *mut _,
				len,
				libc::PROT_READ | libc::PROT_WRITE,
				libc::MAP_SHARED | libc::MAP_FIXED_NOREPLACE,
				file.as_raw_fd(),
				0,
			)
		};
		if ptr == libc::MAP_FAILED {
			return Err(Error::last_os_error());
		}
		if ptr as usize != address {
			// SAFETY: We own the mapping returned by a kernel that ignored MAP_FIXED_NOREPLACE.
			unsafe {
				libc::munmap(ptr, len);
			}
			return Err(Error::other(
				"could not map the FUSE buffers at the requested address",
			));
		}

		Ok(address)
	}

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

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn restore_requires_the_original_slot() {
		let len = rustix::param::page_size();
		let config = ring::RingConfig {
			limits: RequestLimits {
				max_pages: 1,
				max_write: len.try_into().unwrap(),
				payload_size: len,
				request_buffer_size: len,
			},
			queue_count: 1,
			slots_per_queue: 1,
			worker_count: 1,
		};
		let fd = Arc::new(rustix::event::eventfd(0, EventfdFlags::CLOEXEC).unwrap());
		let first = Handoff::new(1, fd.clone(), config, None).unwrap();
		let address = first.buffers.address;
		assert!(BUFFER_RANGES.iter().any(|range| range.contains(&address)));
		let file = first.buffers.file.try_clone().unwrap();

		// A new mount can skip an occupied slot, but a restore must never replace it or move.
		let second = Handoff::new(1, fd.clone(), config, None).unwrap();
		assert_ne!(address, second.buffers.address);
		let saved = (address, file.try_clone().unwrap().into(), vec![1]);
		let error = Handoff::new(1, fd.clone(), config, Some(saved))
			.err()
			.unwrap();
		assert_eq!(error.raw_os_error(), Some(libc::EEXIST));

		// Reclaim the exact address once the old runner releases its mapping.
		drop(first);
		let saved = (address, file.into(), vec![1]);
		let restored = Handoff::new(1, fd, config, Some(saved)).unwrap();
		assert_eq!(restored.buffers.address, address);
	}
}
