use {
	std::{fs::TryLockError, io::Read as _, ops::ControlFlow, path::Path, time::Duration},
	tangram_futures::retry::{self, retry},
};

/// The state of the lock on a file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum State {
	/// A process holds the exclusive lock on the file, which has these contents.
	Held(Vec<u8>),

	/// No process holds the exclusive lock on the file.
	Released,
}

/// Get the options with which to retry while another process holds a lock, which wait for about one and a half seconds.
#[must_use]
pub fn retry_options() -> retry::Options {
	retry::Options {
		backoff: Duration::from_millis(10),
		jitter: Duration::from_millis(10),
		max_delay: Duration::from_millis(100),
		max_retries: 17,
	}
}

/// Take the exclusive lock on the file at the path, creating the file and its directory if they do not exist. Wait briefly if another process holds the lock, and then fail with `WouldBlock`. The lock is released when the file is closed.
pub async fn acquire(path: &Path) -> std::io::Result<std::fs::File> {
	retry(&retry_options(), || std::future::ready(try_acquire(path))).await
}

/// Check whether a process holds the exclusive lock on the file at the path, by trying to take a shared lock and releasing it at once, so that concurrent checks do not affect each other.
pub fn check(path: &Path) -> std::io::Result<State> {
	loop {
		let mut file = std::fs::File::open(path)?;
		match file.try_lock_shared() {
			Ok(()) => {
				// Check again if the file was replaced, because its holder may have locked the new file.
				if is_current(&file, path)? {
					return Ok(State::Released);
				}
			},
			Err(TryLockError::Error(error)) => {
				return Err(error);
			},
			Err(TryLockError::WouldBlock) => {
				let mut bytes = Vec::new();
				file.read_to_end(&mut bytes)?;
				return Ok(State::Held(bytes));
			},
		}
	}
}

fn try_acquire(path: &Path) -> std::io::Result<ControlFlow<std::fs::File, std::io::Error>> {
	// Open the file, and try again if the previous holder removed the directory in between.
	if let Some(parent) = path.parent() {
		std::fs::create_dir_all(parent)?;
	}
	let result = std::fs::OpenOptions::new()
		.create(true)
		.read(true)
		.truncate(false)
		.write(true)
		.open(path);
	let file = match result {
		Ok(file) => file,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			return Ok(ControlFlow::Continue(error));
		},
		Err(error) => {
			return Err(error);
		},
	};

	// Try to take the lock.
	match file.try_lock() {
		Ok(()) => (),
		Err(TryLockError::Error(error)) => {
			return Err(error);
		},
		Err(TryLockError::WouldBlock) => {
			let error = std::io::ErrorKind::WouldBlock.into();
			return Ok(ControlFlow::Continue(error));
		},
	}

	// Try again if the previous holder removed the file, because other processes would lock a new file at the path.
	if !is_current(&file, path)? {
		let error = std::io::ErrorKind::WouldBlock.into();
		return Ok(ControlFlow::Continue(error));
	}

	Ok(ControlFlow::Break(file))
}

/// Check whether the path still names the open file.
fn is_current(file: &std::fs::File, path: &Path) -> std::io::Result<bool> {
	use std::os::unix::fs::MetadataExt as _;
	let current = match std::fs::metadata(path) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
			return Ok(false);
		},
		Err(error) => {
			return Err(error);
		},
	};
	let metadata = file.metadata()?;
	let equal = metadata.dev() == current.dev() && metadata.ino() == current.ino();
	Ok(equal)
}

#[cfg(test)]
mod tests {
	use {super::*, crate::fs::Temp, std::io::Write as _};

	// A lock that is held for an instant, as a check does, delays another process that takes the lock and does not make it fail.
	#[tokio::test(start_paused = true)]
	async fn acquire_waits_for_a_check() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let path = temp.path().join("lock");
		let shared = std::fs::File::create(&path).unwrap();
		shared.try_lock_shared().unwrap();
		let mut acquire = std::pin::pin!(acquire(&path));
		assert!(futures::poll!(&mut acquire).is_pending());
		drop(shared);
		let file = acquire.await.unwrap();
		assert_eq!(check(&path).unwrap(), State::Held(Vec::new()));
		drop(file);
		assert_eq!(check(&path).unwrap(), State::Released);
	}

	// Taking a lock that another process keeps fails, and leaves the contents of the file alone.
	#[tokio::test(start_paused = true)]
	async fn acquire_fails_while_held() {
		let temp = Temp::new().unwrap();
		let path = temp.path().join("directory/lock");
		let mut file = acquire(&path).await.unwrap();
		file.write_all(b"contents").unwrap();
		let error = acquire(&path).await.unwrap_err();
		assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
		assert_eq!(check(&path).unwrap(), State::Held(b"contents".to_vec()));
	}

	// A process that waits while the holder removes the directory takes the lock on a new file.
	#[tokio::test(start_paused = true)]
	async fn acquire_after_removal() {
		let temp = Temp::new().unwrap();
		let path = temp.path().join("directory/lock");
		let removed = acquire(&path).await.unwrap();
		let mut waiting = std::pin::pin!(acquire(&path));
		assert!(futures::poll!(&mut waiting).is_pending());
		std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
		drop(removed);
		let file = waiting.await.unwrap();
		assert!(is_current(&file, &path).unwrap());
	}

	// A lock on a file that was removed does not count as the lock on the path.
	#[tokio::test]
	async fn removed_file_is_not_current() {
		let temp = Temp::new().unwrap();
		std::fs::create_dir(temp.path()).unwrap();
		let path = temp.path().join("lock");
		let removed = std::fs::File::create(&path).unwrap();
		assert!(is_current(&removed, &path).unwrap());
		std::fs::remove_file(&path).unwrap();
		assert!(!is_current(&removed, &path).unwrap());
		std::fs::File::create(&path).unwrap();
		assert!(!is_current(&removed, &path).unwrap());
	}

	// Checking a file that does not exist fails with `NotFound`.
	#[test]
	fn check_missing() {
		let temp = Temp::new().unwrap();
		let error = check(&temp.path().join("lock")).unwrap_err();
		assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
	}
}
