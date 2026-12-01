use {
	std::{collections::VecDeque, sync::Arc, time::Duration},
	tangram_futures::task::Shared,
	tokio::{
		io::{AsyncReadExt as _, AsyncWriteExt as _},
		time::Instant,
	},
};

/// The number of trailing bytes of the sandbox process's stderr to retain.
const CAPACITY: usize = 4096;

/// Bound the wait for EOF when a descendant holds the stderr pipe open after the launcher exits.
const DRAIN_TIMEOUT: Duration = Duration::from_millis(250);

pub(crate) struct Stderr {
	tail: Arc<std::sync::Mutex<VecDeque<u8>>>,
	task: Shared<()>,
}

impl Stderr {
	/// Forward the sandbox process's stderr to the server's stderr, retaining its tail.
	pub(crate) fn new(mut stderr: tokio::process::ChildStderr) -> Self {
		let tail = Arc::new(std::sync::Mutex::new(VecDeque::with_capacity(CAPACITY)));
		let task = Shared::spawn({
			let tail = tail.clone();
			|_| async move {
				let mut buffer = vec![0; CAPACITY];
				let mut output = tokio::io::stderr();
				while let Ok(n) = stderr.read(&mut buffer).await
					&& n > 0
				{
					let bytes = &buffer[..n];
					{
						let mut tail = tail.lock().unwrap();
						tail.extend(bytes);
						let excess = tail.len().saturating_sub(CAPACITY);
						tail.drain(..excess);
					}
					output.write_all(bytes).await.ok();
				}
			}
		});
		Self { tail, task }
	}

	/// Give the reader time to drain the pipe after the process exits and return the available tail.
	pub(crate) async fn tail(&self, deadline: Option<Instant>) -> String {
		let drain_deadline = Instant::now() + DRAIN_TIMEOUT;
		let deadline = deadline.map_or(drain_deadline, |deadline| deadline.min(drain_deadline));
		tokio::time::timeout_at(deadline, self.task.wait())
			.await
			.ok();
		let tail = self.tail.lock().unwrap();
		let (front, back) = tail.as_slices();
		let bytes = [front, back].concat();
		String::from_utf8_lossy(&bytes).trim().to_owned()
	}
}

#[cfg(test)]
mod tests {
	use std::{io::Write as _, os::fd::OwnedFd};

	#[tokio::test]
	async fn tail_returns_while_another_writer_holds_the_pipe_open() {
		let (reader, mut writer) = std::io::pipe().unwrap();
		let reader = std::process::ChildStderr::from(OwnedFd::from(reader));
		let reader = tokio::process::ChildStderr::from_std(reader).unwrap();
		let stderr = super::Stderr::new(reader);
		writer.write_all(b"the launcher failed\n").unwrap();
		assert_eq!(stderr.tail(None).await, "the launcher failed");
	}
}
