use {
	futures::{Stream, StreamExt, stream},
	num::ToPrimitive as _,
	std::{ops::ControlFlow, time::Duration},
};

#[derive(Clone, Debug)]
pub struct Options {
	pub backoff: Duration,
	pub jitter: Duration,
	pub max_delay: Duration,
	pub max_retries: u64,
}

pub struct Retries {
	attempt: u64,
	options: Options,
}

pub async fn retry<F, Fut, T, E>(options: &Options, mut f: F) -> Result<T, E>
where
	F: FnMut() -> Fut,
	Fut: Future<Output = Result<ControlFlow<T, E>, E>>,
{
	let mut retries = Retries::new(options.clone());
	loop {
		match f().await? {
			ControlFlow::Break(value) => return Ok(value),
			ControlFlow::Continue(error) => retries.wait(error).await?,
		}
	}
}

/// Get the output of an attempt that is not retried, failing with the error of an attempt that would be retried.
pub fn once<T, E>(result: Result<ControlFlow<T, E>, E>) -> Result<T, E> {
	match result? {
		ControlFlow::Break(value) => Ok(value),
		ControlFlow::Continue(error) => Err(error),
	}
}

pub fn stream(options: Options) -> impl Stream<Item = ()> {
	let max_retries = options.max_retries.to_usize().unwrap();
	stream::unfold(
		(options, 0u64, true),
		|(options, attempt, first)| async move {
			if first {
				return Some(((), (options, attempt, false)));
			}
			let attempt = attempt.saturating_add(1);
			let delay = delay_for_attempt(attempt, &options);
			tokio::time::sleep(delay).await;
			Some(((), (options, attempt, false)))
		},
	)
	.take(max_retries.saturating_add(1))
}

#[must_use]
pub fn delay_for_attempt(attempt: u64, options: &Options) -> Duration {
	let jitter = Duration::from_millis(rand::random_range(
		0..=options.jitter.as_millis().to_u64().unwrap(),
	));
	let multiplier = 1u32
		.checked_shl(attempt.min(31).to_u32().unwrap())
		.unwrap_or(u32::MAX);
	(options.backoff * multiplier + jitter).min(options.max_delay)
}

impl Retries {
	#[must_use]
	pub fn new(options: Options) -> Self {
		Self {
			attempt: 0,
			options,
		}
	}

	/// Back off before the next attempt or return the last failure when the retries are exhausted.
	pub async fn wait<E>(&mut self, error: E) -> Result<(), E> {
		if self.attempt >= self.options.max_retries {
			return Err(error);
		}
		self.attempt += 1;
		let delay = delay_for_attempt(self.attempt, &self.options);
		tokio::time::sleep(delay).await;
		Ok(())
	}

	pub fn reset(&mut self) {
		self.attempt = 0;
	}
}

impl Default for Options {
	fn default() -> Self {
		Self {
			backoff: Duration::from_millis(10),
			jitter: Duration::from_millis(10),
			max_delay: Duration::from_secs(1),
			max_retries: 3,
		}
	}
}
