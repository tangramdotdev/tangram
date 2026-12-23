use {
	std::{collections::BTreeMap, ops::Bound, sync::Mutex},
	tangram_client::prelude::*,
};

#[cfg(test)]
mod tests;

pub struct State {
	checkpoints: Mutex<BTreeMap<String, Checkpoint>>,
}

#[derive(Default)]
struct Checkpoint {
	aborts: Vec<tg::checkpoint::Params>,
	next_watch: u64,
	watches: BTreeMap<u64, Watch>,
}

struct Watch {
	hits: BTreeMap<u64, Hit>,
	mode: tg::checkpoint::watch::Mode,
	next_hit: u64,
	params: tg::checkpoint::Params,
	sender: tokio::sync::watch::Sender<u64>,
}

struct Hit {
	params: tg::checkpoint::Params,
	sender: tokio::sync::oneshot::Sender<()>,
}

impl State {
	#[must_use]
	pub fn new() -> Self {
		Self {
			checkpoints: Mutex::new(BTreeMap::new()),
		}
	}

	pub fn watch(&self, checkpoint: &str, arg: tg::checkpoint::watch::Arg) -> u64 {
		let mut checkpoints = self.checkpoints.lock().unwrap();
		let checkpoint = checkpoints.entry(checkpoint.to_owned()).or_default();
		let watch = checkpoint.next_watch;
		checkpoint.next_watch += 1;
		let (sender, _) = tokio::sync::watch::channel(0);
		let entry = Watch {
			hits: BTreeMap::new(),
			mode: arg.mode,
			next_hit: 0,
			params: arg.params,
			sender,
		};
		checkpoint.watches.insert(watch, entry);
		watch
	}

	/// Wait for the oldest paused hit of a pausing watch, or until a counting watch has seen enough matching hits.
	pub async fn wait(
		&self,
		checkpoint: &str,
		watch: u64,
		arg: tg::checkpoint::wait::Arg,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		let start = arg.after.map_or(Bound::Unbounded, Bound::Excluded);
		loop {
			let mut receiver = {
				let checkpoints = self.checkpoints.lock().unwrap();
				let Some(watch) = checkpoints
					.get(checkpoint)
					.and_then(|checkpoint| checkpoint.watches.get(&watch))
				else {
					return Ok(None);
				};
				match watch.mode {
					tg::checkpoint::watch::Mode::Count => {
						if arg.after.is_some() {
							return Err(tg::error!(
								"the checkpoint watch counts hits and does not pause them"
							));
						}
						let count = arg.count.unwrap_or(1);
						if watch.next_hit >= count {
							let output = tg::checkpoint::count::Output {
								count: watch.next_hit,
							};
							let output = tg::checkpoint::wait::Output::Count(output);
							return Ok(Some(output));
						}
					},
					tg::checkpoint::watch::Mode::Panic => {
						return Err(tg::error!("the checkpoint watch does not pause hits"));
					},
					tg::checkpoint::watch::Mode::Pause => {
						if arg.count.is_some() {
							return Err(tg::error!(
								"the checkpoint watch pauses hits and does not count them"
							));
						}
						if let Some((&hit, entry)) =
							watch.hits.range((start, Bound::Unbounded)).next()
						{
							let output = tg::checkpoint::wait::Hit {
								hit,
								params: entry.params.clone(),
							};
							let output = tg::checkpoint::wait::Output::Hit(output);
							return Ok(Some(output));
						}
					},
				}
				watch.sender.subscribe()
			};
			if receiver.changed().await.is_err() {
				return Ok(None);
			}
		}
	}

	/// Get the number of matching hits that a watch has seen.
	pub fn count(&self, checkpoint: &str, watch: u64) -> Option<u64> {
		let checkpoints = self.checkpoints.lock().unwrap();
		checkpoints
			.get(checkpoint)
			.and_then(|checkpoint| checkpoint.watches.get(&watch))
			.map(|watch| watch.next_hit)
	}

	pub fn continue_hit(&self, checkpoint: &str, watch: u64, hit: u64) -> bool {
		let mut checkpoints = self.checkpoints.lock().unwrap();
		let Some(watch) = checkpoints
			.get_mut(checkpoint)
			.and_then(|checkpoint| checkpoint.watches.get_mut(&watch))
		else {
			return false;
		};
		if let Some(entry) = watch.hits.remove(&hit) {
			entry.sender.send(()).ok();
		}
		hit < watch.next_hit
	}

	pub fn clear(&self) {
		self.checkpoints.lock().unwrap().clear();
	}

	pub fn unwatch(&self, checkpoint: &str, watch: u64) -> bool {
		let mut checkpoints = self.checkpoints.lock().unwrap();
		checkpoints
			.get_mut(checkpoint)
			.and_then(|checkpoint| checkpoint.watches.remove(&watch))
			.is_some()
	}

	pub fn abort(&self, checkpoint: &str, params: tg::checkpoint::Params) {
		let mut checkpoints = self.checkpoints.lock().unwrap();
		let checkpoint = checkpoints.entry(checkpoint.to_owned()).or_default();
		checkpoint.aborts.push(params);
	}

	pub async fn hit(&self, checkpoint: &str, params: tg::checkpoint::Params) {
		let receivers = {
			let mut checkpoints = self.checkpoints.lock().unwrap();
			let Some(checkpoint) = checkpoints.get_mut(checkpoint) else {
				return;
			};
			if checkpoint
				.aborts
				.iter()
				.any(|expected| params_match(expected, &params))
			{
				std::process::abort();
			}
			let panic = checkpoint.watches.values().any(|watch| {
				watch.mode == tg::checkpoint::watch::Mode::Panic
					&& params_match(&watch.params, &params)
			});
			let mut receivers = Vec::new();
			for watch in checkpoint.watches.values_mut() {
				// Skip a watch that does not match, and a pausing watch when the hit panics.
				let pause = watch.mode == tg::checkpoint::watch::Mode::Pause;
				if !params_match(&watch.params, &params) || (panic && pause) {
					continue;
				}

				// Count the hit.
				let hit = watch.next_hit;
				watch.next_hit += 1;
				watch.sender.send_replace(watch.next_hit);

				// Pause the hit if the watch pauses hits.
				if !pause {
					continue;
				}
				let (sender, receiver) = tokio::sync::oneshot::channel();
				let entry = Hit {
					params: params.clone(),
					sender,
				};
				watch.hits.insert(hit, entry);
				receivers.push(receiver);
			}
			if panic {
				drop(checkpoints);
				panic!("checkpoint panic");
			}
			receivers
		};
		for receiver in receivers {
			receiver.await.ok();
		}
	}
}

impl Default for State {
	fn default() -> Self {
		Self::new()
	}
}

fn params_match(expected: &tg::checkpoint::Params, actual: &tg::checkpoint::Params) -> bool {
	expected
		.iter()
		.all(|(key, expected)| actual.get(key) == Some(expected))
}
