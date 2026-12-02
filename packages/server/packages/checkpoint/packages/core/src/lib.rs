use {
	std::{collections::BTreeMap, ops::Bound, sync::Mutex},
	tangram_client::prelude::*,
};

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
	next_hit: u64,
	panic: bool,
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

	pub fn enable(&self, checkpoint: &str, arg: tg::checkpoint::enable::Arg) -> u64 {
		let mut checkpoints = self.checkpoints.lock().unwrap();
		let checkpoint = checkpoints.entry(checkpoint.to_owned()).or_default();
		let watch = checkpoint.next_watch;
		checkpoint.next_watch += 1;
		let (sender, _) = tokio::sync::watch::channel(0);
		let entry = Watch {
			hits: BTreeMap::new(),
			next_hit: 0,
			panic: arg.panic,
			params: arg.params,
			sender,
		};
		checkpoint.watches.insert(watch, entry);
		watch
	}

	pub async fn wait(
		&self,
		checkpoint: &str,
		watch: u64,
		after: Option<u64>,
	) -> tg::Result<Option<tg::checkpoint::wait::Output>> {
		let start = after.map_or(Bound::Unbounded, Bound::Excluded);
		loop {
			let mut receiver = {
				let checkpoints = self.checkpoints.lock().unwrap();
				let Some(watch) = checkpoints
					.get(checkpoint)
					.and_then(|checkpoint| checkpoint.watches.get(&watch))
				else {
					return Ok(None);
				};
				if watch.panic {
					return Err(tg::error!("the checkpoint watch does not hold hits"));
				}
				if let Some((&hit, entry)) = watch.hits.range((start, Bound::Unbounded)).next() {
					let output = tg::checkpoint::wait::Output {
						hit,
						params: entry.params.clone(),
					};
					return Ok(Some(output));
				}
				watch.sender.subscribe()
			};
			if receiver.changed().await.is_err() {
				return Ok(None);
			}
		}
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

	pub fn disable(&self, checkpoint: &str, watch: u64) -> bool {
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
			if checkpoint
				.watches
				.values()
				.any(|watch| watch.panic && params_match(&watch.params, &params))
			{
				drop(checkpoints);
				panic!("checkpoint panic");
			}
			let mut receivers = Vec::new();
			for watch in checkpoint.watches.values_mut() {
				if !params_match(&watch.params, &params) {
					continue;
				}
				let hit = watch.next_hit;
				watch.next_hit += 1;
				let (sender, receiver) = tokio::sync::oneshot::channel();
				let entry = Hit {
					params: params.clone(),
					sender,
				};
				watch.hits.insert(hit, entry);
				watch.sender.send_replace(watch.next_hit);
				receivers.push(receiver);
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
