use {
	super::{Batch, RequestTracker, ResponseSender},
	crate::{Index, Request, request::Priority},
	std::{
		collections::VecDeque,
		sync::{Arc, Mutex},
	},
};

#[cfg(test)]
mod tests;

/// The lanes of a writer. Each lane runs its transactions one after another, and the lanes run concurrently. Writes that have an affinity always go to the lane that the affinity's stable hash chooses, so that writes with the same affinity run in one transaction or in transactions that do not overlap.
pub(super) struct Lanes {
	/// The number of operations in a batch of requests other than writes.
	batch_size: usize,

	entries: Vec<Lane>,

	/// The number of operations that wait in the lanes.
	pending: usize,

	/// The number of writes in a batch.
	write_batch_size: usize,
}

struct Lane {
	busy: bool,

	/// The number of operations that wait in this lane.
	pending: usize,

	/// The parts that wait in this lane, in high, medium, and low priority order.
	queues: [VecDeque<Part>; 3],
}

/// A part of a request that a lane runs, which answers the request through its tracker once every part of the request is done.
struct Part {
	request: Request,
	tracker: Arc<Mutex<RequestTracker>>,
}

impl Lanes {
	pub(super) fn new(count: usize, batch_size: usize, write_batch_size: usize) -> Self {
		let entries = Vec::from_fn(count.max(1), |_| Lane {
			busy: false,
			pending: 0,
			queues: [VecDeque::new(), VecDeque::new(), VecDeque::new()],
		});
		Self {
			batch_size: batch_size.max(1),
			entries,
			pending: 0,
			write_batch_size: write_batch_size.max(1),
		}
	}

	/// Get the number of operations that wait in the lanes.
	pub(super) fn pending(&self) -> usize {
		self.pending
	}

	/// Add a request to the lanes. A call's writes that have an affinity go to their affinity's lane along with the call's writes that have none, and the writes of a call without an affinity are spread across the least loaded lanes in chunks of a batch. Any other request goes whole to the least loaded lane.
	pub(super) fn dispatch(&mut self, request: Request, sender: ResponseSender) {
		let priority = request.priority();
		let tracker = Arc::new(Mutex::new(RequestTracker {
			remaining: 0,
			response: Ok(Index::create_initial_response(&request)),
			sender: Some(sender),
		}));
		let parts = match request {
			Request::Write(arg) => self.write_parts(arg),
			request => vec![(self.least_loaded(), request)],
		};
		tracker.lock().unwrap().remaining = parts.len();
		for (lane, request) in parts {
			let count = operation_count(&request);
			let part = Part {
				request,
				tracker: tracker.clone(),
			};
			let lane = &mut self.entries[lane];
			lane.queues[priority_index(priority)].push_back(part);
			lane.pending += count;
			self.pending += count;
		}
	}

	/// Take a batch for each idle lane that has parts waiting, and mark the lane busy until its batch completes.
	pub(super) fn next(&mut self) -> Vec<(usize, Batch)> {
		let mut batches = Vec::new();
		for index in 0..self.entries.len() {
			if self.entries[index].busy {
				continue;
			}
			let Some((batch, count)) = self.take_batch(index) else {
				continue;
			};
			let lane = &mut self.entries[index];
			lane.busy = true;
			lane.pending -= count;
			self.pending -= count;
			batches.push((index, batch));
		}
		batches
	}

	/// Mark a lane idle once its batch completes.
	pub(super) fn complete(&mut self, lane: usize) {
		self.entries[lane].busy = false;
	}

	/// Get the lane of an affinity.
	pub(super) fn lane(&self, affinity: &tangram_index::Affinity) -> usize {
		let count = u64::try_from(self.entries.len()).unwrap();
		usize::try_from(affinity.stable_hash() % count).unwrap()
	}

	fn write_parts(&mut self, arg: tangram_index::write::Arg) -> Vec<(usize, Request)> {
		// Send writes that include a conditional put whole to their first affinity's lane, because they apply whole or not at all, and writes that return an output, so that the outputs stay in the order of the writes.
		let first = arg.writes.iter().find_map(tangram_index::Write::affinity);
		if tangram_index::write::conditional_sandbox_puts(&arg.writes)
			.next()
			.is_some()
			|| arg.writes.iter().any(tangram_index::Write::has_output)
		{
			let lane = first.map_or_else(|| self.least_loaded(), |first| self.lane(&first));
			return vec![(lane, Request::Write(arg))];
		}

		// Send the writes that have an affinity to their affinities' lanes, and the writes without an affinity with the writes of the first affinity, so that a call's writes of one affinity stay whole.
		if let Some(first) = first {
			let first = self.lane(&first);
			let mut parts = Vec::<(usize, Vec<tangram_index::Write>)>::new();
			for write in arg.writes {
				let lane = write
					.affinity()
					.map_or(first, |affinity| self.lane(&affinity));
				match parts.iter_mut().find(|(index, _)| *index == lane) {
					Some((_, writes)) => writes.push(write),
					None => parts.push((lane, vec![write])),
				}
			}
			return parts
				.into_iter()
				.map(|(lane, writes)| (lane, Request::Write(tangram_index::write::Arg { writes })))
				.collect();
		}

		// Spread writes without an affinity across the least loaded lanes in chunks of a batch.
		let mut parts = Vec::new();
		let mut writes = arg.writes.into_iter().peekable();
		while writes.peek().is_some() {
			let chunk = writes
				.by_ref()
				.take(self.write_batch_size)
				.collect::<Vec<_>>();
			let lane = self.least_loaded_with(&parts);
			parts.push((lane, chunk));
		}
		if parts.is_empty() {
			parts.push((self.least_loaded(), Vec::new()));
		}
		parts
			.into_iter()
			.map(|(lane, writes)| (lane, Request::Write(tangram_index::write::Arg { writes })))
			.collect()
	}

	fn least_loaded(&self) -> usize {
		self.least_loaded_with(&[])
	}

	/// Get the lane with the fewest operations waiting, counting the chunks that a dispatch is about to add, and the lowest index among equals.
	fn least_loaded_with(&self, parts: &[(usize, Vec<tangram_index::Write>)]) -> usize {
		(0..self.entries.len())
			.min_by_key(|index| {
				let adding = parts
					.iter()
					.filter(|(lane, _)| lane == index)
					.map(|(_, writes)| writes.len())
					.sum::<usize>();
				(
					self.entries[*index].pending + adding,
					usize::from(self.entries[*index].busy),
				)
			})
			.unwrap()
	}

	/// Take a lane's next batch from its highest priority parts, and return it with the number of operations that it takes from the lane.
	fn take_batch(&mut self, index: usize) -> Option<(Batch, usize)> {
		let write_batch_size = self.write_batch_size;
		let batch_size = self.batch_size;
		let lane = &mut self.entries[index];
		let queue = lane.queues.iter_mut().find(|queue| !queue.is_empty())?;
		let mut batch = Batch {
			requests: Vec::new(),
			trackers: Vec::new(),
		};
		let mut count = 0;

		// Run an update or a clean in a transaction of its own, because they read the update queues, and reading a queue range fails after another request in the transaction enqueues an update.
		if matches!(
			queue.front().unwrap().request,
			Request::Clean(_) | Request::Update(_)
		) {
			let part = queue.pop_front().unwrap();
			count += operation_count(&part.request);
			batch.requests.push(part.request);
			batch.trackers.push(part.tracker);
			return Some((batch, count));
		}

		// Add whole parts while they fit, and split a part that does not fit in an empty batch, unless it may not be split, which the batch then takes whole.
		while let Some(part) = queue.front() {
			if matches!(part.request, Request::Clean(_) | Request::Update(_)) {
				break;
			}
			let limit = if matches!(part.request, Request::Write(_)) {
				write_batch_size
			} else {
				batch_size
			};
			let size = operation_count(&part.request);
			let space = limit.saturating_sub(count);
			if size <= space || (batch.requests.is_empty() && !part.request.splittable()) {
				let part = queue.pop_front().unwrap();
				count += size;
				batch.requests.push(part.request);
				batch.trackers.push(part.tracker);
				continue;
			}
			if !batch.requests.is_empty() {
				break;
			}
			let part = queue.pop_front().unwrap();
			let (mut operations, kind) = Index::request_into_operations(part.request);
			let rest = operations.split_off(space.max(1));
			count += operations.len();
			batch
				.requests
				.push(Index::request_from_operations(operations, &kind));
			batch.trackers.push(part.tracker.clone());
			part.tracker.lock().unwrap().remaining += 1;
			let rest = Part {
				request: Index::request_from_operations(rest, &kind),
				tracker: part.tracker,
			};
			queue.push_front(rest);
			break;
		}

		Some((batch, count))
	}
}

/// Get the number of operations of a request, which is the number of writes of a write request or the batch size of a clean, and one for any other request.
fn operation_count(request: &Request) -> usize {
	match request {
		Request::Clean(clean) => clean.batch_size,
		Request::Write(arg) => arg.writes.len(),
		_ => 1,
	}
}

fn priority_index(priority: Priority) -> usize {
	match priority {
		Priority::High => 0,
		Priority::Low => 2,
		Priority::Medium => 1,
	}
}
