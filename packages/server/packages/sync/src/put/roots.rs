use {
	super::State,
	crate::Key,
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_server_core::sync::Submission,
};

/// The maximum number of requests that wait at once for their nodes to be included.
const MAX_DEFERRED_REQUESTS: usize = 65_536;

#[derive(Default)]
pub(super) struct Roots {
	completions: BTreeMap<u64, Completion>,
	deferred: BTreeMap<tg::Id, tg::sync::GetNodeMessage>,
	demand: BTreeSet<Key>,
	included: BTreeMap<tg::Id, bool>,
	next: u64,
}

struct Completion {
	key: Key,
	sender: tokio::sync::oneshot::Sender<tg::Result<()>>,
	subtree: bool,
}

impl State {
	pub(super) fn add_root(
		&self,
		root: &tg::sync::PutRootMessage,
		subject: Option<tg::authorization::Subject>,
		ancestors: &[tg::Id],
	) -> tg::Result<()> {
		let id = tg::Id::from(root.id.clone());

		if let Some(subject) = &subject {
			self.graph
				.lock()
				.unwrap()
				.retain_push(root, subject, ancestors);
		} else {
			let mut roots = self.roots.lock().unwrap();
			*roots.included.entry(id.clone()).or_default() |= root.availability.subtree;
		}

		// A root announced to the peer waits for its node request.
		if self.arg.runner.is_none() {
			if root.priority.is_high() {
				self.queue.promote(&id, (root.priority, root.kind));
			}
			self.queue.enqueue_root(
				root.availability.subtree,
				self.arg.eager,
				id,
				subject,
				root.kind,
			)?;
		}
		Ok(())
	}

	pub(super) fn submit(&self, submission: Submission) -> tg::Result<tg::sync::PutMessage> {
		let Submission {
			completion,
			mut root,
		} = submission;
		let key = (root.node.node.clone(), root.principal.to_subject());
		let (sequence, priority) = {
			let mut roots = self.roots.lock().unwrap();
			let sequence = roots.next_sequence();
			let priority = if roots.demand.remove(&key) {
				tg::sync::Priority::High
			} else {
				root.priority
			};
			let completion = Completion {
				key,
				sender: completion,
				subtree: root.availability.subtree,
			};
			roots.completions.insert(sequence, completion);
			(sequence, priority)
		};
		let ancestors = std::mem::take(&mut root.node.ancestors);
		let mut message = crate::root::submitted(root, sequence);
		message.priority = priority;
		self.add_root(&message, Some(message.principal.to_subject()), &ancestors)?;

		Ok(tg::sync::PutMessage::Root(message))
	}

	pub(super) fn try_scope(
		&self,
		id: &tg::Id,
		subject: Option<&tg::authorization::Subject>,
	) -> Option<bool> {
		if let Some(subject) = subject {
			// The peer requests each child individually for the given subject.
			return self
				.graph
				.lock()
				.unwrap()
				.has_push(id, subject)
				.then_some(false);
		}
		self.roots.lock().unwrap().included.get(id).copied()
	}

	/// Keep a request that is out of scope until its node is included, and return whether the request was kept. The sync fails if too many requests wait at once.
	pub(super) fn try_defer(
		&self,
		id: &tg::Id,
		message: &tg::sync::GetNodeMessage,
	) -> tg::Result<bool> {
		let mut roots = self.roots.lock().unwrap();
		if roots.included.contains_key(id) {
			return Ok(false);
		}
		if roots.deferred.len() >= MAX_DEFERRED_REQUESTS && !roots.deferred.contains_key(id) {
			return Err(tg::error!(
				"the peer sent too many requests for nodes that are not in the scope of the sync"
			));
		}
		roots.deferred.insert(id.clone(), message.clone());

		Ok(true)
	}

	pub(super) fn include(&self, id: tg::Id) -> tg::Result<()> {
		// Include the node and take its deferred request.
		let message = {
			let mut roots = self.roots.lock().unwrap();
			roots.included.insert(id.clone(), true);
			roots.deferred.remove(&id)
		};

		// Enqueue the deferred request.
		if let Some(message) = message {
			self.queue.enqueue_root(
				message.descendants,
				message.eager,
				id,
				message.subject,
				message.kind,
			)?;
		}

		Ok(())
	}

	pub(super) fn extend(&self, id: &tg::object::Id, data: &tg::object::Data) -> tg::Result<()> {
		if self.try_scope(&id.clone().into(), None) != Some(true) {
			return Ok(());
		}
		let mut children = BTreeSet::new();
		data.children(&mut children);
		for child in children {
			self.include(child.into())?;
		}

		Ok(())
	}

	pub(super) fn prioritize(&self, key: Key, priority: tg::sync::Priority) -> bool {
		if self
			.graph
			.lock()
			.unwrap()
			.has_push(&key.0.clone().into(), &key.1)
		{
			return true;
		}
		let mut roots = self.roots.lock().unwrap();
		if priority.is_high() && roots.demand.len() < 65_536 {
			roots.demand.insert(key);
		}

		false
	}

	pub(super) fn complete(&self, result: tg::sync::GetRootMessage) -> tg::Result<()> {
		let Some(completion) = self
			.roots
			.lock()
			.unwrap()
			.completions
			.remove(&result.sequence)
		else {
			return Err(tg::error!("unknown root result"));
		};
		let (id, subject) = completion.key;
		self.graph
			.lock()
			.unwrap()
			.release_push(&id, &subject, completion.subtree);
		let result = match result.error {
			None => Ok(()),
			Some(error) => Err(tg::Error::try_from(error)?),
		};
		completion.sender.send(result).ok();

		Ok(())
	}

	pub(super) fn clean_pushes(&self, now: i64) -> (bool, bool) {
		let mut graph = self.graph.lock().unwrap();
		let cleaning = graph.clean(now, 1024, 512);
		for id in graph.take_finished_pushes() {
			self.queue.forget(&id);
		}

		(cleaning, graph.releasing_pushes())
	}
}

impl Roots {
	pub fn next_sequence(&mut self) -> u64 {
		let sequence = self.next;
		self.next += 1;
		sequence
	}

	pub fn is_empty(&self) -> bool {
		self.completions.is_empty()
	}
}
