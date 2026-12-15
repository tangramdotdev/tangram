use {
	super::State,
	crate::Key,
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_server_core::sync::Submission,
};

#[derive(Default)]
pub(super) struct Roots {
	completions: BTreeMap<u64, Completion>,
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
	) -> tg::Result<()> {
		let id = tg::Id::from(root.id.clone());

		if let Some(subject) = &subject {
			self.graph.lock().unwrap().retain_push(root, subject);
		} else {
			let mut roots = self.roots.lock().unwrap();
			*roots.included.entry(id.clone()).or_default() |= root.availability.subtree;
		}

		// A root announced to the peer waits for its node request.
		if !matches!(self.arg.sync, Some(tg::sync::Join::Runner(_))) {
			if root.priority.is_high() {
				self.queue.promote(&id, (root.priority, root.kind));
			}
			self.queue.enqueue_root(
				root.availability.subtree,
				self.arg.eager,
				id,
				root.tokens.local_authorization().to_vec(),
				subject,
				root.kind,
			)?;
		}
		Ok(())
	}

	pub(super) fn submit(
		&self,
		location: &tg::Location,
		submission: Submission,
	) -> tg::Result<tg::sync::PutMessage> {
		let Submission { completion, root } = submission;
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
		let mut message = crate::root::submitted(root, sequence);
		message.priority = priority;
		self.add_root(&message, Some(message.principal.to_subject()))?;
		message.tokens = message.tokens.for_location(location);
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
			.release_push(&id, &subject, result.sequence, completion.subtree);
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

	pub fn include(&mut self, id: tg::Id) {
		self.included.insert(id, true);
	}

	pub fn is_empty(&self) -> bool {
		self.completions.is_empty()
	}

	pub fn extend(&mut self, id: &tg::object::Id, data: &tg::object::Data) {
		if self.included.get(&id.clone().into()) != Some(&true) {
			return;
		}
		let mut children = BTreeSet::new();
		data.children(&mut children);
		for child in children {
			self.include(child.into());
		}
	}
}
