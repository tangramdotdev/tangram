use {
	super::State,
	crate::Key,
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::prelude::*,
	tangram_server_core::sync::Submission,
};

#[derive(Default)]
pub(super) struct Roots {
	completions: BTreeMap<
		u64,
		(
			tokio::sync::oneshot::Sender<tg::Result<()>>,
			BTreeSet<(tg::Id, Option<tg::authorization::Subject>)>,
		),
	>,
	demand: BTreeSet<Key>,
	next: u64,
	pub scopes: BTreeMap<(tg::Id, Option<tg::authorization::Subject>), Scope>,
}

#[derive(Default)]
pub(super) struct Scope {
	roots: BTreeSet<u64>,
	pub subtree: bool,
	pub tokens: tg::authorization::Tokens,
}

impl State {
	pub(super) fn add_root(&self, root: &tg::sync::PutRootMessage) -> tg::Result<()> {
		let id = tg::Id::from(root.id.clone());
		let subject = matches!(self.arg.sync, Some(tg::sync::Join::Runner(_)))
			.then(|| root.principal.to_subject());
		self.roots.lock().unwrap().insert(
			(id.clone(), subject.clone()),
			root.sequence,
			&root.tokens,
		);
		self.graph.lock().unwrap().insert_remote_root(id.clone());
		// A root announced to the peer waits for its node request.
		if subject.is_none() || self.arg.eager {
			self.queue.enqueue_root(
				root.availability.subtree,
				self.arg.eager,
				id,
				root.tokens.local_entry(),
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
			roots
				.completions
				.insert(sequence, (completion, BTreeSet::new()));
			let priority = if roots.demand.remove(&key) {
				tg::sync::Priority::High
			} else {
				root.priority
			};
			(sequence, priority)
		};
		let mut message = crate::root::submitted(root, sequence);
		message.priority = priority;
		self.add_root(&message)?;
		message.tokens = message.tokens.for_location(location);
		Ok(tg::sync::PutMessage::Root(message))
	}
}

impl Roots {
	pub fn next_sequence(&mut self) -> u64 {
		let sequence = self.next;
		self.next += 1;
		sequence
	}

	pub fn include(&mut self, id: tg::Id) {
		self.scopes.entry((id, None)).or_default();
	}

	pub fn is_empty(&self) -> bool {
		self.completions.is_empty()
	}

	pub fn prioritize(&mut self, key: Key, priority: tg::sync::Priority) -> bool {
		if self
			.scopes
			.contains_key(&(key.0.clone().into(), Some(key.1.clone())))
		{
			return true;
		}
		if priority.is_high() && self.demand.len() < 65_536 {
			self.demand.insert(key);
		}
		false
	}

	fn insert(
		&mut self,
		key: (tg::Id, Option<tg::authorization::Subject>),
		sequence: u64,
		tokens: &tg::authorization::Tokens,
	) {
		if let Some((_, keys)) = self.completions.get_mut(&sequence) {
			keys.insert(key.clone());
		}
		let scope = self.scopes.entry(key).or_default();
		scope.roots.insert(sequence);
		scope.tokens.inherit(tokens);
	}

	pub fn extend(
		&mut self,
		key: &(tg::Id, Option<tg::authorization::Subject>),
		data: &tg::object::Data,
		permissions: tg::authorization::permission::Set,
	) {
		let Some(scope) = self.scopes.get(key) else {
			return;
		};
		let sequences = scope.roots.clone();
		let mut children = BTreeSet::new();
		data.children(&mut children);
		for id in children {
			if key.1.is_none() {
				self.include(id.into());
				continue;
			}
			let tokens = tg::authorization::Tokens::default();
			let child = (id.into(), key.1.clone());
			for sequence in &sequences {
				self.insert(child.clone(), *sequence, &tokens);
			}
			if permissions.contains(tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::SUBTREE,
			)) {
				self.scopes.get_mut(&child).unwrap().subtree = true;
			}
		}
	}

	pub fn complete(
		&mut self,
		result: tg::sync::GetRootMessage,
		queue: &super::queue::Queue,
	) -> tg::Result<()> {
		let Some((completion, keys)) = self.completions.remove(&result.sequence) else {
			return Err(tg::error!("unknown root result"));
		};
		for key in keys {
			let scope = self.scopes.get_mut(&key).unwrap();
			scope.roots.remove(&result.sequence);
			if scope.roots.is_empty() {
				self.scopes.remove(&key);
				queue.forget(&key.0);
			}
		}
		completion
			.send(match result.error {
				None => Ok(()),
				Some(error) => Err(tg::Error::try_from(error)?),
			})
			.ok();
		Ok(())
	}
}
