use {
	super::{Input, Key, Order, Sender},
	futures::{StreamExt as _, TryStreamExt as _, stream::FuturesUnordered},
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::{
		authorization::permission::object::Set,
		prelude::*,
		sync::{GetMessage, Message, PutMessage},
	},
	tangram_server_core::{Session, context::Context, sync::Submission},
	tokio::sync::mpsc,
};

type Transfer = tg::Result<Option<(tg::object::get::Output, Set)>>;

enum Event {
	Request(Option<Message>),
	Submission(Option<Submission>),
	Transfer(Key, Transfer),
}

#[derive(Default)]
struct Queue {
	active: BTreeSet<Key>,
	next: u64,
	order: BTreeSet<(Order, u64, Key)>,
	queued: BTreeMap<Key, (Order, u64)>,
}

#[derive(Default)]
struct Scope {
	roots: BTreeSet<u64>,
	tokens: tg::authorization::Tokens,
}

pub(super) async fn run(
	session: &Session,
	location: tg::Location,
	mut submissions: mpsc::Receiver<Submission>,
	mut input: Input,
	sender: Sender,
) -> tg::Result<()> {
	let mut next = 0;
	let mut open = true;
	let mut roots = BTreeMap::new();
	let mut scopes = BTreeMap::<Key, Scope>::new();
	let mut queue = Queue::default();
	let mut transfers = FuturesUnordered::new();
	let mut demand = BTreeSet::new();
	let capacity = session
		.server
		.config
		.sync
		.put
		.store
		.object_concurrency
		.max(1);
	loop {
		while transfers.len() < capacity {
			let Some(key) = queue.pop() else {
				break;
			};
			// A failed sibling can complete the root while this request is queued.
			let tokens = scopes.get(&key).map(|scope| scope.tokens.clone());
			transfers.push(read(session, key, tokens));
		}
		let event = tokio::select! {
			submission = submissions.recv(), if open => Event::Submission(submission),
			incoming = input.try_next() => Event::Request(incoming?),
			Some((key, result)) = transfers.next(), if !transfers.is_empty() => Event::Transfer(key, result),
		};
		let message = match event {
			Event::Submission(submission) => {
				if let Some(Submission { completion, root }) = submission {
					let sequence = next;
					next += 1;
					let key = (root.node.node.clone(), root.principal.to_subject());
					let scope = scopes.entry(key.clone()).or_default();
					scope.roots.insert(sequence);
					scope.tokens.inherit(&root.node.options.tokens);
					let priority = if demand.remove(&key) {
						tg::sync::Priority::High
					} else {
						root.priority
					};
					roots.insert(sequence, (completion, BTreeSet::from([key])));
					let message = tg::sync::PutRootMessage {
						availability: root.availability,
						id: root.node.node,
						kind: root.kind,
						principal: root.principal,
						priority,
						public: root.public,
						sequence,
						tokens: root.node.options.tokens.for_location(&location),
					};
					PutMessage::Root(message)
				} else {
					open = false;
					PutMessage::EndRoots
				}
			},
			Event::Request(incoming) => {
				let Some(Message::Get(message)) = incoming else {
					return Err(tg::error!("the runner sync disconnected"));
				};
				match message {
					GetMessage::Root(result) => {
						let Some((completion, keys)) = roots.remove(&result.sequence) else {
							return Err(tg::error!("unknown root result"));
						};
						for key in keys {
							if let Some(scope) = scopes.get_mut(&key) {
								scope.roots.remove(&result.sequence);
								if scope.roots.is_empty() {
									scopes.remove(&key);
								}
							}
						}
						completion
							.send(match result.error {
								None => Ok(()),
								Some(error) => Err(tg::Error::try_from(error)?),
							})
							.ok();
						continue;
					},
					GetMessage::Prioritize(message) => {
						let key = (message.id.try_into()?, message.subject);
						if queue.queued.contains_key(&key) {
							queue.insert(key, (message.priority, message.kind));
						} else if message.priority.is_high()
							&& !scopes.contains_key(&key)
							&& demand.len() < 65_536
						{
							demand.insert(key);
						}
						continue;
					},
					GetMessage::Node(message) => {
						let (tg::Selector::Id(id), Some(subject)) =
							(message.selector, message.subject)
						else {
							return Err(tg::error!("expected a subject and an object"));
						};
						let key = (tg::object::Id::try_from(id)?, subject);
						if scopes.contains_key(&key) {
							queue.insert(key, (message.priority, message.kind));
							continue;
						}
						missing(key)
					},
					GetMessage::End if !open && roots.is_empty() => {
						sender
							.send(Ok(Message::Put(PutMessage::End)))
							.await
							.map_err(|_| tg::error!("the sync closed"))?;
						return Ok(());
					},
					GetMessage::Available(_) | GetMessage::Progress(_) => continue,
					_ => return Err(tg::error!("unexpected runner sync message")),
				}
			},
			Event::Transfer(key, result) => {
				queue.active.remove(&key);
				// Answer every request even if its last root failed during the read.
				if let (Ok(Some((output, permissions))), Some(scope)) = (result, scopes.get(&key)) {
					let sequences = scope.roots.clone();
					let data = tg::object::Data::deserialize(key.0.kind(), output.bytes.clone())?;
					let mut children = BTreeSet::new();
					data.children(&mut children);
					for child in children {
						let child_key = (child.clone(), key.1.clone());
						let scope = scopes.entry(child_key.clone()).or_default();
						if let Some(child) = output.children.get(&child) {
							scope.tokens.inherit(&child.tokens);
						}
						for sequence in &sequences {
							scope.roots.insert(*sequence);
							roots.get_mut(sequence).unwrap().1.insert(child_key.clone());
						}
					}
					let message = tg::sync::PutNodeObjectMessage {
						bytes: output.bytes,
						id: key.0,
						metadata: output.metadata,
						permissions: Some(permissions),
						subject: Some(key.1),
					};
					PutMessage::Node(tg::sync::PutNodeMessage::Object(message))
				} else {
					missing(key)
				}
			},
		};

		sender
			.send(Ok(Message::Put(message)))
			.await
			.map_err(|_| tg::error!("the sync closed"))?;
	}
}

impl Queue {
	fn insert(&mut self, key: Key, order: Order) {
		if self.active.contains(&key) {
			return;
		}
		let sequence = if let Some(&(old, sequence)) = self.queued.get(&key) {
			if old <= order {
				return;
			}
			self.order.remove(&(old, sequence, key.clone()));
			sequence
		} else {
			self.next += 1;
			self.next
		};
		self.queued.insert(key.clone(), (order, sequence));
		self.order.insert((order, sequence, key));
	}

	fn pop(&mut self) -> Option<Key> {
		let (_, _, key) = self.order.pop_first()?;
		self.queued.remove(&key);
		self.active.insert(key.clone());
		Some(key)
	}
}

fn missing(key: Key) -> PutMessage {
	let message = tg::sync::PutMissingMessage {
		selector: tg::Selector::Id(key.0.into()),
		subject: Some(key.1),
		tokens: Vec::new(),
	};
	PutMessage::Missing(message)
}

async fn read(
	session: &Session,
	key: Key,
	tokens: Option<tg::authorization::Tokens>,
) -> (Key, Transfer) {
	let Some(tokens) = tokens else {
		return (key, Ok(None));
	};
	let result = async {
		let context = Context {
			principal: key.1.try_to_principal()?,
			..Context::root()
		};
		let local = session.server.session(&context);
		let resource =
			tg::Referent::with_node_and_tokens(tg::Id::from(key.0.clone()), tokens.clone());
		let verified = local
			.verify_object_read_with_exhaustive(resource, true)
			.await?;
		let tg::authorization::permission::Set::Object(permissions) = verified.permissions else {
			return Ok(None);
		};
		let output = session
			.server
			.components
			.object
			.try_get_object_local(&local, &key.0, false, false, tokens.local_authorization())
			.await?;
		Ok(output.map(|output| (output, permissions)))
	}
	.await;
	(key, result)
}

#[cfg(test)]
mod tests {
	use super::*;
	use tg::sync::{Priority, PushKind};
	#[test]
	fn orders_all_four_kinds_within_each_priority() {
		let mut queue = Queue::default();
		let mut expected = Vec::new();
		for priority in [Priority::High, Priority::Normal] {
			for kind in [
				PushKind::ScheduledCommand,
				PushKind::ScheduledOutcome,
				PushKind::ShortcutOutcome,
				PushKind::ShortcutCommand,
			] {
				let id = tg::Id::new_uuidv7(tg::id::Kind::Directory)
					.try_into()
					.unwrap();
				let key = (id, tg::authorization::Subject::Root);
				expected.push((key, (priority, Some(kind))));
			}
		}
		for (key, order) in expected.iter().rev() {
			queue.insert(key.clone(), *order);
		}
		for (key, _) in expected {
			assert_eq!(queue.pop(), Some(key));
		}
	}

	#[test]
	fn promotes_once_and_preserves_fifo() {
		let key = || {
			(
				tg::Id::new_uuidv7(tg::id::Kind::Directory)
					.try_into()
					.unwrap(),
				tg::authorization::Subject::Root,
			)
		};
		let mut queue = Queue::default();
		let a = key();
		let b = key();
		let c = key();
		queue.insert(
			a.clone(),
			(Priority::Normal, Some(PushKind::ShortcutCommand)),
		);
		queue.insert(
			b.clone(),
			(Priority::Normal, Some(PushKind::ScheduledCommand)),
		);
		queue.insert(
			c.clone(),
			(Priority::Normal, Some(PushKind::ScheduledCommand)),
		);
		queue.insert(a.clone(), (Priority::High, Some(PushKind::ShortcutCommand)));
		assert_eq!(queue.pop(), Some(a.clone()));
		queue.insert(a, (Priority::High, Some(PushKind::ScheduledCommand)));
		assert_eq!(queue.pop(), Some(b));
		assert_eq!(queue.pop(), Some(c));
		assert_eq!(queue.pop(), None);
	}
}
