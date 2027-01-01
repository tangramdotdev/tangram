use {
	super::State,
	crate::{Component, Key, Order, graph::Graph},
	std::collections::BTreeMap,
	tangram_client::{authorization::Subject, prelude::*},
	tangram_server_core::sync::Submission,
};

/// The maximum number of nodes that the peer can ask for before they are in scope.
const MAX_WAITING_NODES: usize = 65_536;

/// The roots to put, and what the peer asked for before its node was in scope.
#[derive(Default)]
pub(super) struct Roots {
	completions: BTreeMap<u64, Completion>,
	deferred: BTreeMap<Key, tg::sync::GetNodeMessage>,
	next: u64,
	orders: BTreeMap<Key, Order>,
}

struct Completion {
	descendants: bool,
	key: Key,
	sender: tokio::sync::oneshot::Sender<tg::Result<()>>,
}

impl State {
	pub(super) fn add_root(
		&self,
		root: &tg::sync::PutRootMessage,
		ancestors: &[tg::Id],
	) -> tg::Result<()> {
		let id = &root.id;
		let subject = root.principal.to_subject();
		let descendants = Self::root_descendants(root);
		{
			let mut graph = self.graph.lock().unwrap();
			if let tg::Availability::Process(goal) = &root.availability {
				graph.require_remote_process(id, &subject, goal);
			}
			let added = graph.insert_scope(id, &subject, ancestors, descendants);
			self.enqueue_deferred(&mut graph, added, &subject)?;
		}

		// A root announced to the peer waits for its node request.
		if self.arg.runner.is_none() {
			if root.priority.is_high() {
				self.queue.promote(id, (root.priority, root.kind));
			}
			let node = super::queue::Node {
				descendants,
				push_kind: root.kind,
				subject: (subject != self.subject).then_some(subject),
				..super::queue::Node::new(id.clone(), self.arg.eager)
			};
			self.queue.enqueue_root(node)?;
		}

		Ok(())
	}

	/// Whether the descendants of a root are in scope. The goal of a root that is not an object decides which of them are.
	fn root_descendants(root: &tg::sync::PutRootMessage) -> bool {
		!root.id.kind().is_object() || Graph::root_descendants(root)
	}

	pub(super) fn submit(&self, submission: Submission) -> tg::Result<tg::sync::PutMessage> {
		let Submission {
			completion,
			mut root,
		} = submission;
		let ancestors = std::mem::take(&mut root.node.ancestors);
		let mut message = crate::root::submitted(root, 0);
		let key = (message.id.clone(), message.principal.to_subject());
		{
			let mut roots = self.roots.lock().unwrap();
			message.sequence = roots.next_sequence();
			if roots.orders.remove(&key).is_some() {
				message.priority = tg::sync::Priority::High;
			}
			let completion = Completion {
				descendants: Self::root_descendants(&message),
				key,
				sender: completion,
			};
			roots.completions.insert(message.sequence, completion);
		}
		self.add_root(&message, &ancestors)?;

		Ok(tg::sync::PutMessage::Root(message))
	}

	/// Enqueue a node that the peer asked for. Return false if the node will never be in scope.
	pub(super) fn enqueue_requested(
		&self,
		id: tg::Id,
		message: tg::sync::GetNodeMessage,
	) -> tg::Result<bool> {
		let order = (message.priority, message.kind);
		let mut descendants = message.descendants;
		let mut eager = message.eager;
		if self.restricted {
			let graph = self.graph.lock().unwrap();
			let subject = message.subject.as_ref().unwrap_or(&self.subject);
			let Some(scope) = graph.scope_descendants(&id, subject) else {
				// A peer that names the subject only asks for the children of the nodes that it has.
				if message.subject.is_some() {
					return Ok(false);
				}
				let key = (id, subject.clone());
				let mut roots = self.roots.lock().unwrap();
				if order.0.is_high() {
					roots.prioritize(key.clone(), order);
				}

				// Keep a lazy request until its node is in scope, because the peer sends each request once.
				if !self.arg.eager {
					roots.defer(key, message)?;
				}

				return Ok(true);
			};
			descendants &= scope;
			eager |= self.arg.eager;
		} else if descendants {
			// A peer can ask for descendants only within the goals of an explicit put.
			let mut graph = self.graph.lock().unwrap();
			graph.require_remote_process(&id, &self.subject, &message.process);
		}
		if order.0.is_high() {
			self.queue.promote(&id, order);
		}
		let node = super::queue::Node {
			descendants,
			push_kind: message.kind,
			subject: message.subject,
			..super::queue::Node::new(id, eager)
		};
		self.queue.enqueue_root(node)?;

		Ok(true)
	}

	/// Bring the children of a node that was read with the goal into scope. Do this before sending the node, so that a lazy request can reach them immediately.
	pub(super) fn extend_scope(
		&self,
		node: &super::queue::Node,
		children: &[tg::Id],
		goal: &tg::process::Availability,
	) -> tg::Result<()> {
		let subject = node.subject.as_ref().unwrap_or(&self.subject);
		let mut graph = self.graph.lock().unwrap();

		// Ignore a read that outlived its last root.
		if self.restricted && !graph.in_scope(&node.id, subject) {
			return Ok(());
		}
		let child_goal = if node.id.kind() == tg::id::Kind::Process {
			Graph::process_availability_for_child(goal)
		} else {
			goal.clone()
		};
		let increased = children
			.iter()
			.filter(|child| graph.require_remote_process(child, subject, &child_goal))
			.collect::<Vec<_>>();
		if !self.restricted {
			return Ok(());
		}
		let permissions = Component::sync_put_goal_permissions(&node.id, goal);
		let authorized = node.permissions.contains(permissions);
		let added = graph.extend_scope(&node.id, subject, children, authorized);
		self.enqueue_deferred(&mut graph, added, subject)?;

		// Read the children again for the stronger goal, which an eager sync does in any case.
		if !self.arg.eager {
			for child in increased {
				let child = super::queue::Node::new(child.clone(), false);
				self.queue.enqueue_with_graph(&mut graph, child)?;
			}
		}

		Ok(())
	}

	/// Enqueue the nodes that the peer asked for before they were in scope.
	fn enqueue_deferred(
		&self,
		graph: &mut Graph,
		added: Vec<tg::Id>,
		subject: &Subject,
	) -> tg::Result<()> {
		let mut roots = self.roots.lock().unwrap();
		for id in added {
			if roots.deferred.is_empty() && roots.orders.is_empty() {
				break;
			}
			let key = (id, subject.clone());
			if let Some(order) = roots.orders.remove(&key) {
				self.queue.promote(&key.0, order);
			}
			if let Some(message) = roots.deferred.remove(&key) {
				let node = super::queue::Node {
					descendants: message.descendants,
					push_kind: message.kind,
					..super::queue::Node::new(key.0, message.eager)
				};
				self.queue.enqueue_root_with_graph(graph, node)?;
			}
		}

		Ok(())
	}

	pub(super) fn prioritize(&self, id: &tg::Id, subject: Option<&Subject>, order: Order) {
		let subject = subject.unwrap_or(&self.subject);
		let graph = self.graph.lock().unwrap();
		let known = if self.restricted {
			graph.in_scope(id, subject)
		} else {
			graph.contains_node(id)
		};
		if known {
			self.queue.promote(id, order);
		} else if self.restricted && order.0.is_high() {
			let mut roots = self.roots.lock().unwrap();
			roots.prioritize((id.clone(), subject.clone()), order);
		}
	}

	pub(super) fn complete(&self, result: tg::sync::GetRootMessage) -> tg::Result<()> {
		let completion = {
			let mut roots = self.roots.lock().unwrap();
			roots.completions.remove(&result.sequence)
		};
		let Some(Completion {
			descendants,
			key: (id, subject),
			sender,
		}) = completion
		else {
			return Err(tg::error!("unknown root result"));
		};
		self.graph
			.lock()
			.unwrap()
			.release_scope(&id, &subject, descendants);
		let result = match result.error {
			None => Ok(()),
			Some(error) => Err(tg::Error::try_from(error)?),
		};
		sender.send(result).ok();

		Ok(())
	}

	pub(super) fn clean_scopes(&self, now: i64) -> (bool, bool) {
		let mut graph = self.graph.lock().unwrap();
		let cleaning = graph.clean(now, 1024, 512);
		for id in graph.take_released_scopes() {
			self.queue.forget(&id);
		}

		(cleaning, graph.releasing_scopes())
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

	/// Remember the order of a node until it is in scope.
	fn prioritize(&mut self, key: Key, order: Order) {
		if self.orders.len() < MAX_WAITING_NODES || self.orders.contains_key(&key) {
			self.orders.insert(key, order);
		}
	}

	/// Keep a request until its node is in scope. The sync fails if too many requests wait at once.
	fn defer(&mut self, key: Key, message: tg::sync::GetNodeMessage) -> tg::Result<()> {
		if self.deferred.len() >= MAX_WAITING_NODES && !self.deferred.contains_key(&key) {
			return Err(tg::error!(
				"the peer sent too many requests for nodes that are not in the scope of the sync"
			));
		}
		self.deferred.insert(key, message);

		Ok(())
	}
}
