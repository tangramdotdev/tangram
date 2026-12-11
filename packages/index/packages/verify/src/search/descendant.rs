use {
	super::{
		DescendantCandidate, DescendantChecks, DescendantFallback, Key, MemberRead, Outcome, Read,
		ReadOutput, State,
	},
	std::collections::{BTreeMap, HashSet, VecDeque},
	tangram_client::prelude::*,
};

enum DescendantTask {
	Checks(DescendantChecks),
	CreatorProcesses {
		after: Option<Vec<u8>>,
		creator: tg::Principal,
		depth: usize,
		permission: tg::authorization::Permission,
	},
	CreatorSandboxes {
		after: Option<Vec<u8>>,
		creator: tg::Principal,
		depth: usize,
		permission: tg::authorization::Permission,
	},
	Member {
		depth: usize,
		member: tg::Id,
		read: MemberRead,
	},
	Node {
		depth: usize,
		key: Key,
	},
	NodeImplications {
		depth: usize,
		key: Key,
	},
	ObjectChildren {
		after: Option<Vec<u8>>,
		depth: usize,
		object: tg::object::Id,
	},
	OwnerProcesses {
		after: Option<Vec<u8>>,
		depth: usize,
		owner: tg::Principal,
		permission: tg::authorization::Permission,
	},
	OwnerSandboxes {
		after: Option<Vec<u8>>,
		depth: usize,
		owner: tg::Principal,
		permission: tg::authorization::Permission,
	},
	ProcessChildren {
		after: Option<Vec<u8>>,
		depth: usize,
		permission: tg::authorization::permission::process::Permission,
		process: tg::process::Id,
	},
	ProcessObjectChildren {
		after: Option<Vec<u8>>,
		depth: usize,
		permission: tg::authorization::permission::process::Permission,
		process: tg::process::Id,
	},
	ProcessObjectDescendants {
		after: Option<Vec<u8>>,
		depth: usize,
		object: tg::object::Id,
		source: Key,
	},
	Subject {
		depth: usize,
		subject: tg::authorization::Subject,
	},
	SubjectPermissions {
		after: Option<Vec<u8>>,
		depth: usize,
		subject: tg::authorization::Subject,
	},
}

pub(super) struct Search {
	verification_revision: usize,
	complete: bool,
	config: crate::SearchConfig,
	pub(super) exhausted: bool,
	queues: BTreeMap<usize, VecDeque<DescendantTask>>,
	token_subject: Option<tg::authorization::Subject>,
	pub(super) unresolved: HashSet<Key>,
	visited: HashSet<Key>,
	visited_process_objects: HashSet<(Key, tg::object::Id)>,
	visited_subjects: HashSet<tg::authorization::Subject>,
}

impl Search {
	#[must_use]
	pub(super) fn new(
		config: crate::SearchConfig,
		principal: &tg::Principal,
		state: &mut State,
		targets: Vec<Key>,
		tokens: &[tg::authorization::Body],
	) -> Self {
		let token_subject = state.token_subject().cloned();
		let verification_revision = state.verification_revision();
		// Public permissions are checked only by the ancestor search, so a descendant search cannot deny.
		let complete = false;
		let unresolved = targets.into_iter().collect();
		if config.max_nodes == 0 {
			return Self {
				verification_revision,
				complete,
				config,
				exhausted: true,
				queues: BTreeMap::new(),
				token_subject,
				unresolved,
				visited: HashSet::new(),
				visited_process_objects: HashSet::new(),
				visited_subjects: HashSet::new(),
			};
		}

		let mut queues = BTreeMap::<_, VecDeque<_>>::new();
		let visited = HashSet::new();
		if let Some(subject) = token_subject
			.clone()
			.or_else(|| principal.try_to_subject().ok())
		{
			queues
				.entry(0)
				.or_default()
				.push_back(DescendantTask::Subject { depth: 0, subject });
		}

		let sources = if token_subject.is_none() {
			inherent_sources(principal)
		} else {
			Vec::new()
		};
		let mut sources = sources
			.into_iter()
			.map(|key| (key, i64::MAX))
			.collect::<Vec<_>>();
		for body in tokens {
			sources.extend(body.permissions.iter().map(|permission| {
				(
					(
						body.resource.clone(),
						*permission,
						state.token_subject().cloned(),
					),
					body.expires_at,
				)
			}));
		}
		let mut sources_seen = HashSet::new();
		for (key, expires_at) in sources {
			state.verify_with_expiration(key.clone(), expires_at);
			if !sources_seen.insert(key.clone()) {
				continue;
			}
			queues
				.entry(0)
				.or_default()
				.push_front(DescendantTask::Node { depth: 0, key });
		}

		Self {
			verification_revision,
			complete,
			config,
			exhausted: false,
			queues,
			token_subject,
			unresolved,
			visited,
			visited_process_objects: HashSet::new(),
			visited_subjects: HashSet::new(),
		}
	}

	pub(super) fn add_targets(&mut self, config: crate::SearchConfig, targets: Vec<Key>) {
		let added = targets
			.into_iter()
			.filter(|target| self.unresolved.insert(target.clone()))
			.collect::<Vec<_>>();
		if !added.is_empty() && (config.max_edges > 0 || config.max_nodes > 0) {
			self.exhausted = false;
		}
	}

	pub(super) fn take_reads(&mut self, state: &mut State, limit: usize) -> Vec<Read> {
		assert!(limit > 0);
		for key in state.verification_changes_since(&mut self.verification_revision) {
			self.unresolved.remove(&key);
		}
		let mut reads = Vec::new();
		while reads.len() < limit && !self.unresolved.is_empty() {
			if self.exhausted {
				break;
			}
			let Some((priority, mut queue)) = self.queues.pop_first() else {
				break;
			};
			let task = queue.pop_front().unwrap();
			if !queue.is_empty() {
				self.queues.insert(priority, queue);
			}
			match task {
				DescendantTask::Checks(checks) => reads.push(Read::DescendantChecks(checks)),
				DescendantTask::Member {
					depth,
					member,
					read,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::Member {
						depth,
						limit,
						member,
						read,
					});
				},
				DescendantTask::Node { depth, key } => self.expand_node(state, depth, key),
				DescendantTask::NodeImplications { depth, key } => {
					self.expand_node_implications(state, depth, key);
				},
				DescendantTask::ObjectChildren {
					after,
					depth,
					object,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::ObjectChildren {
						after,
						depth,
						limit,
						object,
					});
				},
				DescendantTask::CreatorProcesses {
					after,
					creator,
					depth,
					permission,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::CreatorProcesses {
						after,
						creator,
						depth,
						limit,
						permission,
					});
				},
				DescendantTask::CreatorSandboxes {
					after,
					creator,
					depth,
					permission,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::CreatorSandboxes {
						after,
						creator,
						depth,
						limit,
						permission,
					});
				},
				DescendantTask::OwnerProcesses {
					after,
					depth,
					owner,
					permission,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::OwnerProcesses {
						after,
						depth,
						limit,
						owner,
						permission,
					});
				},
				DescendantTask::OwnerSandboxes {
					after,
					depth,
					owner,
					permission,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::OwnerSandboxes {
						after,
						depth,
						limit,
						owner,
						permission,
					});
				},
				DescendantTask::ProcessChildren {
					after,
					depth,
					permission,
					process,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::ProcessChildren {
						after,
						depth,
						limit,
						permission,
						process,
					});
				},
				DescendantTask::ProcessObjectChildren {
					after,
					depth,
					permission,
					process,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::ProcessObjectChildren {
						after,
						depth,
						limit,
						permission,
						process,
					});
				},
				DescendantTask::ProcessObjectDescendants {
					after,
					depth,
					object,
					source,
				} => {
					reads.push(Read::ProcessObjectDescendants {
						after,
						depth,
						limit: self.config.page_size,
						object,
						source,
					});
				},
				DescendantTask::Subject { depth, subject } => {
					self.expand_subject(state, depth, subject);
				},
				DescendantTask::SubjectPermissions {
					after,
					depth,
					subject,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::SubjectPermissions {
						after,
						depth,
						limit,
						subject,
					});
				},
			}
		}

		reads
	}

	pub(super) fn apply(
		&mut self,
		state: &mut State,
		read: Read,
		output: ReadOutput,
	) -> tg::Result<()> {
		if self.exhausted {
			self.requeue_read(read)?;

			return Ok(());
		}
		let source = match &read {
			Read::ObjectChildren { object, .. } => Some((
				object.clone().into(),
				tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				),
				None,
			)),
			Read::ProcessChildren {
				process,
				permission,
				..
			}
			| Read::ProcessObjectChildren {
				process,
				permission,
				..
			} => Some((
				process.clone().into(),
				tg::authorization::Permission::Process(*permission),
				None,
			)),
			Read::CreatorProcesses {
				creator: principal,
				permission,
				..
			}
			| Read::CreatorSandboxes {
				creator: principal,
				permission,
				..
			}
			| Read::OwnerProcesses {
				owner: principal,
				permission,
				..
			}
			| Read::OwnerSandboxes {
				owner: principal,
				permission,
				..
			} => principal
				.to_id()
				.map(|resource| (resource, *permission, None)),
			Read::SubjectPermissions {
				subject: tg::authorization::Subject::Sync(sync),
				..
			} if self.token_subject != Some(tg::authorization::Subject::Sync(sync.clone())) => Some((
				sync.clone().into(),
				tg::authorization::Permission::Sync(
					tg::authorization::permission::sync::Permission::Read,
				),
				None,
			)),
			_ => None,
		};
		let source = source.map(|(resource, permission, subject)| {
			(
				resource,
				permission,
				subject.or_else(|| self.token_subject.clone()),
			)
		});
		let retry = read.clone();
		let (depth, next_depth, continuation, neighbors) = match read {
			Read::DescendantChecks(checks) => {
				let values = output.into_bools()?;
				self.apply_checks(state, checks, values);

				return Ok(());
			},
			Read::Member {
				depth,
				member,
				read,
				..
			} => {
				return self.apply_member(state, retry, depth, member, &read, output);
			},
			Read::ObjectChildren { depth, object, .. } => {
				let (after, children) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::ObjectChildren {
					after: Some(after),
					depth,
					object,
				});
				let permission = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				);
				let neighbors = children
					.into_iter()
					.map(|child| (child, permission, None))
					.collect();

				(depth, depth + 1, continuation, neighbors)
			},
			Read::CreatorProcesses {
				creator,
				depth,
				permission,
				..
			} => {
				let (after, processes) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::CreatorProcesses {
					after: Some(after),
					creator,
					depth,
					permission,
				});
				let permissions = principal_process_permissions(permission);
				let mut neighbors = Vec::with_capacity(permissions.len() * processes.len());
				for process in processes {
					for permission in permissions {
						neighbors.push((
							process.clone(),
							tg::authorization::Permission::Process(*permission),
							None,
						));
					}
				}

				(depth, depth + 1, continuation, neighbors)
			},
			Read::CreatorSandboxes {
				creator,
				depth,
				permission,
				..
			} => {
				let (after, sandboxes) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::CreatorSandboxes {
					after: Some(after),
					creator,
					depth,
					permission,
				});
				let permissions = principal_sandbox_permissions(permission);
				let mut neighbors = Vec::with_capacity(permissions.len() * sandboxes.len());
				for sandbox in sandboxes {
					for permission in permissions {
						neighbors.push((
							sandbox.clone(),
							tg::authorization::Permission::Sandbox(*permission),
							None,
						));
					}
				}

				(depth, depth + 1, continuation, neighbors)
			},
			Read::OwnerProcesses {
				depth,
				owner,
				permission,
				..
			} => {
				let (after, processes) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::OwnerProcesses {
					after: Some(after),
					depth,
					owner,
					permission,
				});
				let permissions = principal_process_permissions(permission);
				let mut neighbors = Vec::with_capacity(permissions.len() * processes.len());
				for process in processes {
					for permission in permissions {
						neighbors.push((
							process.clone(),
							tg::authorization::Permission::Process(*permission),
							None,
						));
					}
				}

				(depth, depth + 1, continuation, neighbors)
			},
			Read::OwnerSandboxes {
				depth,
				owner,
				permission,
				..
			} => {
				let (after, sandboxes) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::OwnerSandboxes {
					after: Some(after),
					depth,
					owner,
					permission,
				});
				let permissions = principal_sandbox_permissions(permission);
				let mut neighbors = Vec::with_capacity(permissions.len() * sandboxes.len());
				for sandbox in sandboxes {
					for permission in permissions {
						neighbors.push((
							sandbox.clone(),
							tg::authorization::Permission::Sandbox(*permission),
							None,
						));
					}
				}

				(depth, depth + 1, continuation, neighbors)
			},
			Read::ProcessChildren {
				depth,
				permission,
				process,
				..
			} => {
				let (after, children) = output.into_ids()?;
				let continuation = after.map(|after| DescendantTask::ProcessChildren {
					after: Some(after),
					depth,
					permission,
					process,
				});
				let permissions = process_child_permissions(permission);
				let neighbors = children
					.into_iter()
					.flat_map(|child| {
						permissions.iter().map(move |permission| {
							(
								child.clone(),
								tg::authorization::Permission::Process(*permission),
								None,
							)
						})
					})
					.collect();

				(depth, depth + 1, continuation, neighbors)
			},
			Read::ProcessObjectChildren {
				depth,
				permission,
				process,
				..
			} => {
				let (after, objects) = output.into_process_objects()?;
				let kinds = process_object_kinds(permission);
				// Keep each permission's candidates within the page size.
				for permission in [
					tg::authorization::permission::object::Permission::Subtree,
					tg::authorization::permission::object::Permission::Node,
				] {
					let candidates = objects
						.iter()
						.filter(|(_, kind)| kinds.contains(kind))
						.map(|(object, kind)| {
							Self::process_object_candidate(
								&process,
								permission,
								object.clone(),
								*kind,
								true,
							)
						})
						.collect();
					self.queue_candidates(
						depth,
						candidates,
						DescendantFallback::None,
						source.clone().unwrap(),
					);
				}
				// Reachability alone exposes only permissions actually held by the process on each descendant.
				for (object, kind) in &objects {
					if kinds.contains(kind) {
						self.queue_process_object_descendants(
							state,
							depth + 1,
							object.clone(),
							source.clone().unwrap(),
						);
					}
				}
				let fallback = after.map_or(DescendantFallback::None, |after| {
					DescendantFallback::ProcessObjects {
						after: Some(after),
						permission,
						process,
					}
				});
				self.queue_fallback(depth, fallback);

				return Ok(());
			},
			Read::ProcessObjectDescendants {
				after: _,
				depth,
				object,
				source,
				..
			} => {
				let (after, children) = output.into_ids()?;
				let process = tg::process::Id::try_from(source.0.clone())?;
				for permission in [
					tg::authorization::permission::object::Permission::Subtree,
					tg::authorization::permission::object::Permission::Node,
				] {
					let candidates =
						children
							.iter()
							.map(|child| {
								let covering =
									if permission
										== tg::authorization::permission::object::Permission::Node
									{
										vec![tg::authorization::permission::object::Permission::Subtree,permission]
									} else {
										vec![permission]
									};
								let proofs = covering
									.into_iter()
									.map(|permission| {
										vec![crate::Check::ProcessObjectPermission {
											object: child.clone().try_into().unwrap(),
											permission,
											process: process.clone(),
										}]
									})
									.collect();
								DescendantCandidate {
									edges: 1,
									neighbor: (
										child.clone(),
										tg::authorization::Permission::Object(permission),
										None,
									),
									proofs,
								}
							})
							.collect();
					self.queue_candidates(
						depth,
						candidates,
						DescendantFallback::None,
						source.clone(),
					);
				}
				for child in children {
					self.queue_process_object_descendants(
						state,
						depth + 1,
						child.try_into()?,
						source.clone(),
					);
				}
				if let Some(after) = after {
					self.queues.entry(depth).or_default().push_back(
						DescendantTask::ProcessObjectDescendants {
							after: Some(after),
							depth,
							object,
							source,
						},
					);
				}
				return Ok(());
			},
			Read::SubjectPermissions { depth, subject, .. } => {
				let (after, permissions) = output.into_permissions()?;
				let sync = matches!(subject, tg::authorization::Subject::Sync(_));
				let continuation = after.map(|after| DescendantTask::SubjectPermissions {
					after: Some(after),
					depth,
					subject,
				});
				let neighbors = permissions
					.into_iter()
					.filter(|permission| !sync || permission.permission.is_read_like())
					.map(|permission| (permission.resource, permission.permission, None))
					.collect();

				(depth, depth, continuation, neighbors)
			},
			Read::AncestorChecks(_)
			| Read::AncestorNode { .. }
			| Read::GroupMembers { .. }
			| Read::ObjectParents { .. }
			| Read::Delegation { .. }
			| Read::OrganizationMembers { .. }
			| Read::Process { .. }
			| Read::ProcessObjects { .. }
			| Read::ProcessParents { .. }
			| Read::Resolve { .. }
			| Read::SubtreeObjectChildren { .. }
			| Read::SubtreeProcessChildren { .. } => {
				return Err(tg::error!(
					"received a non-descendant read for a descendant search"
				));
			},
		};
		for (resource, permission, subject) in neighbors {
			let key = (
				resource,
				permission,
				subject.or_else(|| self.token_subject.clone()),
			);
			if let Some(source) = &source {
				state.add_verification_dependency(source, key.clone());
			} else {
				state.verify_ancestor_or_descendant(key.clone());
			}
			if self.visited.contains(&key) || next_depth > self.config.max_depth {
				continue;
			}
			if !state.descendant_budget.add(1, 1, next_depth) {
				self.exhausted = true;
				self.requeue_read(retry)?;

				return Ok(());
			}
			self.visited.insert(key.clone());
			self.queues
				.entry(next_depth)
				.or_default()
				.push_back(DescendantTask::Node {
					depth: next_depth,
					key,
				});
		}
		if let Some(continuation) = continuation {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(continuation);
		}

		Ok(())
	}

	fn apply_checks(&mut self, state: &mut State, checks: DescendantChecks, values: Vec<bool>) {
		debug_assert_eq!(checks.candidates.len(), values.len());
		for (candidate, value) in std::iter::zip(&checks.candidates, values) {
			if !value {
				continue;
			}
			let neighbor = candidate.neighbor.clone();
			if !self.visited.contains(&neighbor) && checks.depth < self.config.max_depth {
				if !state
					.descendant_budget
					.add(candidate.edges, 1, checks.depth + 1)
				{
					self.exhausted = true;
					self.queues
						.entry(checks.depth)
						.or_default()
						.push_front(DescendantTask::Checks(checks));

					return;
				}
				self.visited.insert(neighbor.clone());
				self.queues
					.entry(checks.depth + 1)
					.or_default()
					.push_back(DescendantTask::Node {
						depth: checks.depth + 1,
						key: neighbor.clone(),
					});
			}
			state.add_verification_dependency(&checks.source, neighbor);
			for key in state.verification_changes_since(&mut self.verification_revision) {
				self.unresolved.remove(&key);
			}
			if self.unresolved.is_empty() {
				break;
			}
		}
		self.queue_fallback(checks.depth, checks.fallback);
	}

	fn queue_candidates(
		&mut self,
		depth: usize,
		mut candidates: Vec<DescendantCandidate>,
		fallback: DescendantFallback,
		mut source: Key,
	) {
		source.2 = source.2.or_else(|| self.token_subject.clone());
		for candidate in &mut candidates {
			candidate.neighbor.2 = candidate
				.neighbor
				.2
				.clone()
				.or_else(|| self.token_subject.clone());
		}

		if candidates.len() > self.config.page_size {
			self.queue_fallback(depth, fallback);

			return;
		}
		let candidates = candidates
			.into_iter()
			.filter(|candidate| {
				self.unresolved.iter().any(|target| {
					target.0 == candidate.neighbor.0 && candidate.neighbor.1.implies(target.1)
				})
			})
			.collect::<Vec<_>>();
		if candidates.is_empty() {
			self.queue_fallback(depth, fallback);

			return;
		}
		let checks = DescendantChecks {
			candidates,
			depth,
			fallback,
			source,
		};
		self.queues
			.entry(depth)
			.or_default()
			.push_back(DescendantTask::Checks(checks));
	}

	fn queue_fallback(&mut self, depth: usize, fallback: DescendantFallback) {
		let task = match fallback {
			DescendantFallback::None => return,
			DescendantFallback::ObjectChildren { object } => DescendantTask::ObjectChildren {
				after: None,
				depth,
				object,
			},
			DescendantFallback::ProcessChildren {
				permission,
				process,
			} => DescendantTask::ProcessChildren {
				after: None,
				depth,
				permission,
				process,
			},
			DescendantFallback::ProcessObjects {
				after,
				permission,
				process,
			} => DescendantTask::ProcessObjectChildren {
				after,
				depth,
				permission,
				process,
			},
		};
		self.queues.entry(depth).or_default().push_back(task);
	}

	fn apply_member(
		&mut self,
		state: &mut State,
		retry: Read,
		depth: usize,
		member: tg::Id,
		read: &MemberRead,
		output: ReadOutput,
	) -> tg::Result<()> {
		let member_subject = subject_for_member(member.clone())?;
		let (continuation, containers) = match read {
			MemberRead::Groups { .. } => {
				let (after, groups) = output.into_member_groups()?;
				let continuation = after.map(|after| DescendantTask::Member {
					depth,
					member,
					read: MemberRead::Groups { after: Some(after) },
				});
				let containers = groups
					.into_iter()
					.map(tg::authorization::Subject::Group)
					.collect::<Vec<_>>();

				(continuation, containers)
			},
			MemberRead::Organizations { .. } => {
				let (after, organizations) = output.into_member_organizations()?;
				let continuation = after.map(|after| DescendantTask::Member {
					depth,
					member,
					read: MemberRead::Organizations { after: Some(after) },
				});
				let containers = organizations
					.into_iter()
					.map(tg::authorization::Subject::Organization)
					.collect::<Vec<_>>();

				(continuation, containers)
			},
		};
		let next_depth = depth + 1;
		for container in containers {
			let edge_known = state.has_membership_dependency(
				&member_subject,
				&container,
				self.token_subject.as_ref(),
			);
			if !edge_known && !state.descendant_budget.add_edge() {
				self.exhausted = true;
				self.requeue_read(retry)?;

				return Ok(());
			}
			state.add_membership_dependency(
				&member_subject,
				container.clone(),
				self.token_subject.as_ref(),
			);
			if self.visited_subjects.contains(&container) || next_depth > self.config.max_depth {
				continue;
			}
			if !state.descendant_budget.add_node(next_depth) {
				self.exhausted = true;
				self.requeue_read(retry)?;

				return Ok(());
			}
			self.visited_subjects.insert(container.clone());
			self.queues
				.entry(next_depth)
				.or_default()
				.push_back(DescendantTask::Subject {
					depth: next_depth,
					subject: container,
				});
		}
		if let Some(continuation) = continuation {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(continuation);
		}

		Ok(())
	}

	#[must_use]
	pub(super) fn finish(&mut self, state: &mut State) -> Outcome {
		if self.unresolved.is_empty() {
			return Outcome::Verified;
		}
		if !self.complete || self.exhausted {
			return Outcome::Exhausted;
		}
		for key in std::mem::take(&mut self.unresolved) {
			state.deny_ancestor_or_descendant(&key);
		}

		Outcome::Denied
	}

	pub(super) fn reset_visited_if_complete(&mut self) {
		if self.queues.is_empty() && !self.exhausted {
			self.visited.clear();
			self.visited_process_objects.clear();
		}
	}

	fn expand_node(&mut self, state: &mut State, depth: usize, key: Key) {
		if !self.visited.contains(&key) {
			if !state.descendant_budget.add_node(depth) {
				self.exhausted = true;
				self.queues
					.entry(depth)
					.or_default()
					.push_front(DescendantTask::Node { depth, key });

				return;
			}
			self.visited.insert(key.clone());
		}
		debug_assert!(state.is_verified(&key));
		for key in state.verification_changes_since(&mut self.verification_revision) {
			self.unresolved.remove(&key);
		}
		if self.exhausted {
			return;
		}
		let (resource, permission, _) = key.clone();
		if !matches!(permission, tg::authorization::Permission::Object(_))
			&& depth < self.config.max_depth
		{
			self.queues
				.entry(depth + 1)
				.or_default()
				.push_back(DescendantTask::NodeImplications {
					depth: depth + 1,
					key: key.clone(),
				});
		}
		// Walk to the processes and sandboxes that the principal created or owns, when the permission on the principal confers authority over them.
		let confers = crate::write_permission_for_resource(&resource).ok() == Some(permission)
			|| crate::principal_read_permission_for_resource(&resource) == Some(permission);
		if confers && let Some(owner) = principal_for_resource(&resource) {
			let queue = self.queues.entry(depth).or_default();
			queue.push_back(DescendantTask::CreatorProcesses {
				after: None,
				creator: owner.clone(),
				depth,
				permission,
			});
			queue.push_back(DescendantTask::CreatorSandboxes {
				after: None,
				creator: owner.clone(),
				depth,
				permission,
			});
			queue.push_back(DescendantTask::OwnerProcesses {
				after: None,
				depth,
				owner: owner.clone(),
				permission,
			});
			queue.push_back(DescendantTask::OwnerSandboxes {
				after: None,
				depth,
				owner,
				permission,
			});
		}

		match permission {
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			) => {
				let Ok(object) = tg::object::Id::try_from(resource) else {
					self.exhausted = true;
					return;
				};
				let fallback = DescendantFallback::ObjectChildren {
					object: object.clone(),
				};
				if self.unresolved.len() <= self.config.page_size {
					let targets = self.unresolved.iter().cloned().collect::<Vec<_>>();
					self.queue_object_checks(depth, &object, &targets, fallback);
				} else {
					self.queue_fallback(depth, fallback);
				}
			},
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			)
			| tg::authorization::Permission::Sandbox(_) => {},
			tg::authorization::Permission::Process(permission) => {
				let Ok(process) = tg::process::Id::try_from(resource.clone()) else {
					self.exhausted = true;
					return;
				};
				let parent = (
					resource,
					tg::authorization::Permission::Process(
						tg::authorization::permission::process::Permission::Parent,
					),
					key.2.clone(),
				);
				if permission != tg::authorization::permission::process::Permission::Parent
					&& !self.visited.contains(&parent)
				{
					self.complete = false;
				}
				let traverses_children = process_traverses_children(permission);
				if traverses_children {
					let fallback = DescendantFallback::ProcessChildren {
						permission,
						process: process.clone(),
					};
					if self.unresolved.len() <= self.config.page_size {
						let targets = self.unresolved.iter().cloned().collect::<Vec<_>>();
						self.queue_process_checks(depth, &process, permission, &targets, fallback);
					} else {
						self.queue_fallback(depth, fallback);
					}
				}
				if !process_object_kinds(permission).is_empty() {
					let fallback = DescendantFallback::ProcessObjects {
						after: None,
						permission,
						process: process.clone(),
					};
					if self.unresolved.len() <= self.config.page_size {
						let targets = self.unresolved.iter().cloned().collect::<Vec<_>>();
						self.queue_process_object_checks(
							depth, &process, permission, &targets, fallback,
						);
					} else {
						self.queue_fallback(depth, fallback);
					}
				}
			},
			tg::authorization::Permission::Sync(
				tg::authorization::permission::sync::Permission::Read,
			) => {
				let Ok(sync) = tg::sync::Id::try_from(resource) else {
					self.exhausted = true;
					return;
				};
				self.queues.entry(depth).or_default().push_back(
					DescendantTask::SubjectPermissions {
						after: None,
						depth: depth + 1,
						subject: tg::authorization::Subject::Sync(sync),
					},
				);
			},
			tg::authorization::Permission::Group(_)
			| tg::authorization::Permission::Organization(_)
			| tg::authorization::Permission::Secret(_)
			| tg::authorization::Permission::Tag(_)
			| tg::authorization::Permission::User(_) => self.complete = false,
		}
	}

	fn expand_node_implications(&mut self, state: &mut State, depth: usize, key: Key) {
		let implied = crate::permissions_implied_by(key.1)
			.into_iter()
			.rev()
			.filter(|permission| *permission != key.1)
			.map(|permission| (key.0.clone(), permission, key.2.clone()))
			.filter(|key| !self.visited.contains(key))
			.collect::<Vec<_>>();
		if !state
			.descendant_budget
			.add(implied.len(), implied.len(), depth)
		{
			self.exhausted = true;
			self.queues
				.entry(depth)
				.or_default()
				.push_front(DescendantTask::NodeImplications { depth, key });

			return;
		}
		for key in implied {
			self.visited.insert(key.clone());
			self.queues
				.entry(depth)
				.or_default()
				.push_back(DescendantTask::Node { depth, key });
		}
	}

	fn queue_object_checks(
		&mut self,
		depth: usize,
		object: &tg::object::Id,
		targets: &[Key],
		fallback: DescendantFallback,
	) {
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let candidates = targets
			.iter()
			.filter(|target| matches!(target.1, tg::authorization::Permission::Object(_)))
			.filter_map(|target| tg::object::Id::try_from(target.0.clone()).ok())
			.collect::<std::collections::BTreeSet<_>>()
			.into_iter()
			.filter(|child| child != object)
			.map(|child| {
				let check = crate::Check::ObjectChild {
					child: child.clone(),
					parent: object.clone(),
				};
				DescendantCandidate {
					edges: 1,
					neighbor: (tg::Id::from(child), permission, None),
					proofs: vec![vec![check]],
				}
			})
			.collect();
		let source = (
			object.clone().into(),
			permission,
			self.token_subject.clone(),
		);
		self.queue_candidates(depth, candidates, fallback, source);
	}

	fn queue_process_checks(
		&mut self,
		depth: usize,
		process: &tg::process::Id,
		permission: tg::authorization::permission::process::Permission,
		targets: &[Key],
		fallback: DescendantFallback,
	) {
		let mut candidates = Vec::new();
		let targets = targets
			.iter()
			.filter_map(|target| {
				let tg::authorization::Permission::Process(permission) = target.1 else {
					return None;
				};
				let process = tg::process::Id::try_from(target.0.clone()).ok()?;

				Some((process, permission))
			})
			.collect::<std::collections::BTreeSet<_>>();
		for (child, target) in targets {
			if &child == process {
				continue;
			}
			for permission in process_child_permissions(permission) {
				if !permission.implies(target) {
					continue;
				}
				let check = crate::Check::ProcessChild {
					child: child.clone(),
					parent: process.clone(),
				};
				let permission = tg::authorization::Permission::Process(permission);
				candidates.push(DescendantCandidate {
					edges: 1,
					neighbor: (tg::Id::from(child.clone()), permission, None),
					proofs: vec![vec![check]],
				});
			}
		}
		let source = (
			process.clone().into(),
			tg::authorization::Permission::Process(permission),
			self.token_subject.clone(),
		);
		self.queue_candidates(depth, candidates, fallback, source);
	}

	fn queue_process_object_checks(
		&mut self,
		depth: usize,
		process: &tg::process::Id,
		permission: tg::authorization::permission::process::Permission,
		targets: &[Key],
		fallback: DescendantFallback,
	) {
		let mut candidates = Vec::new();
		for target in targets {
			let tg::authorization::Permission::Object(target_permission) = target.1 else {
				continue;
			};
			let Ok(object) = tg::object::Id::try_from(target.0.clone()) else {
				continue;
			};
			for kind in process_object_kinds(permission) {
				// Preserve subtree proofs even when only the object node is requested.
				for permission in [
					tg::authorization::permission::object::Permission::Subtree,
					tg::authorization::permission::object::Permission::Node,
				] {
					if !permission.implies(target_permission) {
						continue;
					}
					let candidate = Self::process_object_candidate(
						process,
						permission,
						object.clone(),
						kind,
						false,
					);
					candidates.push(candidate);
				}
			}
		}
		let source = (
			process.clone().into(),
			tg::authorization::Permission::Process(permission),
			self.token_subject.clone(),
		);
		self.queue_candidates(depth, candidates, fallback, source);
	}

	fn queue_process_object_descendants(
		&mut self,
		state: &mut State,
		depth: usize,
		object: tg::object::Id,
		source: Key,
	) {
		if !self
			.visited_process_objects
			.insert((source.clone(), object.clone()))
		{
			return;
		}
		if depth > self.config.max_depth {
			return;
		}
		if !state.descendant_budget.add(1, 1, depth) {
			self.exhausted = true;
			return;
		}
		self.queues
			.entry(depth)
			.or_default()
			.push_back(DescendantTask::ProcessObjectDescendants {
				after: None,
				depth,
				object,
				source,
			});
	}

	fn process_object_candidate(
		process: &tg::process::Id,
		permission: tg::authorization::permission::object::Permission,
		object: tg::object::Id,
		kind: tangram_index::process::object::Kind,
		relationship_is_known: bool,
	) -> DescendantCandidate {
		let covering_permissions = match permission {
			tg::authorization::permission::object::Permission::Node => vec![
				tg::authorization::permission::object::Permission::Subtree,
				tg::authorization::permission::object::Permission::Node,
			],
			tg::authorization::permission::object::Permission::Subtree => {
				vec![tg::authorization::permission::object::Permission::Subtree]
			},
		};
		let proofs = covering_permissions
			.into_iter()
			.map(|covering_permission| {
				let mut proof = Vec::new();
				if !relationship_is_known {
					proof.push(crate::Check::ProcessObject {
						kind,
						object: object.clone(),
						process: process.clone(),
					});
				}
				proof.push(crate::Check::ProcessObjectPermission {
					object: object.clone(),
					permission: covering_permission,
					process: process.clone(),
				});

				proof
			})
			.collect();
		let permission = tg::authorization::Permission::Object(permission);
		DescendantCandidate {
			edges: 2,
			neighbor: (tg::Id::from(object), permission, None),
			proofs,
		}
	}

	fn expand_subject(
		&mut self,
		state: &mut State,
		depth: usize,
		subject: tg::authorization::Subject,
	) {
		if !self.visited_subjects.contains(&subject) {
			if !state.descendant_budget.add_node(depth) {
				self.exhausted = true;
				self.queues
					.entry(depth)
					.or_default()
					.push_front(DescendantTask::Subject { depth, subject });

				return;
			}
			self.visited_subjects.insert(subject.clone());
		}
		self.queues
			.entry(depth)
			.or_default()
			.push_back(DescendantTask::SubjectPermissions {
				after: None,
				depth,
				subject: subject.clone(),
			});
		let member = match subject {
			tg::authorization::Subject::Group(group) => Some(tg::Id::from(group)),
			tg::authorization::Subject::User(user) => Some(tg::Id::from(user)),
			tg::authorization::Subject::Organization(_)
			| tg::authorization::Subject::Process(_)
			| tg::authorization::Subject::Public
			| tg::authorization::Subject::Root
			| tg::authorization::Subject::Runner(_)
			| tg::authorization::Subject::Sandbox(_)
			| tg::authorization::Subject::Sync(_)
			| tg::authorization::Subject::Tag(_) => None,
		};
		let Some(member) = member else {
			return;
		};
		for read in [
			MemberRead::Groups { after: None },
			MemberRead::Organizations { after: None },
		] {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(DescendantTask::Member {
					depth,
					member: member.clone(),
					read,
				});
		}
	}

	fn requeue_read(&mut self, read: Read) -> tg::Result<()> {
		let (depth, task) = match read {
			Read::DescendantChecks(checks) => (checks.depth, DescendantTask::Checks(checks)),
			Read::Member {
				depth,
				member,
				read,
				..
			} => (
				depth,
				DescendantTask::Member {
					depth,
					member,
					read,
				},
			),
			Read::ObjectChildren {
				after,
				depth,
				object,
				..
			} => (
				depth,
				DescendantTask::ObjectChildren {
					after,
					depth,
					object,
				},
			),
			Read::CreatorProcesses {
				after,
				creator,
				depth,
				permission,
				..
			} => (
				depth,
				DescendantTask::CreatorProcesses {
					after,
					creator,
					depth,
					permission,
				},
			),
			Read::CreatorSandboxes {
				after,
				creator,
				depth,
				permission,
				..
			} => (
				depth,
				DescendantTask::CreatorSandboxes {
					after,
					creator,
					depth,
					permission,
				},
			),
			Read::OwnerProcesses {
				after,
				depth,
				owner,
				permission,
				..
			} => (
				depth,
				DescendantTask::OwnerProcesses {
					after,
					depth,
					owner,
					permission,
				},
			),
			Read::OwnerSandboxes {
				after,
				depth,
				owner,
				permission,
				..
			} => (
				depth,
				DescendantTask::OwnerSandboxes {
					after,
					depth,
					owner,
					permission,
				},
			),
			Read::ProcessChildren {
				after,
				depth,
				permission,
				process,
				..
			} => (
				depth,
				DescendantTask::ProcessChildren {
					after,
					depth,
					permission,
					process,
				},
			),
			Read::ProcessObjectChildren {
				after,
				depth,
				permission,
				process,
				..
			} => (
				depth,
				DescendantTask::ProcessObjectChildren {
					after,
					depth,
					permission,
					process,
				},
			),
			Read::ProcessObjectDescendants {
				after,
				depth,
				object,
				source,
				..
			} => (
				depth,
				DescendantTask::ProcessObjectDescendants {
					after,
					depth,
					object,
					source,
				},
			),
			Read::SubjectPermissions {
				after,
				depth,
				subject,
				..
			} => (
				depth,
				DescendantTask::SubjectPermissions {
					after,
					depth,
					subject,
				},
			),
			Read::AncestorChecks(_)
			| Read::AncestorNode { .. }
			| Read::GroupMembers { .. }
			| Read::ObjectParents { .. }
			| Read::Delegation { .. }
			| Read::OrganizationMembers { .. }
			| Read::Process { .. }
			| Read::ProcessObjects { .. }
			| Read::ProcessParents { .. }
			| Read::Resolve { .. }
			| Read::SubtreeObjectChildren { .. }
			| Read::SubtreeProcessChildren { .. } => {
				return Err(tg::error!(
					"received a non-descendant read for a descendant search"
				));
			},
		};
		self.queues.entry(depth).or_default().push_front(task);

		Ok(())
	}
}

fn process_child_permissions(
	permission: tg::authorization::permission::process::Permission,
) -> Vec<tg::authorization::permission::process::Permission> {
	if permission == tg::authorization::permission::process::Permission::Parent {
		vec![permission]
	} else {
		vec![permission, super::process_node_permission(permission)]
	}
}

fn process_object_kinds(
	permission: tg::authorization::permission::process::Permission,
) -> Vec<tangram_index::process::object::Kind> {
	[
		tangram_index::process::object::Kind::Command,
		tangram_index::process::object::Kind::Error,
		tangram_index::process::object::Kind::Log,
		tangram_index::process::object::Kind::Output,
	]
	.into_iter()
	.filter(|kind| permission.implies(crate::process_object_permission(*kind)))
	.collect()
}

fn process_traverses_children(
	permission: tg::authorization::permission::process::Permission,
) -> bool {
	matches!(
		permission,
		tg::authorization::permission::process::Permission::Parent
			| tg::authorization::permission::process::Permission::Subtree
			| tg::authorization::permission::process::Permission::SubtreeCommandObjects
			| tg::authorization::permission::process::Permission::SubtreeErrorObjects
			| tg::authorization::permission::process::Permission::SubtreeLogObjects
			| tg::authorization::permission::process::Permission::SubtreeOutputObjects
	)
}

fn subject_for_member(member: tg::Id) -> tg::Result<tg::authorization::Subject> {
	match member.kind() {
		tg::id::Kind::Group => Ok(tg::authorization::Subject::Group(member.try_into()?)),
		tg::id::Kind::User => Ok(tg::authorization::Subject::User(member.try_into()?)),
		_ => Err(tg::error!("invalid verification membership subject")),
	}
}

fn inherent_sources(principal: &tg::Principal) -> Vec<Key> {
	match principal {
		tg::Principal::Process(process) => {
			crate::permissions_implied_by(tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Parent,
			))
			.into_iter()
			.map(|permission| (tg::Id::from(process.clone()), permission, None))
			.collect()
		},
		tg::Principal::Sandbox(sandbox) => vec![
			(
				tg::Id::from(sandbox.clone()),
				tg::authorization::Permission::Sandbox(
					tg::authorization::permission::sandbox::Permission::Node,
				),
				None,
			),
			(
				tg::Id::from(sandbox.clone()),
				tg::authorization::Permission::Sandbox(
					tg::authorization::permission::sandbox::Permission::Parent,
				),
				None,
			),
		],
		tg::Principal::User(user) => {
			crate::permissions_implied_by(tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Admin,
			))
			.into_iter()
			.map(|permission| (tg::Id::from(user.clone()), permission, None))
			.collect()
		},
		tg::Principal::Anonymous
		| tg::Principal::Group(_)
		| tg::Principal::Organization(_)
		| tg::Principal::Root
		| tg::Principal::Runner(_) => Vec::new(),
	}
}

#[must_use]
fn principal_for_resource(resource: &tg::Id) -> Option<tg::Principal> {
	match resource.kind() {
		tg::id::Kind::Group => tg::group::Id::try_from(resource.clone())
			.ok()
			.map(tg::Principal::Group),
		tg::id::Kind::Organization => tg::organization::Id::try_from(resource.clone())
			.ok()
			.map(tg::Principal::Organization),
		tg::id::Kind::Process => tg::process::Id::try_from(resource.clone())
			.ok()
			.map(tg::Principal::Process),
		tg::id::Kind::Sandbox => tg::sandbox::Id::try_from(resource.clone())
			.ok()
			.map(tg::Principal::Sandbox),
		tg::id::Kind::User => tg::user::Id::try_from(resource.clone())
			.ok()
			.map(tg::Principal::User),
		_ => None,
	}
}

fn principal_process_permissions(
	permission: tg::authorization::Permission,
) -> &'static [tg::authorization::permission::process::Permission] {
	if crate::is_principal_read_permission(permission) {
		&[
			tg::authorization::permission::process::Permission::Subtree,
			tg::authorization::permission::process::Permission::SubtreeCommandObjects,
			tg::authorization::permission::process::Permission::SubtreeErrorObjects,
			tg::authorization::permission::process::Permission::SubtreeLogObjects,
			tg::authorization::permission::process::Permission::SubtreeOutputObjects,
		]
	} else {
		&[tg::authorization::permission::process::Permission::Parent]
	}
}

fn principal_sandbox_permissions(
	permission: tg::authorization::Permission,
) -> &'static [tg::authorization::permission::sandbox::Permission] {
	if crate::is_principal_read_permission(permission) {
		&[tg::authorization::permission::sandbox::Permission::Node]
	} else {
		&[
			tg::authorization::permission::sandbox::Permission::Node,
			tg::authorization::permission::sandbox::Permission::Parent,
		]
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn exceeding_the_depth_limit_does_not_exhaust_the_search() {
		let config = crate::SearchConfig {
			max_depth: 1,
			..Default::default()
		};
		let mut state = State {
			descendant_budget: super::super::Budget::new(config, 1),
			..Default::default()
		};
		let target = key(0);
		let mut search = Search::new(
			config,
			&tg::Principal::Anonymous,
			&mut state,
			vec![target],
			&[],
		);
		let deep_parent = key(1);
		let deep_child = key(2);
		let read = Read::ObjectChildren {
			after: None,
			depth: 1,
			limit: 1,
			object: object(&deep_parent),
		};
		let output = ReadOutput::Ids {
			ids: vec![deep_child.0],
			next: None,
		};
		search.apply(&mut state, read, output).unwrap();
		assert!(!search.exhausted);
		assert_eq!(state.descendant_budget.nodes, 0);

		let shallow_parent = key(3);
		let shallow_child = key(4);
		state.verify_ancestor_or_descendant(shallow_parent.clone());
		let read = Read::ObjectChildren {
			after: None,
			depth: 0,
			limit: 1,
			object: object(&shallow_parent),
		};
		let output = ReadOutput::Ids {
			ids: vec![shallow_child.0],
			next: None,
		};
		search.apply(&mut state, read, output).unwrap();
		let reads = search.take_reads(&mut state, 1);

		assert!(!search.exhausted);
		assert!(matches!(reads.as_slice(), [Read::DescendantChecks(_)]));
	}

	#[test]
	fn a_checks_shortcut_queues_the_fallback_for_later_targets() {
		let config = crate::SearchConfig::default();
		let mut state = State::default();
		let source = key(0);
		let first = key(1);
		let second = key(2);
		state.verify_ancestor_or_descendant(source.clone());
		let mut search = Search::new(
			config,
			&tg::Principal::Anonymous,
			&mut state,
			vec![first.clone()],
			&[],
		);
		search
			.queues
			.entry(0)
			.or_default()
			.push_back(DescendantTask::Node {
				depth: 0,
				key: source.clone(),
			});
		let reads = search.take_reads(&mut state, 1);
		let [read @ Read::DescendantChecks(_)] = reads.as_slice() else {
			panic!("expected a checks read");
		};
		let output = ReadOutput::Bools(vec![true]);
		search.apply(&mut state, read.clone(), output).unwrap();
		assert!(state.is_verified(&first));

		search.add_targets(config, vec![second.clone()]);
		loop {
			let reads = search.take_reads(&mut state, 1);
			let Some(read) = reads.into_iter().next() else {
				break;
			};
			let output = match &read {
				Read::DescendantChecks(checks) => {
					ReadOutput::Bools(vec![false; checks.candidates.len()])
				},
				Read::ObjectChildren { object, .. } if *object == self::object(&source) => {
					ReadOutput::Ids {
						ids: vec![first.0.clone(), second.0.clone()],
						next: None,
					}
				},
				Read::ObjectChildren { .. } => ReadOutput::Ids {
					ids: Vec::new(),
					next: None,
				},
				_ => panic!("unexpected read"),
			};
			search.apply(&mut state, read, output).unwrap();
		}

		assert!(state.is_verified(&second));
	}

	fn key(value: u8) -> Key {
		let resource = tg::Id::from(tg::object::Id::new(
			tg::object::Kind::Blob,
			&vec![value].into(),
		));
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);

		(resource, permission, None)
	}

	fn object(key: &Key) -> tg::object::Id {
		tg::object::Id::try_from(key.0.clone()).unwrap()
	}
}
