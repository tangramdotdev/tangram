use {
	super::{
		AncestorCandidate, AncestorChecks, AncestorNodeFacts, AncestorNodeRead, DelegationRead,
		Key, Outcome, Read, ReadOutput, State,
	},
	std::{
		collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
		sync::Arc,
	},
	tangram_client::prelude::*,
};

enum AncestorTask {
	Checks(AncestorChecks),
	Delegation {
		after: Option<Vec<u8>>,
		dependent: Key,
		depth: usize,
		read: DelegationRead,
		resource: tg::Id,
	},
	GroupMembers {
		after: Option<Vec<u8>>,
		dependent: Key,
		depth: usize,
		group: tg::group::Id,
	},
	Node {
		depth: usize,
		key: Key,
	},
	NodeRead {
		depth: usize,
		key: Key,
		read: AncestorNodeRead,
	},
	ObjectParents {
		after: Option<Vec<u8>>,
		dependent: Key,
		depth: usize,
		object: tg::object::Id,
	},
	OrganizationMembers {
		after: Option<Vec<u8>>,
		dependent: Key,
		depth: usize,
		organization: tg::organization::Id,
	},
	ProcessParents {
		after: Option<Vec<u8>>,
		dependent: Key,
		depth: usize,
		permission: tg::authorization::permission::process::Permission,
		process: tg::process::Id,
	},

	Subject {
		dependent: Key,
		depth: usize,
		subject: tg::authorization::Subject,
	},
}

struct PendingAncestorNode {
	facts: AncestorNodeFacts,
	remaining: usize,
}

struct MembershipPage {
	container: tg::authorization::Subject,
	continuation: Option<AncestorTask>,
	members: Vec<tg::Id>,
}

pub(super) struct Search {
	verification_revision: usize,
	config: crate::batch::SearchConfig,
	incomplete_nodes: HashSet<tg::Id>,
	delegation_search_started: bool,
	dormant: HashMap<Key, Vec<AncestorTask>>,
	guarded: HashMap<Key, Vec<(Key, Key, usize)>>,
	guarded_delegations: HashMap<Key, Vec<(Key, usize)>>,
	pub(super) incomplete: HashSet<Key>,
	// Reference counting prunes acyclic stale branches; cycles remain live conservatively.
	live_references: HashMap<Key, usize>,
	node_checks_started: HashSet<Key>,
	pending_nodes: HashMap<tg::Id, PendingAncestorNode>,
	principal: tg::Principal,
	queues: BTreeMap<usize, VecDeque<AncestorTask>>,
	grant_subject: Option<tg::authorization::Subject>,
	grants: Vec<tg::authorization::Grant>,
	unresolved: HashSet<Key>,
	visited: HashSet<Key>,
	visited_delegations: HashSet<(Key, tg::Id)>,
	visited_subjects: HashSet<(tg::authorization::Subject, Key)>,
}

impl AncestorTask {
	#[must_use]
	fn dependent(&self) -> &Key {
		match self {
			Self::Checks(checks) => &checks.dependent,
			Self::Delegation { dependent: key, .. }
			| Self::GroupMembers { dependent: key, .. }
			| Self::Node { key, .. }
			| Self::NodeRead { key, .. }
			| Self::ObjectParents { dependent: key, .. }
			| Self::OrganizationMembers { dependent: key, .. }
			| Self::ProcessParents { dependent: key, .. }
			| Self::Subject { dependent: key, .. } => key,
		}
	}

	#[must_use]
	fn depth(&self) -> usize {
		match self {
			Self::Checks(checks) => checks.depth,
			Self::Delegation { depth, .. }
			| Self::GroupMembers { depth, .. }
			| Self::Node { depth, .. }
			| Self::NodeRead { depth, .. }
			| Self::ObjectParents { depth, .. }
			| Self::OrganizationMembers { depth, .. }
			| Self::ProcessParents { depth, .. }
			| Self::Subject { depth, .. } => *depth,
		}
	}
}

impl Search {
	#[must_use]
	pub(super) fn new(
		config: crate::batch::SearchConfig,
		principal: &tg::Principal,
		roots: &[Key],
		grants: Vec<tg::authorization::Grant>,
		state: &mut State,
	) -> Self {
		let verification_revision = state.verification_revision();
		let mut incomplete = HashSet::new();
		let mut queues = BTreeMap::<_, VecDeque<_>>::new();
		let unresolved = roots.iter().cloned().collect();
		let mut visited = HashSet::new();
		for root in roots {
			if !state.ancestor_budget.add_node(0) {
				incomplete.insert(root.clone());
				continue;
			}
			visited.insert(root.clone());
			queues.entry(0).or_default().push_back(AncestorTask::Node {
				depth: 0,
				key: root.clone(),
			});
		}

		let mut search = Self {
			verification_revision,
			config,
			incomplete_nodes: HashSet::new(),
			delegation_search_started: false,
			dormant: HashMap::new(),
			guarded: HashMap::new(),
			guarded_delegations: HashMap::new(),
			incomplete,
			live_references: HashMap::new(),
			node_checks_started: HashSet::new(),
			pending_nodes: HashMap::new(),
			principal: principal.clone(),
			queues,
			grant_subject: state.grant_subject().cloned(),
			grants,
			unresolved,
			visited,
			visited_delegations: HashSet::new(),
			visited_subjects: HashSet::new(),
		};
		for root in roots {
			search.add_live_reference(state, root.clone());
		}

		search
	}

	pub(super) fn take_reads(&mut self, state: &mut State, limit: usize) -> tg::Result<Vec<Read>> {
		assert!(limit > 0);
		let verified = state.verification_changes_since(&mut self.verification_revision);
		self.queue_guarded(state, &verified);
		self.remove_verified(state, verified);
		let mut deferred = Vec::new();
		let mut reads = Vec::new();
		while reads.len() < limit && !self.unresolved.is_empty() {
			let Some((depth, mut queue)) = self.queues.pop_first() else {
				// Queue the second halves whose guards were verified since the search last looked.
				let verified = state.verification_changes_since(&mut self.verification_revision);
				if !verified.is_empty() {
					self.queue_guarded(state, &verified);
					self.remove_verified(state, verified);
					continue;
				}
				// Apply the outstanding reads before deciding whether the graph has delegations.
				if !reads.is_empty() {
					break;
				}
				if !self.delegation_search_started {
					self.delegation_search_started = true;
					if state.has_graph_scopes() {
						let roots = self.unresolved.iter().cloned().collect::<Vec<_>>();
						for key in roots {
							self.visited_delegations
								.insert((key.clone(), key.0.clone()));
							self.queue_delegation_parents(&key, &key.0, 0);
						}
						continue;
					}
				}
				break;
			};
			let task = queue.pop_front().unwrap();
			if !queue.is_empty() {
				self.queues.insert(depth, queue);
			}
			let node_read_is_pending = matches!(
				&task,
				AncestorTask::NodeRead { key, .. }
					if self.pending_nodes.contains_key(&key.0)
			);
			if !node_read_is_pending && !self.is_live(task.dependent()) {
				self.suspend(task);
				continue;
			}
			match task {
				AncestorTask::Checks(checks) => reads.push(Read::AncestorChecks(checks)),
				AncestorTask::Delegation {
					after,
					dependent,
					depth,
					read,
					resource,
				} => {
					if state
						.empty_delegation_reads
						.contains(&(resource.clone(), read))
					{
						continue;
					}
					if after.is_none()
						&& matches!(read, DelegationRead::ObjectProcesses)
						&& let Some(facts) = state.ancestor_facts(&resource)
					{
						self.apply_processes(state, &dependent, depth, &facts.object_processes);
						continue;
					}
					let limit = self.config.page_size;
					reads.push(Read::Delegation {
						after,
						dependent,
						depth,
						limit,
						read,
						resource,
					});
				},
				AncestorTask::GroupMembers {
					after,
					dependent,
					depth,
					group,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::GroupMembers {
						after,
						dependent,
						depth,
						group,
						limit,
					});
				},
				AncestorTask::Node { depth, key } => {
					match state.ancestor_or_descendant(&key) {
						Outcome::Verified | Outcome::Denied => continue,
						Outcome::Exhausted => unreachable!(),
						Outcome::Pending => {},
					}
					if self.node_checks_started.insert(key.clone()) {
						if state.check_cache {
							reads.push(Read::AncestorCache { depth, key });
						} else {
							self.queue_node_checks(depth, &key)?;
						}
						continue;
					}
					match state.ancestor_or_descendant(&key) {
						Outcome::Verified | Outcome::Denied => {},
						Outcome::Exhausted => unreachable!(),
						Outcome::Pending => {
							if state.ancestor_node_is_complete(&key) {
								for dependency in state.verification_dependencies(&key) {
									let dependency_depth = depth + 1;
									self.add_dependency(state, &key, dependency, dependency_depth);
									if state.is_verified(&key) {
										break;
									}
								}
								if !state.is_verified(&key) {
									self.queue_parents(state, depth, &key)?;
								}
							} else if let Some(facts) = state.ancestor_facts(&key.0) {
								self.expand_node(state, depth, &key, &facts)?;
							} else if self.pending_nodes.contains_key(&key.0) {
								deferred.push(AncestorTask::Node { depth, key });
							} else {
								self.queue_node_reads(depth, &key);
							}
						},
					}
				},
				AncestorTask::NodeRead { depth, key, read } => {
					reads.push(Read::AncestorNode { depth, key, read });
				},
				AncestorTask::ObjectParents {
					after,
					dependent,
					depth,
					object,
				} => {
					if state.is_verified(&dependent) {
						continue;
					}
					let limit = self.config.page_size;
					reads.push(Read::ObjectParents {
						after,
						dependent,
						depth,
						limit,
						object,
					});
				},
				AncestorTask::OrganizationMembers {
					after,
					dependent,
					depth,
					organization,
				} => {
					let limit = self.config.page_size;
					reads.push(Read::OrganizationMembers {
						after,
						dependent,
						depth,
						limit,
						organization,
					});
				},
				AncestorTask::ProcessParents {
					after,
					dependent,
					depth,
					permission,
					process,
				} => {
					if state.is_verified(&dependent) {
						continue;
					}
					let limit = self.config.page_size;
					reads.push(Read::ProcessParents {
						after,
						dependent,
						depth,
						limit,
						permission,
						process,
					});
				},
				AncestorTask::Subject {
					dependent,
					depth,
					subject,
				} => {
					self.expand_subject(state, dependent, depth, subject);
				},
			}
		}
		for task in deferred.into_iter().rev() {
			let depth = task.depth();
			self.queues.entry(depth).or_default().push_front(task);
		}

		Ok(reads)
	}

	pub(super) fn apply(
		&mut self,
		state: &mut State,
		read: Read,
		output: ReadOutput,
	) -> tg::Result<()> {
		match read {
			Read::AncestorCache { depth, key } => {
				let ReadOutput::Cached(expires_at) = output else {
					return Err(tg::error!("expected a cached permission"));
				};
				if let Some(expires_at) = expires_at {
					state.verify_with_expiration(key, expires_at);
				} else if !state.is_verified(&key) {
					self.queue_node_checks(depth, &key)?;
				}
			},
			Read::AncestorChecks(checks) => {
				let values = output.into_bools()?;
				self.apply_checks(state, checks, values);
			},
			Read::Delegation {
				after,
				dependent,
				depth,
				read,
				resource,
				..
			} => {
				// Reuse empty relationships when the node and subtree searches visit the same process.
				if after.is_none()
					&& (matches!(&output, ReadOutput::Delegations { delegations, next: None } if delegations.is_empty())
						|| matches!(&output, ReadOutput::Ids { ids, next: None } if ids.is_empty())
						|| matches!(&output, ReadOutput::ObjectProcesses { processes, next: None } if processes.is_empty()))
				{
					state
						.empty_delegation_reads
						.insert((resource.clone(), read));
				}
				let after = match read {
					DelegationRead::Delegations => {
						let ReadOutput::Delegations {
							delegations,
							next: after,
						} = output
						else {
							return Err(tg::error!("expected delegation facts"));
						};
						state
							.ancestor_budget
							.add_facts(delegations.len().saturating_add(1));
						self.apply_delegations(state, depth, &dependent, &delegations);
						if !state.ancestor_budget.has_fact_capacity() && after.is_some() {
							self.incomplete.insert(dependent.clone());
							None
						} else {
							after
						}
					},
					DelegationRead::ObjectParents | DelegationRead::ProcessParents => {
						let (after, parents) = output.into_ids()?;
						for parent in parents {
							self.queue_delegation_root(state, &dependent, &parent, depth + 1);
						}
						after
					},
					DelegationRead::ObjectProcesses => {
						let (after, processes) = output.into_object_processes()?;
						if !self.apply_processes(state, &dependent, depth, &processes) {
							return Ok(());
						}
						after
					},
				};
				if let Some(after) = after {
					self.queues
						.entry(depth)
						.or_default()
						.push_back(AncestorTask::Delegation {
							after: Some(after),
							dependent,
							depth,
							read,
							resource,
						});
				}
			},
			Read::AncestorNode { depth, key, read } => {
				self.apply_node_read(state, depth, &key, read, output)?;
			},
			Read::GroupMembers {
				dependent,
				depth,
				group,
				..
			} => {
				let (after, members) = output.into_ids()?;
				let continuation = after.map(|after| AncestorTask::GroupMembers {
					after: Some(after),
					dependent: dependent.clone(),
					depth,
					group: group.clone(),
				});
				let container = tg::authorization::Subject::Group(group);
				let page = MembershipPage {
					container,
					continuation,
					members,
				};
				self.apply_members(state, &dependent, depth, page)?;
			},
			Read::ObjectParents {
				dependent,
				depth,
				object,
				..
			} => {
				let (after, parents) = output.into_ids()?;
				if state.is_verified(&dependent) {
					return Ok(());
				}
				for parent in parents {
					let permission = tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Subtree,
					);
					let dependency = (parent, permission, dependent.2.clone());
					let dependency_depth = depth + 1;
					if !self.add_dependency(state, &dependent, dependency, dependency_depth) {
						return Ok(());
					}
					if state.is_verified(&dependent) {
						return Ok(());
					}
				}
				if let Some(after) = after.clone() {
					state.set_ancestor_cursor(&dependent, &after);
					self.queues
						.entry(depth)
						.or_default()
						.push_back(AncestorTask::ObjectParents {
							after: Some(after),
							dependent,
							depth,
							object,
						});
				} else {
					state.complete_ancestor_parents(&dependent);
				}
			},
			Read::OrganizationMembers {
				dependent,
				depth,
				organization,
				..
			} => {
				let (after, members) = output.into_ids()?;
				let continuation = after.map(|after| AncestorTask::OrganizationMembers {
					after: Some(after),
					dependent: dependent.clone(),
					depth,
					organization: organization.clone(),
				});
				let container = tg::authorization::Subject::Organization(organization);
				let page = MembershipPage {
					container,
					continuation,
					members,
				};
				self.apply_members(state, &dependent, depth, page)?;
			},
			Read::ProcessParents {
				dependent,
				depth,
				permission,
				process,
				..
			} => {
				let (after, parents) = output.into_ids()?;
				if state.is_verified(&dependent) {
					return Ok(());
				}
				for parent in parents {
					let permission =
						tg::authorization::Permission::Process(permission.to_subtree());
					let dependency = (parent, permission, dependent.2.clone());
					let dependency_depth = depth + 1;
					if !self.add_dependency(state, &dependent, dependency, dependency_depth) {
						return Ok(());
					}
					if state.is_verified(&dependent) {
						return Ok(());
					}
				}
				if let Some(after) = after.clone() {
					state.set_ancestor_cursor(&dependent, &after);
					self.queues
						.entry(depth)
						.or_default()
						.push_back(AncestorTask::ProcessParents {
							after: Some(after),
							dependent,
							depth,
							permission,
							process,
						});
				} else {
					state.complete_ancestor_parents(&dependent);
				}
			},
			Read::DescendantChecks(_)
			| Read::Member { .. }
			| Read::ObjectChildren { .. }
			| Read::CreatorProcesses { .. }
			| Read::CreatorSandboxes { .. }
			| Read::OwnerProcesses { .. }
			| Read::OwnerSandboxes { .. }
			| Read::Process { .. }
			| Read::ProcessChildren { .. }
			| Read::ProcessObjectChildren { .. }
			| Read::ProcessObjectDescendants { .. }
			| Read::ProcessObjects { .. }
			| Read::Resolve { .. }
			| Read::SubjectPermissions { .. }
			| Read::SubtreeObjectChildren { .. }
			| Read::SubtreeProcessChildren { .. } => {
				return Err(tg::error!(
					"received a descendant read for an ancestor search"
				));
			},
		}

		Ok(())
	}

	fn apply_checks(&mut self, state: &mut State, checks: AncestorChecks, values: Vec<bool>) {
		debug_assert_eq!(checks.candidates.len(), values.len());
		for (candidate, value) in std::iter::zip(checks.candidates, values) {
			if !value {
				continue;
			}
			let edges = candidate.edges.saturating_sub(1);
			if !state.ancestor_budget.has_edge_capacity(edges) {
				self.incomplete.insert(checks.dependent);

				return;
			}
			for _ in 0..edges {
				state.ancestor_budget.add_edge();
			}
			debug_assert!(self.source_verifys(&candidate.dependency));
			let expires_at = self.source_expiration(&candidate.dependency).unwrap();
			state.verify_with_expiration(candidate.dependency.clone(), expires_at);
			if !self.add_dependency(
				state,
				&checks.dependent,
				candidate.dependency,
				checks.depth + 1,
			) || state.is_verified(&checks.dependent)
			{
				return;
			}
		}
		self.queues
			.entry(checks.depth)
			.or_default()
			.push_back(AncestorTask::Node {
				depth: checks.depth,
				key: checks.dependent,
			});
	}

	fn queue_checks(&mut self, depth: usize, dependent: &Key, candidates: Vec<AncestorCandidate>) {
		if candidates.is_empty() {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(AncestorTask::Node {
					depth,
					key: dependent.clone(),
				});
			return;
		}
		let checks = AncestorChecks {
			candidates,
			dependent: dependent.clone(),
			depth,
		};
		self.queues
			.entry(depth)
			.or_default()
			.push_back(AncestorTask::Checks(checks));
	}

	fn queue_node_checks(&mut self, depth: usize, key: &Key) -> tg::Result<()> {
		if key.2 != self.grant_subject {
			self.queue_checks(depth, key, Vec::new());
			return Ok(());
		}
		let mut candidates = Vec::new();
		match key.1 {
			tg::authorization::Permission::Object(permission) => {
				let object = tg::object::Id::try_from(key.0.clone())?;
				let parent_permission = tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				);
				for grant in &self.grants {
					let Ok(parent) = tg::object::Id::try_from(grant.resource.clone()) else {
						continue;
					};
					if !grant.authorizes(parent_permission) || parent == object {
						continue;
					}
					let dependency = (
						tg::Id::from(parent.clone()),
						parent_permission,
						self.grant_subject.clone(),
					);
					let check = crate::batch::Check::ObjectChild {
						child: object.clone(),
						parent,
					};
					candidates.push(ancestor_candidate(dependency, 1, [check]));
				}
				let covering_permissions = match permission {
					tg::authorization::permission::object::Permission::Node => vec![
						tg::authorization::permission::object::Permission::Subtree,
						tg::authorization::permission::object::Permission::Node,
					],
					tg::authorization::permission::object::Permission::Subtree => {
						vec![tg::authorization::permission::object::Permission::Subtree]
					},
				};
				for process in self.process_sources() {
					for kind in [
						tangram_index::process::object::Kind::Command,
						tangram_index::process::object::Kind::Error,
						tangram_index::process::object::Kind::Log,
						tangram_index::process::object::Kind::Output,
					] {
						let dependency_permission = tg::authorization::Permission::Process(
							crate::batch::process_object_permission(kind),
						);
						let dependency =
							(tg::Id::from(process.clone()), dependency_permission, None);
						if !self.source_verifys(&dependency) {
							continue;
						}
						for covering_permission in &covering_permissions {
							let relationship = crate::batch::Check::ProcessObject {
								kind,
								object: object.clone(),
								process: process.clone(),
							};
							let permission = crate::batch::Check::ProcessObjectPermission {
								object: object.clone(),
								permission: *covering_permission,
								process: process.clone(),
							};
							candidates.push(ancestor_candidate(
								dependency.clone(),
								2,
								[relationship, permission],
							));
						}
					}
				}
			},
			tg::authorization::Permission::Process(permission) => {
				let process = tg::process::Id::try_from(key.0.clone())?;
				let dependency_permission =
					tg::authorization::Permission::Process(permission.to_subtree());
				for parent in self.process_sources() {
					if parent == process {
						continue;
					}
					let dependency = (tg::Id::from(parent.clone()), dependency_permission, None);
					if !self.source_verifys(&dependency) {
						continue;
					}
					let check = crate::batch::Check::ProcessChild {
						child: process.clone(),
						parent,
					};
					candidates.push(ancestor_candidate(dependency, 1, [check]));
				}
			},
			tg::authorization::Permission::Group(_)
			| tg::authorization::Permission::Organization(_)
			| tg::authorization::Permission::Sandbox(_)
			| tg::authorization::Permission::Secret(_)
			| tg::authorization::Permission::Tag(_)
			| tg::authorization::Permission::User(_) => {},
		}
		self.queue_checks(depth, key, candidates);

		Ok(())
	}

	fn apply_members(
		&mut self,
		state: &mut State,
		dependent: &Key,
		depth: usize,
		page: MembershipPage,
	) -> tg::Result<()> {
		if state.is_verified(dependent) {
			return Ok(());
		}
		let next_depth = depth + 1;
		for member in page.members {
			let member = subject_for_member(member)?;
			let edge_known =
				state.has_membership_dependency(&member, &page.container, dependent.2.as_ref());
			if !edge_known && !state.ancestor_budget.add_edge() {
				self.incomplete.insert(dependent.clone());

				return Ok(());
			}
			state.add_membership_dependency(&member, page.container.clone(), dependent.2.as_ref());
			if state.is_verified(dependent) {
				return Ok(());
			}
			self.queue_subject(state, dependent, next_depth, member);
		}
		if let Some(continuation) = page.continuation {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(continuation);
		}

		Ok(())
	}

	fn apply_node_read(
		&mut self,
		state: &mut State,
		depth: usize,
		key: &Key,
		read: AncestorNodeRead,
		output: ReadOutput,
	) -> tg::Result<()> {
		let count = match &output {
			ReadOutput::Delegations { delegations, .. } => delegations.len(),
			ReadOutput::Permissions { permissions, .. } => permissions.len(),
			ReadOutput::ObjectProcesses { processes, .. } => processes.len(),
			_ => 1,
		};
		state.ancestor_budget.add_facts(count.saturating_add(1));
		let resource = key.0.clone();
		let pending = self
			.pending_nodes
			.get_mut(&resource)
			.ok_or_else(|| tg::error!("received a fact for an inactive ancestor node"))?;
		let mut permissions_for_search = Vec::new();
		let mut next = Vec::new();
		match read {
			AncestorNodeRead::Delegations { resource, .. } => {
				let ReadOutput::Delegations {
					delegations,
					next: after,
				} = output
				else {
					return Err(tg::error!("expected delegation facts"));
				};
				pending.facts.delegations.extend(delegations);
				if let Some(after) = after {
					next.push(AncestorNodeRead::Delegations {
						after: Some(after),
						limit: self.config.page_size,
						resource,
					});
				}
			},
			AncestorNodeRead::Group { .. } => {
				pending.facts.parent = output.into_group()?.and_then(|group| group.parent);
			},
			AncestorNodeRead::ObjectProcesses { object, .. } => {
				let (after, processes) = output.into_object_processes()?;
				pending.facts.object_processes.extend(processes);
				if let Some(after) = after {
					let limit = self.config.page_size;
					next.push(AncestorNodeRead::ObjectProcesses {
						after: Some(after),
						limit,
						object,
					});
				}
			},
			AncestorNodeRead::ResourcePermissions { resource, .. } => {
				let (after, permissions) = output.into_permissions()?;
				permissions_for_search.clone_from(&permissions);
				pending.facts.permissions.extend(permissions);
				if let Some(after) = after {
					let limit = self.config.page_size;
					next.push(AncestorNodeRead::ResourcePermissions {
						after: Some(after),
						limit,
						resource,
					});
				}
			},
			AncestorNodeRead::ProcessPrincipals { .. }
			| AncestorNodeRead::SandboxPrincipals { .. } => {
				if let Some((creator, owner)) = output.into_principals()? {
					pending.facts.creator = Some(creator);
					pending.facts.owner = Some(owner);
				}
			},
			AncestorNodeRead::Secret { .. } => {
				pending.facts.parent = output.into_secret()?.and_then(|secret| secret.parent);
			},
			AncestorNodeRead::Tag { .. } => {
				pending.facts.parent = output.into_tag()?.and_then(|tag| tag.parent);
			},
		}
		if !state.ancestor_budget.has_fact_capacity() && !next.is_empty() {
			self.incomplete.insert(key.clone());
			self.incomplete_nodes.insert(resource.clone());
			next.clear();
		}

		pending.remaining = pending
			.remaining
			.checked_sub(1)
			.ok_or_else(|| tg::error!("received an extra fact for an ancestor node"))?
			.saturating_add(next.len());
		let complete = pending.remaining == 0;
		for read in next {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(AncestorTask::NodeRead {
					depth,
					key: key.clone(),
					read,
				});
		}
		for permission in &permissions_for_search {
			if !self.add_permission(state, key, permission, depth) {
				break;
			}
		}
		if complete {
			let pending = self.pending_nodes.remove(&resource).unwrap();
			let facts = if self.incomplete_nodes.contains(&resource) {
				Arc::new(pending.facts)
			} else {
				state.set_ancestor_facts(resource, pending.facts)
			};
			self.expand_node(state, depth, key, &facts)?;
		}

		Ok(())
	}

	fn queue_node_reads(&mut self, depth: usize, key: &Key) {
		let limit = self.config.page_size;
		let resource = key.0.clone();
		let mut reads = vec![AncestorNodeRead::ResourcePermissions {
			after: None,
			limit,
			resource: resource.clone(),
		}];
		if let Ok(group) = tg::group::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::Group { group });
		} else if let Ok(object) = tg::object::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::Delegations {
				after: None,
				limit,
				resource: object.clone().into(),
			});
			reads.push(AncestorNodeRead::ObjectProcesses {
				after: None,
				limit,
				object,
			});
		} else if let Ok(process) = tg::process::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::Delegations {
				after: None,
				limit,
				resource: resource.clone(),
			});
			reads.push(AncestorNodeRead::ProcessPrincipals { process });
		} else if let Ok(sandbox) = tg::sandbox::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::SandboxPrincipals { sandbox });
		} else if let Ok(secret) = tg::secret::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::Secret { secret });
		} else if let Ok(tag) = tg::tag::Id::try_from(resource.clone()) {
			reads.push(AncestorNodeRead::Tag { tag });
		}
		let pending = PendingAncestorNode {
			facts: AncestorNodeFacts::default(),
			remaining: reads.len(),
		};
		self.pending_nodes.insert(resource, pending);
		for read in reads.into_iter().rev() {
			self.queues
				.entry(depth)
				.or_default()
				.push_front(AncestorTask::NodeRead {
					depth,
					key: key.clone(),
					read,
				});
		}
	}

	pub(super) fn finish(&mut self, state: &mut State) {
		if self.unresolved.is_empty() {
			self.incomplete.clear();
			self.queues.clear();
			return;
		}

		// Propagate incomplete paths to every unresolved dependent.
		let mut incomplete = HashSet::new();
		let mut stack = std::mem::take(&mut self.incomplete)
			.into_iter()
			.collect::<Vec<_>>();
		while let Some(key) = stack.pop() {
			if state.is_verified(&key) || !incomplete.insert(key.clone()) {
				continue;
			}
			stack.extend(state.verification_dependents(&key));
		}
		self.incomplete = incomplete;

		// Preserve complete negative proofs for later roots in the request.
		for key in &self.visited {
			if !self.incomplete.contains(key) && !self.is_deferred(key) {
				state.deny_ancestor_or_descendant(key);
			}
		}
		let verified = state.verification_changes_since(&mut self.verification_revision);
		self.remove_verified(state, verified);
	}

	fn expand_node(
		&mut self,
		state: &mut State,
		depth: usize,
		key: &Key,
		facts: &AncestorNodeFacts,
	) -> tg::Result<()> {
		// Apply the direct proofs.
		for permission in &facts.permissions {
			if !self.add_permission(state, key, permission, depth) {
				return Ok(());
			}
		}
		let (resource, permission, _) = key;
		let subject_principal = key
			.2
			.as_ref()
			.and_then(|subject| subject.try_to_principal().ok());
		let principal = subject_principal.as_ref().unwrap_or(&self.principal);
		let principal_is_resource = (key.2.is_none() || subject_principal.is_some())
			&& match (principal, permission) {
				(tg::Principal::Process(process), tg::authorization::Permission::Process(_)) => {
					tg::Id::from(process.clone()) == *resource
				},
				(
					tg::Principal::Sandbox(sandbox),
					tg::authorization::Permission::Sandbox(
						tg::authorization::permission::sandbox::Permission::Node
						| tg::authorization::permission::sandbox::Permission::Parent,
					),
				) => tg::Id::from(sandbox.clone()) == *resource,
				(tg::Principal::User(user), tg::authorization::Permission::User(_)) => {
					tg::Id::from(user.clone()) == *resource
				},
				_ => false,
			};
		let grant_permissions = key.2 == self.grant_subject
			&& self
				.grants
				.iter()
				.any(|grant| &grant.resource == resource && grant.authorizes(*permission));
		if matches!(
			permission,
			tg::authorization::Permission::Process(_)
				| tg::authorization::Permission::Sandbox(
					tg::authorization::permission::sandbox::Permission::Node
						| tg::authorization::permission::sandbox::Permission::Parent
				)
		) {
			for principal in facts.creator.iter().chain(&facts.owner) {
				if let Ok(subject) = principal.try_to_subject()
					&& !self.add_subject_dependency(state, key, key.clone(), subject, depth)
				{
					return Ok(());
				}
			}
		}
		if (key.2.is_none() && matches!(self.principal, tg::Principal::Root))
			|| principal_is_resource
			|| subject_principal
				.as_ref()
				.is_some_and(|principal| matches!(principal, tg::Principal::Root))
		{
			state.verify_ancestor_or_descendant(key.clone());
		} else if grant_permissions {
			let expires_at = self.source_expiration(key).unwrap();
			state.verify_with_expiration(key.clone(), expires_at);
		}
		if state.is_verified(key) {
			return Ok(());
		}

		self.apply_delegations(state, depth, key, &facts.delegations);

		// Construct the verification dependencies from the facts.
		let mut dependencies = Vec::new();
		let mut direct_processes = HashSet::new();
		for entry in &facts.permissions {
			if !entry.direct || !entry.permission.implies(*permission) {
				continue;
			}
			let tg::authorization::Subject::Process(process) = &entry.subject else {
				continue;
			};
			direct_processes.insert(process.clone());
		}
		match permission {
			tg::authorization::Permission::Object(_) => {
				for (process, kind) in &facts.object_processes {
					let permission = tg::authorization::Permission::Process(
						crate::batch::process_object_permission(*kind),
					);
					let process_key = (tg::Id::from(process.clone()), permission, key.2.clone());
					if direct_processes.contains(process) {
						dependencies.push(process_key);
					} else {
						let source = (
							key.0.clone(),
							key.1,
							Some(tg::authorization::Subject::Process(process.clone())),
						);
						if !self.add_conjunction(state, key, process_key, source, depth + 1) {
							return Ok(());
						}
					}
				}
			},
			tg::authorization::Permission::Process(_) => {
				Self::add_principal_dependencies(facts, *permission, &mut dependencies)?;
			},
			tg::authorization::Permission::Group(_)
			| tg::authorization::Permission::Organization(_)
			| tg::authorization::Permission::Sandbox(_)
			| tg::authorization::Permission::Secret(_)
			| tg::authorization::Permission::Tag(_)
			| tg::authorization::Permission::User(_) => {
				Self::add_principal_dependencies(facts, *permission, &mut dependencies)?;
				if let Some(parent) = &facts.parent {
					let permission =
						crate::batch::permission_for_named_parent(parent, *permission)?;
					dependencies.push((parent.clone(), permission, None));
				}
			},
		}
		for dependency in dependencies {
			let dependency_depth = depth + 1;
			if !self.add_dependency(state, key, dependency, dependency_depth) {
				return Ok(());
			}
			if state.is_verified(key) {
				return Ok(());
			}
		}
		if self.incomplete_nodes.contains(&key.0) {
			self.incomplete.insert(key.clone());
		} else {
			state.complete_ancestor_node(key);
		}
		self.queue_parents(state, depth, key)?;

		Ok(())
	}

	fn add_principal_dependencies(
		facts: &AncestorNodeFacts,
		permission: tg::authorization::Permission,
		dependencies: &mut Vec<Key>,
	) -> tg::Result<()> {
		// A read permission on a process or sandbox depends on read on a group or organization principal, and every other permission depends on write on the principal.
		let read = match permission {
			tg::authorization::Permission::Process(permission) => {
				permission != tg::authorization::permission::process::Permission::Parent
			},
			tg::authorization::Permission::Sandbox(permission) => {
				permission == tg::authorization::permission::sandbox::Permission::Node
			},
			_ => false,
		};
		for principal in facts.creator.iter().chain(&facts.owner) {
			let resource = match principal {
				tg::Principal::Group(id) => tg::Id::from(id.clone()),
				tg::Principal::Organization(id) => tg::Id::from(id.clone()),
				tg::Principal::Process(id) => tg::Id::from(id.clone()),
				tg::Principal::Sandbox(id) => tg::Id::from(id.clone()),
				tg::Principal::User(id) => tg::Id::from(id.clone()),
				tg::Principal::Anonymous | tg::Principal::Root | tg::Principal::Runner(_) => {
					continue;
				},
			};
			let permission = match crate::batch::principal_read_permission_for_resource(&resource) {
				Some(permission) if read => permission,
				_ => crate::batch::write_permission_for_resource(&resource)?,
			};
			dependencies.push((resource, permission, None));
		}

		Ok(())
	}

	fn apply_processes(
		&mut self,
		state: &mut State,
		dependent: &Key,
		depth: usize,
		processes: &[(tg::process::Id, tangram_index::process::object::Kind)],
	) -> bool {
		for (process, kind) in processes.iter().cloned() {
			if matches!(dependent.1, tg::authorization::Permission::Object(_)) {
				let guard = (
					process.clone().into(),
					tg::authorization::Permission::Process(
						crate::batch::process_object_permission(kind),
					),
					dependent.2.clone(),
				);
				let source = (
					dependent.0.clone(),
					dependent.1,
					Some(tg::authorization::Subject::Process(process.clone())),
				);
				if source != *dependent
					&& !self.add_conjunction(
						state,
						dependent,
						guard.clone(),
						source.clone(),
						depth + 1,
					) {
					return false;
				}

				// Search the delegations of the second half only once its guard is verified, because it cannot verify its dependent before then.
				if source == *dependent || state.is_verified(&guard) {
					self.queue_delegation_root(state, &source, &source.0, depth + 1);
				} else {
					self.guarded_delegations
						.entry(guard)
						.or_default()
						.push((source, depth + 1));
				}
			}
			self.queue_delegation_root(state, dependent, &process.into(), depth + 1);
		}

		true
	}

	fn apply_delegations(
		&mut self,
		state: &mut State,
		depth: usize,
		key: &Key,
		delegations: &[tangram_index::delegation::put::Arg],
	) {
		for delegation in delegations {
			if !(state.is_subject_verified(&delegation.subject, key.2.as_ref())
				|| (key.2.is_none() && matches!(self.principal, tg::Principal::Root)))
			{
				if key.1.is_read_like()
					&& let tg::authorization::Subject::Tag(tag) = &delegation.subject
				{
					let read = (
						tag.clone().into(),
						tg::authorization::Permission::Tag(
							tg::authorization::permission::tag::Permission::Read,
						),
						key.2.clone(),
					);
					let recipient = (key.0.clone(), key.1, Some(delegation.subject.clone()));
					if !self.add_conjunction(state, key, read, recipient, depth + 1) {
						return;
					}
				}
				// A process parent can use the recipient's permissions only if the recipient proves them.
				if state.process_parent_delegation()
					&& let tg::authorization::Subject::Process(process) = &delegation.subject
				{
					let parent = (
						process.clone().into(),
						tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::Parent,
						),
						key.2.clone(),
					);
					let recipient = (key.0.clone(), key.1, Some(delegation.subject.clone()));
					if !self.add_conjunction(state, key, parent, recipient, depth + 1) {
						return;
					}
				}
				continue;
			}
			let dependency = (key.0.clone(), key.1, Some(delegation.source.clone()));
			state
				.verification_expirations
				.entry((dependency.clone(), key.clone()))
				.and_modify(|expires_at| *expires_at = (*expires_at).max(delegation.expires_at))
				.or_insert(delegation.expires_at);
			if !self.add_dependency(state, key, dependency.clone(), depth + 1) {
				return;
			}
			if self.delegation_search_started
				&& !state.is_verified(&dependency)
				&& self
					.visited_delegations
					.insert((dependency.clone(), dependency.0.clone()))
			{
				self.queue_delegation_parents(&dependency, &dependency.0, depth + 1);
			}
		}
	}

	fn queue_delegation_root(
		&mut self,
		state: &mut State,
		dependent: &Key,
		resource: &tg::Id,
		depth: usize,
	) {
		if !self
			.visited_delegations
			.insert((dependent.clone(), resource.clone()))
		{
			return;
		}
		if !state.ancestor_budget.has_edge_capacity(1)
			|| !state.ancestor_budget.has_node_capacity(1, depth)
		{
			self.incomplete.insert(dependent.clone());
			return;
		}
		state.ancestor_budget.add_edge();
		state.ancestor_budget.add_node(depth);
		if state.is_verified(dependent) {
			return;
		}
		self.queues
			.entry(depth)
			.or_default()
			.push_back(AncestorTask::Delegation {
				after: None,
				dependent: dependent.clone(),
				depth,
				read: DelegationRead::Delegations,
				resource: resource.clone(),
			});
		self.queue_delegation_parents(dependent, resource, depth);
	}

	fn queue_delegation_parents(&mut self, dependent: &Key, resource: &tg::Id, depth: usize) {
		let reads = if tg::object::Id::try_from(resource.clone()).is_ok() {
			&[
				DelegationRead::ObjectParents,
				DelegationRead::ObjectProcesses,
			][..]
		} else if resource.kind() == tg::id::Kind::Process {
			&[DelegationRead::ProcessParents][..]
		} else {
			&[][..]
		};
		for read in reads {
			self.queues
				.entry(depth)
				.or_default()
				.push_back(AncestorTask::Delegation {
					after: None,
					dependent: dependent.clone(),
					depth,
					read: *read,
					resource: resource.clone(),
				});
		}
	}

	fn add_permission(
		&mut self,
		state: &mut State,
		dependent: &Key,
		permission: &super::Permission,
		depth: usize,
	) -> bool {
		if !permission.permission.implies(dependent.1) {
			return true;
		}
		if state.is_subject_verified(&permission.subject, dependent.2.as_ref()) {
			state.verify_ancestor_or_descendant(dependent.clone());
			return true;
		}
		if let tg::authorization::Subject::Tag(tag) = &permission.subject {
			if !permission.permission.is_read_like() {
				return true;
			}
			let read = tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Read,
			);
			return self.add_dependency(
				state,
				dependent,
				(tag.clone().into(), read, dependent.2.clone()),
				depth + 1,
			);
		}
		let source = (
			permission.resource.clone(),
			permission.permission,
			dependent.2.clone(),
		);
		let subject = permission.subject.clone();
		if !self.add_subject_dependency(state, dependent, source, subject.clone(), depth) {
			return false;
		}
		if state.process_parent_delegation()
			&& let tg::authorization::Subject::Process(process) = subject
		{
			let permission = tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Parent,
			);
			let dependency = (tg::Id::from(process), permission, dependent.2.clone());
			if dependency != *dependent
				&& !self.add_dependency(state, dependent, dependency, depth + 1)
			{
				return false;
			}
		}

		true
	}

	fn add_subject_dependency(
		&mut self,
		state: &mut State,
		dependent: &Key,
		source: Key,
		subject: tg::authorization::Subject,
		depth: usize,
	) -> bool {
		let direct = subject == tg::authorization::Subject::Public
			|| state.is_subject_verified(&subject, dependent.2.as_ref());
		let edge_known = state.has_subject_dependency(&subject, &source);
		if !direct && !edge_known && !state.ancestor_budget.add_edge() {
			self.incomplete.insert(dependent.clone());

			return false;
		}
		if subject == tg::authorization::Subject::Public {
			state.verify_subject(subject.clone(), dependent.2.as_ref());
		}
		state.add_subject_dependency(&subject, source);
		if !state.is_verified(dependent) {
			self.queue_subject(state, dependent, depth, subject);
		}

		true
	}

	fn queue_subject(
		&mut self,
		state: &mut State,
		dependent: &Key,
		depth: usize,
		subject: tg::authorization::Subject,
	) {
		if state.is_subject_verified(&subject, dependent.2.as_ref())
			|| !matches!(
				subject,
				tg::authorization::Subject::Group(_) | tg::authorization::Subject::Organization(_)
			)
			|| !self
				.visited_subjects
				.insert((subject.clone(), dependent.clone()))
		{
			return;
		}
		if !state.ancestor_budget.add_node(depth) {
			self.incomplete.insert(dependent.clone());

			return;
		}
		self.queues
			.entry(depth)
			.or_default()
			.push_back(AncestorTask::Subject {
				dependent: dependent.clone(),
				depth,
				subject,
			});
	}

	fn expand_subject(
		&mut self,
		state: &State,
		dependent: Key,
		depth: usize,
		subject: tg::authorization::Subject,
	) {
		if state.is_verified(&dependent) {
			return;
		}
		let task = match subject {
			tg::authorization::Subject::Group(group) => AncestorTask::GroupMembers {
				after: None,
				dependent,
				depth,
				group,
			},
			tg::authorization::Subject::Organization(organization) => {
				AncestorTask::OrganizationMembers {
					after: None,
					dependent,
					depth,
					organization,
				}
			},
			tg::authorization::Subject::Process(_)
			| tg::authorization::Subject::Public
			| tg::authorization::Subject::Root
			| tg::authorization::Subject::Runner(_)
			| tg::authorization::Subject::Sandbox(_)
			| tg::authorization::Subject::Tag(_)
			| tg::authorization::Subject::User(_) => return,
		};
		self.queues.entry(depth).or_default().push_back(task);
	}

	fn queue_parents(&mut self, state: &mut State, depth: usize, key: &Key) -> tg::Result<()> {
		if state.ancestor_parents_are_complete(key) {
			return Ok(());
		}
		let after = state.ancestor_cursor(key);
		let task = match key.1 {
			tg::authorization::Permission::Object(_) => {
				let object = tg::object::Id::try_from(key.0.clone())?;

				Some(AncestorTask::ObjectParents {
					after,
					dependent: key.clone(),
					depth,
					object,
				})
			},
			tg::authorization::Permission::Process(permission) => {
				let process = tg::process::Id::try_from(key.0.clone())?;

				Some(AncestorTask::ProcessParents {
					after,
					dependent: key.clone(),
					depth,
					permission,
					process,
				})
			},
			tg::authorization::Permission::Group(_)
			| tg::authorization::Permission::Organization(_)
			| tg::authorization::Permission::Sandbox(_)
			| tg::authorization::Permission::Secret(_)
			| tg::authorization::Permission::Tag(_)
			| tg::authorization::Permission::User(_) => None,
		};
		let Some(task) = task else {
			state.complete_ancestor_parents(key);

			return Ok(());
		};
		self.queues.entry(depth).or_default().push_back(task);

		Ok(())
	}

	fn process_sources(&self) -> BTreeSet<tg::process::Id> {
		let mut processes = BTreeSet::new();
		if let tg::Principal::Process(process) = &self.principal {
			processes.insert(process.clone());
		}
		for grant in &self.grants {
			if let Ok(process) = tg::process::Id::try_from(grant.resource.clone()) {
				processes.insert(process);
			}
		}

		processes
	}

	fn source_verifys(&self, key: &Key) -> bool {
		self.source_expiration(key).is_some()
	}

	fn source_expiration(&self, key: &Key) -> Option<i64> {
		if key.2 != self.grant_subject {
			return None;
		}
		if key.2.is_none()
			&& let tg::authorization::Permission::Process(_) = key.1
			&& let Ok(process) = tg::process::Id::try_from(key.0.clone())
			&& matches!(&self.principal, tg::Principal::Process(principal) if principal == &process)
		{
			return Some(i64::MAX);
		}
		self.grants
			.iter()
			.filter(|grant| grant.resource == key.0 && grant.authorizes(key.1))
			.map(|grant| grant.expires_at)
			.max()
	}

	fn add_dependency(
		&mut self,
		state: &mut State,
		dependent: &Key,
		mut dependency: Key,
		depth: usize,
	) -> bool {
		if dependency.2.is_none() {
			dependency.2.clone_from(&dependent.2);
		}
		let edge_known = state.has_verification_dependency(&dependency, dependent);
		if !edge_known {
			if !state.ancestor_budget.add_edge() {
				self.incomplete.insert(dependent.clone());
				return false;
			}
			let inserted = state.add_verification_dependency(&dependency, dependent.clone());
			debug_assert!(inserted);
			self.add_live_dependency(state, dependent, &dependency);
		}

		self.queue_dependency(state, dependent, dependency, depth)
	}

	fn add_conjunction(
		&mut self,
		state: &mut State,
		dependent: &Key,
		first: Key,
		second: Key,
		depth: usize,
	) -> bool {
		state.sync_access.insert(first.clone());
		if !state.has_verification_conjunction(&first, &second, dependent) {
			if !state.ancestor_budget.has_edge_capacity(2) {
				self.incomplete.insert(dependent.clone());
				return false;
			}
			state.ancestor_budget.add_edge();
			state.ancestor_budget.add_edge();
			state.add_verification_conjunction(&first, &second, dependent);
			self.add_live_dependency(state, dependent, &first);
			self.add_live_dependency(state, dependent, &second);
		}

		// Search the second half before the other dependencies when its guard is verified, and hold it until its guard is verified otherwise, because it cannot verify its dependent before then.
		if state.is_verified(&first) {
			self.queue_dependency_first(state, dependent, second, depth);

			return true;
		}
		self.guarded
			.entry(first.clone())
			.or_default()
			.push((dependent.clone(), second, depth));

		self.queue_dependency(state, dependent, first, depth)
	}

	fn queue_guarded(&mut self, state: &mut State, verified: &[Key]) {
		for guard in verified {
			for (dependent, second, depth) in self.guarded.remove(guard).unwrap_or_default() {
				self.queue_dependency_first(state, &dependent, second, depth);
			}
			for (source, depth) in self.guarded_delegations.remove(guard).unwrap_or_default() {
				let resource = source.0.clone();
				self.queue_delegation_root(state, &source, &resource, depth);
			}
		}
	}

	fn queue_dependency(
		&mut self,
		state: &mut State,
		dependent: &Key,
		dependency: Key,
		depth: usize,
	) -> bool {
		if self.admit_dependency(state, dependent, &dependency, depth) {
			let task = AncestorTask::Node {
				depth,
				key: dependency,
			};
			self.queues.entry(depth).or_default().push_back(task);
		}

		true
	}

	fn queue_dependency_first(
		&mut self,
		state: &mut State,
		dependent: &Key,
		dependency: Key,
		depth: usize,
	) {
		if self.admit_dependency(state, dependent, &dependency, depth) {
			let task = AncestorTask::Node {
				depth,
				key: dependency,
			};
			self.queues.entry(depth).or_default().push_front(task);
		}
	}

	fn admit_dependency(
		&mut self,
		state: &mut State,
		dependent: &Key,
		dependency: &Key,
		depth: usize,
	) -> bool {
		match state.ancestor_or_descendant(dependency) {
			Outcome::Verified | Outcome::Denied => return false,
			Outcome::Exhausted => unreachable!(),
			Outcome::Pending => {},
		}
		if self.visited.contains(dependency) {
			return false;
		}
		if depth > self.config.max_depth {
			self.incomplete.insert(dependent.clone());
			return false;
		}
		if !state.ancestor_budget.add_node(depth) {
			self.incomplete.insert(dependency.clone());
			return false;
		}
		self.visited.insert(dependency.clone());

		true
	}

	fn add_live_dependency(&mut self, state: &State, dependent: &Key, dependency: &Key) {
		if self.is_live(dependent) {
			self.add_live_reference(state, dependency.clone());
		}
	}

	fn add_live_reference(&mut self, state: &State, key: Key) {
		let mut stack = vec![key];
		while let Some(key) = stack.pop() {
			let count = self.live_references.entry(key.clone()).or_default();
			*count = count.saturating_add(1);
			if *count > 1 {
				continue;
			}
			if let Some(tasks) = self.dormant.remove(&key) {
				for task in tasks {
					let depth = task.depth();
					self.queues.entry(depth).or_default().push_back(task);
				}
			}
			stack.extend(state.verification_dependencies(&key));
		}
	}

	#[must_use]
	fn is_deferred(&self, key: &Key) -> bool {
		self.dormant.contains_key(key)
	}

	#[must_use]
	fn is_live(&self, key: &Key) -> bool {
		self.live_references.contains_key(key)
	}

	fn remove_verified(&mut self, state: &State, verified: Vec<Key>) {
		for key in verified {
			if self.unresolved.remove(&key) {
				self.remove_live_reference(state, &key);
			}
		}
	}

	fn remove_live_reference(&mut self, state: &State, key: &Key) {
		let mut stack = vec![key.clone()];
		while let Some(key) = stack.pop() {
			let Some(count) = self.live_references.get_mut(&key) else {
				continue;
			};
			if *count > 1 {
				*count -= 1;
				continue;
			}
			self.live_references.remove(&key);
			stack.extend(state.verification_dependencies(&key));
		}
	}

	fn suspend(&mut self, task: AncestorTask) {
		let key = task.dependent().clone();
		self.dormant.entry(key).or_default().push(task);
	}
}

fn ancestor_candidate(
	dependency: Key,
	edges: usize,
	checks: impl IntoIterator<Item = crate::batch::Check>,
) -> AncestorCandidate {
	let checks = checks.into_iter().collect();

	AncestorCandidate {
		checks,
		dependency,
		edges,
	}
}

fn subject_for_member(member: tg::Id) -> tg::Result<tg::authorization::Subject> {
	match member.kind() {
		tg::id::Kind::Group => Ok(tg::authorization::Subject::Group(member.try_into()?)),
		tg::id::Kind::User => Ok(tg::authorization::Subject::User(member.try_into()?)),
		_ => Err(tg::error!("invalid verification membership subject")),
	}
}
