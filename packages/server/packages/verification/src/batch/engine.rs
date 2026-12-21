use {
	super::{
		facts,
		search::{
			AncestorOrDescendantSearch, FinalSearch, Key, Outcome, ProcessFacts, Read, ReadOutput,
			State, SubtreeAction, SubtreeSearch,
		},
	},
	std::{
		collections::{BTreeMap, VecDeque},
		ops::ControlFlow,
	},
	tangram_client::prelude::*,
};

type SearchContext = (
	tg::Principal,
	Vec<tg::authorization::Grant>,
	Option<tg::authorization::Subject>,
	bool,
);

pub struct Batch {
	args: Vec<(tg::Principal, super::Arg)>,
	config: super::Config,
	inflight: Vec<Read>,
	outcomes: Option<Vec<super::Output>>,
	phase: BatchPhase,
	requested: Vec<Option<tg::authorization::permission::Set>>,
	required: Vec<Option<tg::authorization::permission::Set>>,
	resources: Vec<Resolution>,
	search_indices: BTreeMap<SearchContext, usize>,
	searches: Vec<GrantSearch>,
}

enum BatchPhase {
	Complete,
	Resolve { next: usize },
	Search { next: usize },
}

#[derive(Clone)]
enum Resolution {
	Complete(Option<(tg::Id, bool)>),
	Pending,
}

struct GrantSearch {
	active: Option<(Key, PermissionSearch)>,
	config: super::Config,
	final_search: FinalSearch,
	inflight: Vec<Read>,
	initial: BTreeMap<Key, Outcome>,
	phase: GrantPhase,
	principal: tg::Principal,
	roots: Vec<Key>,
	state: State,
	grants: Vec<tg::authorization::Grant>,
}

enum GrantPhase {
	Complete,
	Final,
	Initial(AncestorOrDescendantSearch),
}

struct PermissionSearch {
	phase: PermissionPhase,
}

enum PermissionPhase {
	Complete(Outcome),
	Process(Box<ProcessSearch>),
	Subtree(Box<SubtreeEvaluation>),
}

struct SubtreeEvaluation {
	phase: SubtreePhase,
	search: SubtreeSearch,
}

enum SubtreePhase {
	AncestorOrDescendant {
		roots: Vec<Key>,
		search: AncestorOrDescendantSearch,
	},
	Complete(Outcome),
	ProcessNodes {
		current: Option<Box<ProcessSearch>>,
		pending: VecDeque<(Key, Outcome)>,
	},
	Ready,
}

struct ProcessSearch {
	incomplete: bool,
	initial: Outcome,
	kind: tangram_index::process::object::Kind,
	objects: Vec<tg::object::Id>,
	phase: ProcessPhase,
	root: Key,
}

enum ProcessFactRead {
	Objects { after: Option<Vec<u8>> },
	Process,
}

enum ProcessValue {
	Complete(Option<tangram_index::process::Process>),
	Pending,
}

enum ProcessPhase {
	Complete(Outcome),
	Facts {
		objects: Vec<(tg::object::Id, tangram_index::process::object::Kind)>,
		pending: VecDeque<ProcessFactRead>,
		value: ProcessValue,
	},
	ObjectFinal {
		current: Option<Box<SubtreeEvaluation>>,
		pending: VecDeque<(tg::object::Id, Key, Outcome)>,
	},
	ObjectInitial {
		roots: Vec<Key>,
		search: AncestorOrDescendantSearch,
	},
}

impl Batch {
	#[cfg(test)]
	pub async fn verify<E>(
		args: &[super::Arg],
		client: facts::Client<E>,
		config: super::Config,
		principal: &tg::Principal,
	) -> Result<ControlFlow<Vec<super::Output>, E>, tg::Error>
	where
		E: Clone + Send + Sync + 'static,
	{
		let mut batch = Self::new(args, config, principal)?;
		batch.run(client, None).await
	}

	/// Run the batch, retaining completed search progress on `Continue` for the next attempt.
	/// A later attempt may use a different transaction, combining retained observations with newer facts.
	/// Reads in an interrupted group are replayed, including any reads in that group that already succeeded.
	/// Resume only after `Continue`; an error or cancellation may leave the batch incomplete.
	pub async fn run<E>(
		&mut self,
		client: facts::Client<E>,
		lookup: Option<&crate::cache::Lookup<'_>>,
	) -> Result<ControlFlow<Vec<super::Output>, E>, tg::Error>
	where
		E: Clone + Send + Sync + 'static,
	{
		let started = std::time::Instant::now();
		tracing::debug!(target: "tangram_index::verify::timing", args = self.args.len(), "starting a verification batch");

		let client_for_reads = client.clone();
		let result = self.verify_inner(client, lookup).await;
		let reads = client_for_reads.reads();
		tracing::debug!(
			target: "tangram_index::verify::timing",
			args = self.args.len(),
			reads,
			elapsed_ms = started.elapsed().as_millis(),
			"finished a verification batch"
		);
		for (_, arg) in &self.args {
			tracing::debug!(
				args = self.args.len(),
				reads,
				resource = %arg.resource,
				"verify batch"
			);
		}

		result
	}

	async fn verify_inner<E>(
		&mut self,
		client: facts::Client<E>,
		lookup: Option<&crate::cache::Lookup<'_>>,
	) -> Result<ControlFlow<Vec<super::Output>, E>, tg::Error>
	where
		E: Clone + Send + Sync + 'static,
	{
		// Resolve the resources.
		while !self.complete() && !matches!(self.phase, BatchPhase::Search { .. }) {
			let reads = if self.inflight.is_empty() {
				self.take_reads(client.concurrency())?
			} else {
				self.inflight.clone()
			};
			self.inflight = reads.clone();
			let results = match execute_reads(&client, reads).await? {
				ControlFlow::Break(results) => results,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			self.inflight.clear();
			for (read, output) in results {
				self.apply(read, output)?;
			}
		}
		if self.complete() {
			return Ok(ControlFlow::Break(self.outputs()?));
		}

		// Search independent grant collections concurrently while sharing their datastore facts.
		let searches = std::mem::take(&mut self.searches);
		let results = futures::future::try_join_all(searches.into_iter().map(|search| {
			let client = client.clone();
			async move { execute_grant_search(&client, search, lookup).await }
		}))
		.await?;
		let mut interrupted = None;
		for result in results {
			let search = match result {
				ControlFlow::Break(search) => search,
				ControlFlow::Continue((search, error)) => {
					interrupted.get_or_insert(error);
					search
				},
			};
			self.searches.push(search);
		}
		if let Some(error) = interrupted {
			return Ok(ControlFlow::Continue(error));
		}
		self.finish();

		Ok(ControlFlow::Break(self.outputs()?))
	}

	pub fn new(
		args: &[super::Arg],
		config: super::Config,
		principal: &tg::Principal,
	) -> tg::Result<Self> {
		let args = args
			.iter()
			.cloned()
			.map(|arg| (principal.clone(), arg))
			.collect::<Vec<_>>();
		Self::with_principals(args, config)
	}

	pub fn with_principals(
		args: Vec<(tg::Principal, super::Arg)>,
		config: super::Config,
	) -> tg::Result<Self> {
		config.validate()?;
		args.iter().try_for_each(|(_, arg)| arg.validate())?;
		let outcomes = if args
			.iter()
			.all(|(principal, arg)| principal.is_root() && arg.subject.is_none())
		{
			let outcomes = args
				.iter()
				.map(|(_, arg)| super::Output {
					expires_at: None,
					outcome: super::Outcome::Satisfied,
					permissions: arg.requested,
				})
				.collect();
			Some(outcomes)
		} else {
			None
		};
		let phase = if outcomes.is_some() {
			BatchPhase::Complete
		} else {
			BatchPhase::Resolve { next: 0 }
		};
		let resources = vec![Resolution::Pending; args.len()];
		Ok(Self {
			args,
			config,
			inflight: Vec::new(),
			outcomes,
			phase,
			requested: Vec::new(),
			required: Vec::new(),
			resources,
			search_indices: BTreeMap::new(),
			searches: Vec::new(),
		})
	}

	#[must_use]
	pub(crate) fn complete(&self) -> bool {
		matches!(self.phase, BatchPhase::Complete)
	}

	pub(crate) fn take_reads(&mut self, limit: usize) -> tg::Result<Vec<Read>> {
		assert!(limit > 0);
		loop {
			match &mut self.phase {
				BatchPhase::Complete => return Ok(Vec::new()),
				BatchPhase::Resolve { next } => {
					let end = next.saturating_add(limit).min(self.args.len());
					let reads = (*next..end)
						.map(|index| Read::Resolve {
							index,
							selector: self.args[index].1.resource.clone(),
						})
						.collect::<Vec<_>>();
					*next = end;
					if !reads.is_empty() {
						return Ok(reads);
					}
					self.prepare_searches()?;

					return Ok(Vec::new());
				},
				BatchPhase::Search { next } => {
					let Some(search) = self.searches.get_mut(*next) else {
						self.finish();
						continue;
					};
					let reads = search.take_reads(limit)?;
					if !reads.is_empty() {
						return Ok(reads);
					}
					if search.complete() {
						*next += 1;
					}
				},
			}
		}
	}

	pub(crate) fn apply(&mut self, read: Read, output: ReadOutput) -> tg::Result<()> {
		match read {
			Read::Resolve { index, .. } => {
				let resource = output.into_resolved()?.or_else(|| {
					let (_, arg) = &self.args[index];
					let tg::Selector::Id(id) = &arg.resource else {
						return None;
					};
					arg.grants
						.iter()
						.any(|grant| &grant.resource == id)
						.then(|| (id.clone(), true))
				});
				let slot = self
					.resources
					.get_mut(index)
					.ok_or_else(|| tg::error!("received an invalid resolution index"))?;
				*slot = Resolution::Complete(resource);
			},
			read => {
				let BatchPhase::Search { next } = self.phase else {
					return Err(tg::error!("received a verification fact outside a search"));
				};
				let search = self
					.searches
					.get_mut(next)
					.ok_or_else(|| tg::error!("received a verification fact after the search"))?;
				search.apply(read, output)?;
			},
		}

		Ok(())
	}

	#[cfg(test)]
	pub(crate) fn into_outcomes(self) -> tg::Result<Vec<super::Outcome>> {
		self.outcomes
			.map(|outputs| outputs.into_iter().map(|output| output.outcome).collect())
			.ok_or_else(|| tg::error!("the verification batch is incomplete"))
	}

	fn outputs(&self) -> tg::Result<Vec<super::Output>> {
		let outcomes = self
			.outcomes
			.as_ref()
			.ok_or_else(|| tg::error!("the verification batch is incomplete"))?;
		let results = outcomes
			.iter()
			.map(|outcome| super::Output {
				expires_at: outcome.expires_at,
				outcome: outcome.outcome,
				permissions: outcome.permissions,
			})
			.collect();
		Ok(results)
	}

	fn prepare_searches(&mut self) -> tg::Result<()> {
		let resources = self
			.resources
			.iter()
			.map(|resource| {
				let Resolution::Complete(resource) = resource else {
					return Err(tg::error!("a resource resolution is missing"));
				};

				Ok(resource.clone())
			})
			.collect::<tg::Result<Vec<_>>>()?;
		self.requested = std::iter::zip(&self.args, &resources)
			.map(|((_, arg), resource)| normalize_permissions(resource.as_ref(), arg.requested))
			.collect::<tg::Result<Vec<_>>>()?;
		self.required = std::iter::zip(&self.args, &resources)
			.map(|((_, arg), resource)| normalize_permissions(resource.as_ref(), arg.required))
			.collect::<tg::Result<Vec<_>>>()?;

		let mut roots = BTreeMap::<SearchContext, Vec<Key>>::new();
		for (index, ((principal, arg), resource)) in
			std::iter::zip(&self.args, &resources).enumerate()
		{
			let Some((id, _)) = resource else {
				continue;
			};
			let Some(requested) = self.requested[index] else {
				continue;
			};
			if super::validate(id, requested).is_err() {
				continue;
			}
			if arg.subject.is_none()
				&& (principal.is_root() || principal_is_resource(principal, id))
			{
				continue;
			}

			for permission in super::permissions_in_search_order(requested) {
				let process_parent_delegation = permission.is_read_like();
				roots
					.entry(context(principal, arg, process_parent_delegation))
					.or_default()
					.push((id.clone(), permission, arg.subject.clone()));
			}
		}

		for (context, roots) in roots {
			let (principal, grants, subject, process_parent_delegation) = &context;
			let index = self.searches.len();
			self.search_indices.insert(context.clone(), index);
			self.searches.push(GrantSearch::new(
				self.config,
				principal,
				*process_parent_delegation,
				roots,
				grants.clone(),
				subject.clone(),
			));
		}
		self.phase = BatchPhase::Search { next: 0 };

		Ok(())
	}

	fn finish(&mut self) {
		let resources = self
			.resources
			.iter()
			.map(|resource| match resource {
				Resolution::Complete(resource) => resource.clone(),
				Resolution::Pending => unreachable!(),
			})
			.collect::<Vec<_>>();
		let mut outcomes = Vec::with_capacity(self.args.len());
		for (index, ((principal, arg), resource)) in
			std::iter::zip(&self.args, resources).enumerate()
		{
			if principal.is_root() && arg.subject.is_none() {
				outcomes.push(super::Output {
					expires_at: None,
					outcome: super::Outcome::Satisfied,
					permissions: arg.requested,
				});
				continue;
			}
			let Some((id, _)) = resource else {
				outcomes.push(super::Output {
					expires_at: None,
					outcome: super::Outcome::Unsatisfied,
					permissions: arg.requested.empty_like(),
				});
				continue;
			};
			let Some(requested) = self.requested[index] else {
				outcomes.push(super::Output {
					expires_at: None,
					outcome: super::Outcome::Unsatisfied,
					permissions: arg.requested.empty_like(),
				});
				continue;
			};
			let Some(_) = self.required[index] else {
				outcomes.push(super::Output {
					expires_at: None,
					outcome: super::Outcome::Unsatisfied,
					permissions: arg.requested.empty_like(),
				});
				continue;
			};
			if super::validate(&id, requested).is_err() {
				outcomes.push(super::Output {
					expires_at: None,
					outcome: super::Outcome::Unsatisfied,
					permissions: arg.requested.empty_like(),
				});
				continue;
			}
			if arg.subject.is_none() && principal_is_resource(principal, &id) {
				let output = super::Output {
					expires_at: None,
					outcome: super::Outcome::Satisfied,
					permissions: arg.requested,
				};
				outcomes.push(output);
				continue;
			}
			let mut expires_at = i64::MAX;
			let mut verified = requested.empty_like();
			let mut exhausted = requested.empty_like();
			for permission in super::permissions_in_search_order(requested) {
				let process_parent_delegation = permission.is_read_like();
				let search_index =
					self.search_indices[&context(principal, arg, process_parent_delegation)];
				let search = &self.searches[search_index];
				let key = (id.clone(), permission, arg.subject.clone());
				match search.final_search.outcome(&search.state, &key) {
					Outcome::Verified => {
						expires_at = expires_at.min(search.state.expires_at(&key));
						super::insert_implied_permissions(&mut verified, requested, permission);
						if verified.contains(requested) {
							break;
						}
					},
					Outcome::Denied => {},
					Outcome::Exhausted | Outcome::Pending => exhausted.insert(
						tg::authorization::permission::Set::from_permission(permission),
					),
				}
			}

			// Record optional permissions that remain indeterminate.
			let mut indeterminate = exhausted;
			indeterminate.remove(verified);
			if !indeterminate.is_empty() {
				tracing::debug!(
					%verified,
					%indeterminate,
					%requested,
					resource = %id,
					"verify permission indeterminate"
				);
			}

			let permissions = if requested == arg.requested {
				verified
			} else if verified.contains(requested) {
				arg.requested
			} else {
				arg.requested.empty_like()
			};
			let expires_at = (expires_at != i64::MAX).then_some(expires_at);
			let outcome = if permissions.contains(arg.requested) {
				super::Outcome::Satisfied
			} else if !indeterminate.is_empty() {
				super::Outcome::Exhausted
			} else {
				super::Outcome::Unsatisfied
			};

			let output = super::Output {
				expires_at,
				outcome,
				permissions,
			};
			outcomes.push(output);
		}
		self.outcomes = Some(outcomes);
		self.phase = BatchPhase::Complete;
	}
}

impl GrantSearch {
	#[must_use]
	fn new(
		config: super::Config,
		principal: &tg::Principal,
		process_parent_delegation: bool,
		roots: Vec<Key>,
		grants: Vec<tg::authorization::Grant>,
		subject: Option<tg::authorization::Subject>,
	) -> Self {
		let mut state = State::default();
		state.set_budget(config, roots.len());
		state.set_grant_subject(subject);
		state.set_process_parent_delegation(process_parent_delegation);

		// Apply exact grants before spending any of the permission search budget.
		for root in &roots {
			if let Some(expires_at) = grants
				.iter()
				.filter(|grant| grant.resource == root.0 && grant.authorizes(root.1))
				.map(|grant| grant.expires_at)
				.max()
			{
				state.verify_with_expiration(root.clone(), expires_at);
			}
		}

		let initial =
			AncestorOrDescendantSearch::new(config, principal, &roots, &grants, &mut state);
		let final_search = FinalSearch::new(roots.iter().cloned());

		Self {
			active: None,
			config,
			final_search,
			inflight: Vec::new(),
			initial: BTreeMap::new(),
			phase: GrantPhase::Initial(initial),
			principal: principal.clone(),
			roots,
			state,
			grants,
		}
	}

	#[must_use]
	fn complete(&self) -> bool {
		matches!(self.phase, GrantPhase::Complete)
	}

	fn take_reads(&mut self, limit: usize) -> tg::Result<Vec<Read>> {
		loop {
			match &mut self.phase {
				GrantPhase::Complete => return Ok(Vec::new()),
				GrantPhase::Final => {
					if let Some((key, search)) = &mut self.active {
						let reads = search.take_reads(
							self.config,
							&self.principal,
							&self.grants,
							&mut self.state,
							limit,
						)?;
						if !reads.is_empty() {
							return Ok(reads);
						}
						if let Some(outcome) = search.outcome() {
							self.final_search.apply(&mut self.state, key, outcome);
							self.active = None;
							continue;
						}
					}
					let Some(key) = self.final_search.next(&mut self.state) else {
						self.phase = GrantPhase::Complete;
						continue;
					};

					// Do not search a dependency of the roots once the budget of the verification admits no more nodes, so that the work for a request does not grow with the number of its dependencies.
					if !self.roots.contains(&key) && self.state.budget_exhausted() {
						self.final_search
							.apply(&mut self.state, &key, Outcome::Exhausted);
						continue;
					}

					let initial = self
						.initial
						.get(&key)
						.copied()
						.unwrap_or_else(|| self.state.ancestor_or_descendant(&key));
					let search = PermissionSearch::new(&key, initial, &self.state)?;
					self.active = Some((key, search));
				},
				GrantPhase::Initial(search) => {
					let reads = search.take_reads(&mut self.state, limit)?;
					if !reads.is_empty() {
						return Ok(reads);
					}
					if search.complete() {
						for root in &self.roots {
							self.initial
								.insert(root.clone(), search.outcome(&self.state, root));
						}

						// Give the final searches a budget of their own, which all of them share, so that a wide first search does not starve them.
						self.state.set_budget(self.config, self.roots.len());
						self.phase = GrantPhase::Final;
					}
				},
			}
		}
	}

	fn apply(&mut self, read: Read, output: ReadOutput) -> tg::Result<()> {
		match &mut self.phase {
			GrantPhase::Complete => Err(tg::error!("received a fact after the grant search")),
			GrantPhase::Final => self
				.active
				.as_mut()
				.ok_or_else(|| tg::error!("received a fact without an active final search"))?
				.1
				.apply(&mut self.state, read, output),
			GrantPhase::Initial(search) => search.apply(&mut self.state, read, output),
		}
	}
}

impl PermissionSearch {
	fn new(key: &Key, initial: Outcome, state: &State) -> tg::Result<Self> {
		let current = state.outcome(key);
		let phase = match current {
			Outcome::Verified | Outcome::Denied => PermissionPhase::Complete(current),
			Outcome::Exhausted => unreachable!(),
			Outcome::Pending => match key.1 {
				tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				) => PermissionPhase::Subtree(Box::new(SubtreeEvaluation::new_object(
					&key.0,
					initial,
                    key.2.as_ref(),
				)?)),
				tg::authorization::Permission::Process(
					permission
						@ (tg::authorization::permission::process::Permission::NodeCommandObjects
						| tg::authorization::permission::process::Permission::NodeErrorObjects
						| tg::authorization::permission::process::Permission::NodeLogObjects
						| tg::authorization::permission::process::Permission::NodeOutputObjects),
				) => PermissionPhase::Process(Box::new(ProcessSearch::new(key, permission, initial)?)),
				tg::authorization::Permission::Process(
					permission
						@ (tg::authorization::permission::process::Permission::Subtree
						| tg::authorization::permission::process::Permission::SubtreeCommandObjects
						| tg::authorization::permission::process::Permission::SubtreeErrorObjects
						| tg::authorization::permission::process::Permission::SubtreeLogObjects
						| tg::authorization::permission::process::Permission::SubtreeOutputObjects),
				) => PermissionPhase::Subtree(Box::new(SubtreeEvaluation::new_process(
					&key.0,
					permission,
					initial,
                    key.2.as_ref(),
				)?)),
				_ => PermissionPhase::Complete(initial),
			},
		};

		Ok(Self { phase })
	}

	fn take_reads(
		&mut self,
		config: super::Config,
		principal: &tg::Principal,
		grants: &[tg::authorization::Grant],
		state: &mut State,
		limit: usize,
	) -> tg::Result<Vec<Read>> {
		let (reads, outcome) = match &mut self.phase {
			PermissionPhase::Complete(_) => return Ok(Vec::new()),
			PermissionPhase::Process(search) => {
				let reads = search.take_reads(config, principal, grants, state, limit)?;
				(reads, search.outcome())
			},
			PermissionPhase::Subtree(search) => {
				let reads = search.take_reads(config, principal, grants, state, limit)?;
				(reads, search.outcome())
			},
		};
		if let Some(outcome) = outcome {
			self.phase = PermissionPhase::Complete(outcome);
		}

		Ok(reads)
	}

	fn apply(&mut self, state: &mut State, read: Read, output: ReadOutput) -> tg::Result<()> {
		match &mut self.phase {
			PermissionPhase::Complete(_) => {
				Err(tg::error!("received a fact after the final search"))
			},
			PermissionPhase::Process(search) => search.apply(state, read, output),
			PermissionPhase::Subtree(search) => search.apply(state, read, output),
		}
	}

	#[must_use]
	fn outcome(&self) -> Option<Outcome> {
		match self.phase {
			PermissionPhase::Complete(outcome) => Some(outcome),
			PermissionPhase::Process(_) | PermissionPhase::Subtree(_) => None,
		}
	}
}

impl SubtreeEvaluation {
	fn new_object(
		resource: &tg::Id,
		initial: Outcome,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<Self> {
		let mut search = SubtreeSearch::new_object(resource)?;
		let root = (
			resource.clone(),
			tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			),
			subject.cloned(),
		);
		search.set_subject(subject.cloned());
		search.apply_ancestor_or_descendant(std::slice::from_ref(&root), &[initial])?;

		Ok(Self {
			phase: SubtreePhase::Ready,
			search,
		})
	}

	fn new_process(
		resource: &tg::Id,
		permission: tg::authorization::permission::process::Permission,
		initial: Outcome,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<Self> {
		let mut search = SubtreeSearch::new_process(permission, resource)?;
		let root = (
			resource.clone(),
			tg::authorization::Permission::Process(permission),
			subject.cloned(),
		);
		search.set_subject(subject.cloned());
		search.apply_ancestor_or_descendant(std::slice::from_ref(&root), &[initial])?;

		Ok(Self {
			phase: SubtreePhase::Ready,
			search,
		})
	}

	fn take_reads(
		&mut self,
		config: super::Config,
		principal: &tg::Principal,
		grants: &[tg::authorization::Grant],
		state: &mut State,
		limit: usize,
	) -> tg::Result<Vec<Read>> {
		loop {
			match &mut self.phase {
				SubtreePhase::AncestorOrDescendant { roots, search } => {
					let reads = search.take_reads(state, limit)?;
					if !reads.is_empty() {
						return Ok(reads);
					}
					if search.complete() {
						let outcomes = roots
							.iter()
							.map(|root| search.outcome(state, root))
							.collect::<Vec<_>>();
						self.search.apply_ancestor_or_descendant(roots, &outcomes)?;
						self.phase = SubtreePhase::Ready;
					}
				},
				SubtreePhase::Complete(_) => return Ok(Vec::new()),
				SubtreePhase::ProcessNodes { current, pending } => {
					if let Some(search) = current {
						let reads = search.take_reads(config, principal, grants, state, limit)?;
						if !reads.is_empty() {
							return Ok(reads);
						}
						if search.outcome().is_some() {
							*current = None;
							continue;
						}
					}
					let Some((key, initial)) = pending.pop_front() else {
						self.phase = SubtreePhase::Ready;
						continue;
					};
					let tg::authorization::Permission::Process(permission) = key.1 else {
						return Err(tg::error!("expected a process permission"));
					};
					if permission == tg::authorization::permission::process::Permission::Node {
						continue;
					}
					*current = Some(Box::new(ProcessSearch::new(&key, permission, initial)?));
				},
				SubtreePhase::Ready => {
					match self.search.next_action(
						state,
						limit,
						config.permissions.ancestor.page_size,
					)? {
						SubtreeAction::VerifyAncestorOrDescendant { roots } => {
							let search = AncestorOrDescendantSearch::new(
								config, principal, &roots, grants, state,
							);
							self.phase = SubtreePhase::AncestorOrDescendant { roots, search };
						},
						SubtreeAction::VerifyProcessNodes { roots } => {
							self.phase = SubtreePhase::ProcessNodes {
								current: None,
								pending: roots.into(),
							};
						},
						SubtreeAction::Complete { outcome } => {
							self.phase = SubtreePhase::Complete(outcome);
						},
						SubtreeAction::Read { reads } => return Ok(reads),
					}
				},
			}
		}
	}

	fn apply(&mut self, state: &mut State, read: Read, output: ReadOutput) -> tg::Result<()> {
		match &mut self.phase {
			SubtreePhase::AncestorOrDescendant { search, .. } => search.apply(state, read, output),
			SubtreePhase::Complete(_) => Err(tg::error!("received a fact after a subtree search")),
			SubtreePhase::ProcessNodes { current, .. } => current
				.as_mut()
				.ok_or_else(|| tg::error!("received a fact without an active process search"))?
				.apply(state, read, output),
			SubtreePhase::Ready => self.search.apply(state, read, output),
		}
	}

	#[must_use]
	fn outcome(&self) -> Option<Outcome> {
		match self.phase {
			SubtreePhase::Complete(outcome) => Some(outcome),
			SubtreePhase::AncestorOrDescendant { .. }
			| SubtreePhase::ProcessNodes { .. }
			| SubtreePhase::Ready => None,
		}
	}
}

impl ProcessSearch {
	fn new(
		root: &Key,
		permission: tg::authorization::permission::process::Permission,
		initial: Outcome,
	) -> tg::Result<Self> {
		let kind = match permission {
			tg::authorization::permission::process::Permission::NodeCommandObjects => {
				tangram_index::process::object::Kind::Command
			},
			tg::authorization::permission::process::Permission::NodeErrorObjects => {
				tangram_index::process::object::Kind::Error
			},
			tg::authorization::permission::process::Permission::NodeLogObjects => {
				tangram_index::process::object::Kind::Log
			},
			tg::authorization::permission::process::Permission::NodeOutputObjects => {
				tangram_index::process::object::Kind::Output
			},
			_ => return Err(tg::error!("expected a process node aspect permission")),
		};

		Ok(Self {
			incomplete: false,
			initial,
			kind,
			objects: Vec::new(),
			phase: ProcessPhase::Facts {
				objects: Vec::new(),
				pending: VecDeque::from([
					ProcessFactRead::Objects { after: None },
					ProcessFactRead::Process,
				]),
				value: ProcessValue::Pending,
			},
			root: root.clone(),
		})
	}

	fn take_reads(
		&mut self,
		config: super::Config,
		principal: &tg::Principal,
		grants: &[tg::authorization::Grant],
		state: &mut State,
		limit: usize,
	) -> tg::Result<Vec<Read>> {
		loop {
			match state.outcome(&self.root) {
				outcome @ (Outcome::Verified | Outcome::Denied) => {
					self.phase = ProcessPhase::Complete(outcome);
				},
				Outcome::Exhausted => unreachable!(),
				Outcome::Pending => {},
			}
			match &mut self.phase {
				ProcessPhase::Complete(_) => return Ok(Vec::new()),
				ProcessPhase::Facts {
					objects,
					pending,
					value,
				} => {
					if self.initial == Outcome::Verified {
						self.phase = ProcessPhase::Complete(Outcome::Verified);
						continue;
					}
					if config.permissions.subtree.max_objects == 0 {
						self.phase = ProcessPhase::Complete(Outcome::Exhausted);
						continue;
					}
					let process = tg::process::Id::try_from(self.root.0.clone())?;
					if let Some(facts) = state.process_facts(&process) {
						self.prepare_facts(config, principal, grants, state, &facts);
						continue;
					}
					let mut reads = Vec::new();
					while reads.len() < limit {
						let Some(read) = pending.pop_front() else {
							break;
						};
						match read {
							ProcessFactRead::Objects { after } => {
								let limit = config.permissions.ancestor.page_size;
								reads.push(Read::ProcessObjects {
									after,
									limit,
									process: process.clone(),
								});
							},
							ProcessFactRead::Process => {
								reads.push(Read::Process {
									process: process.clone(),
								});
							},
						}
					}
					if !reads.is_empty() {
						return Ok(reads);
					}
					let ProcessValue::Complete(process_value) =
						std::mem::replace(value, ProcessValue::Pending)
					else {
						return Err(tg::error!("the process facts are incomplete"));
					};
					let objects = std::mem::take(objects);
					let facts = ProcessFacts {
						objects,
						process: process_value,
					};
					let facts = state.set_process_facts(process, facts);
					self.prepare_facts(config, principal, grants, state, &facts);
				},
				ProcessPhase::ObjectFinal { current, pending } => {
					if let Some(search) = current {
						let reads = search.take_reads(config, principal, grants, state, limit)?;
						if !reads.is_empty() {
							return Ok(reads);
						}
						if let Some(outcome) = search.outcome() {
							match outcome {
								Outcome::Verified => {},
								Outcome::Denied => {
									let outcome = finish_process(state, &self.root, false);
									self.phase = ProcessPhase::Complete(outcome);
									continue;
								},
								Outcome::Exhausted | Outcome::Pending => self.incomplete = true,
							}
							*current = None;
							continue;
						}
					}
					let Some((object, root, initial)) = pending.pop_front() else {
						let outcome = if self.incomplete {
							Outcome::Exhausted
						} else {
							finish_process(state, &self.root, true)
						};
						self.phase = ProcessPhase::Complete(outcome);
						continue;
					};
					if state.is_verified(&root) {
						continue;
					}
					let resource = tg::Id::from(object);
					*current = Some(Box::new(SubtreeEvaluation::new_object(
						&resource,
						initial,
						self.root.2.as_ref(),
					)?));
				},
				ProcessPhase::ObjectInitial { roots, search } => {
					let reads = search.take_reads(state, limit)?;
					if !reads.is_empty() {
						return Ok(reads);
					}
					if search.complete() {
						let pending = std::iter::zip(&self.objects, roots.iter())
							.map(|(object, root)| {
								(object.clone(), root.clone(), search.outcome(state, root))
							})
							.collect();
						self.phase = ProcessPhase::ObjectFinal {
							current: None,
							pending,
						};
					}
				},
			}
		}
	}

	fn apply(&mut self, state: &mut State, read: Read, output: ReadOutput) -> tg::Result<()> {
		match &mut self.phase {
			ProcessPhase::Complete(_) => Err(tg::error!("received a fact after a process search")),
			ProcessPhase::Facts {
				objects,
				pending,
				value,
			} => match read {
				Read::Process { .. } => {
					*value = ProcessValue::Complete(output.into_process()?);

					Ok(())
				},
				Read::ProcessObjects { .. } => {
					let (next, page) = output.into_process_objects()?;
					objects.extend(page);
					if let Some(next) = next {
						pending.push_back(ProcessFactRead::Objects { after: Some(next) });
					}

					Ok(())
				},
				_ => Err(tg::error!(
					"received a non-process fact for a process search"
				)),
			},
			ProcessPhase::ObjectFinal { current, .. } => current
				.as_mut()
				.ok_or_else(|| tg::error!("received a fact without an active object search"))?
				.apply(state, read, output),
			ProcessPhase::ObjectInitial { search, .. } => search.apply(state, read, output),
		}
	}

	#[must_use]
	fn outcome(&self) -> Option<Outcome> {
		match self.phase {
			ProcessPhase::Complete(outcome) => Some(outcome),
			ProcessPhase::Facts { .. }
			| ProcessPhase::ObjectFinal { .. }
			| ProcessPhase::ObjectInitial { .. } => None,
		}
	}

	fn prepare_facts(
		&mut self,
		config: super::Config,
		principal: &tg::Principal,
		grants: &[tg::authorization::Grant],
		state: &mut State,
		facts: &ProcessFacts,
	) {
		self.objects = facts
			.objects
			.iter()
			.filter_map(|(object, kind)| aspect_matches(self.kind, *kind).then_some(object.clone()))
			.collect();
		let aspect_is_set = facts
			.process
			.as_ref()
			.is_some_and(|process| match self.kind {
				tangram_index::process::object::Kind::Command => process.set.command_objects,
				tangram_index::process::object::Kind::Error => process.set.error_objects,
				tangram_index::process::object::Kind::Log => process.set.log_objects,
				tangram_index::process::object::Kind::Output => process.set.output_objects,
			});
		if !aspect_is_set {
			let outcome = finish_process(state, &self.root, false);
			self.phase = ProcessPhase::Complete(outcome);

			return;
		}

		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let roots = self
			.objects
			.iter()
			.map(|object| {
				(
					tg::Id::from(object.clone()),
					permission,
					self.root.2.clone(),
				)
			})
			.collect::<Vec<_>>();
		for root in &roots {
			state.add_derived_dependency(root, self.root.clone());
		}
		state.complete_derived(&self.root);
		if state.is_verified(&self.root) {
			self.phase = ProcessPhase::Complete(Outcome::Verified);

			return;
		}
		let search = AncestorOrDescendantSearch::new(config, principal, &roots, grants, state);
		self.phase = ProcessPhase::ObjectInitial { roots, search };
	}
}

async fn execute_reads<E>(
	client: &facts::Client<E>,
	reads: Vec<Read>,
) -> Result<ControlFlow<Vec<(Read, ReadOutput)>, E>, tg::Error>
where
	E: Clone + Send + Sync + 'static,
{
	let results = futures::future::try_join_all(reads.into_iter().map(|read| {
		let client = client.clone();
		async move {
			let output = execute_read(&client, &read).await?;

			Ok::<_, tg::Error>((read, output))
		}
	}))
	.await?;
	let mut outputs = Vec::with_capacity(results.len());
	for (read, output) in results {
		let output = match output {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		outputs.push((read, output));
	}

	Ok(ControlFlow::Break(outputs))
}

async fn execute_grant_search<E>(
	client: &facts::Client<E>,
	mut search: GrantSearch,
	lookup: Option<&crate::cache::Lookup<'_>>,
) -> Result<ControlFlow<GrantSearch, (GrantSearch, E)>, tg::Error>
where
	E: Clone + Send + Sync + 'static,
{
	search.state.check_cache = lookup.is_some();
	while !search.complete() {
		let reads = if search.inflight.is_empty() {
			search.take_reads(client.concurrency())?
		} else {
			search.inflight.clone()
		};
		let (cached, reads): (Vec<_>, Vec<_>) = reads
			.into_iter()
			.partition(|read| matches!(read, Read::AncestorCache { .. }));
		if !cached.is_empty() {
			let keys = cached
				.iter()
				.map(|read| {
					let Read::AncestorCache { key, .. } = read else {
						unreachable!()
					};
					key
				})
				.collect::<Vec<_>>();
			let results = lookup.unwrap().read(&search.principal, &keys).await?;
			for (read, expires_at) in cached.into_iter().zip(results) {
				search.apply(read, ReadOutput::Cached(expires_at))?;
			}
		}
		search.inflight = reads.clone();
		let results = match execute_reads(client, reads).await? {
			ControlFlow::Break(results) => results,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue((search, error))),
		};
		search.inflight.clear();
		for (read, output) in results {
			search.apply(read, output)?;
		}
	}

	Ok(ControlFlow::Break(search))
}

async fn execute_read<E>(
	client: &facts::Client<E>,
	read: &Read,
) -> Result<ControlFlow<ReadOutput, E>, tg::Error>
where
	E: Clone + Send + Sync + 'static,
{
	macro_rules! read {
		($request:expr) => {{
			match client.read($request).await? {
				ControlFlow::Break(output) => output,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}};
	}

	let output = match read {
		Read::AncestorCache { .. } => unreachable!(),
		Read::AncestorChecks(checks) => {
			let mut values = Vec::with_capacity(checks.candidates().len());
			for candidate in checks.candidates() {
				let mut value = true;
				for check in candidate.checks() {
					let output = read!(check.request());
					if !check_matches_output(check, output)? {
						value = false;

						break;
					}
				}
				values.push(value);
			}

			ReadOutput::Bools(values)
		},
		Read::AncestorNode { read, .. } => match read {
			super::search::AncestorNodeRead::Delegations {
				after,
				limit,
				resource,
			} => {
				let output = read!(facts::Request::Delegations {
					after: after.clone(),
					limit: *limit,
					resource: resource.clone()
				});
				let facts::Output::Delegations { delegations, next } = output else {
					return Err(tg::error!("expected delegation facts"));
				};
				ReadOutput::Delegations { delegations, next }
			},

			super::search::AncestorNodeRead::Group { group } => {
				let output = read!(facts::Request::Group {
					group: group.clone(),
				});
				let group = output.into_group()?;

				ReadOutput::Group(group)
			},
			super::search::AncestorNodeRead::ObjectProcesses {
				after,
				limit,
				object,
			} => {
				let output = read!(facts::Request::ObjectProcesses {
					after: after.clone(),
					limit: *limit,
					object: object.clone(),
				});
				let (next, processes) = output.into_object_processes()?;

				ReadOutput::ObjectProcesses { next, processes }
			},
			super::search::AncestorNodeRead::ProcessPrincipals { process } => {
				let output = read!(facts::Request::Process {
					process: process.clone(),
				});
				let principals = output
					.into_process()?
					.map(|process| (process.creator, process.owner));

				ReadOutput::Principals(principals)
			},
			super::search::AncestorNodeRead::ResourcePermissions {
				after,
				limit,
				resource,
			} => {
				let output = read!(facts::Request::ResourcePermissions {
					after: after.clone(),
					limit: *limit,
					resource: resource.clone(),
				});
				let (next, permissions) = output.into_permissions()?;

				ReadOutput::Permissions { next, permissions }
			},
			super::search::AncestorNodeRead::SandboxPrincipals { sandbox } => {
				let output = read!(facts::Request::SandboxPrincipals {
					sandbox: sandbox.clone(),
				});
				let principals = output.into_sandbox_principals()?;

				ReadOutput::Principals(principals)
			},
			super::search::AncestorNodeRead::Secret { secret } => {
				let output = read!(facts::Request::Secret {
					secret: secret.clone(),
				});
				let secret = output.into_secret()?;

				ReadOutput::Secret(secret)
			},
			super::search::AncestorNodeRead::Tag { tag } => {
				let output = read!(facts::Request::Tag { tag: tag.clone() });
				let tag = output.into_tag()?;

				ReadOutput::Tag(tag)
			},
		},
		Read::DescendantChecks(checks) => {
			let mut values = Vec::with_capacity(checks.candidates().len());
			for candidate in checks.candidates() {
				let mut value = false;
				for proof in candidate.proofs() {
					value = true;
					for check in proof {
						let output = read!(check.request());
						if !check_matches_output(check, output)? {
							value = false;

							break;
						}
					}
					if value {
						break;
					}
				}
				values.push(value);
			}

			ReadOutput::Bools(values)
		},
		Read::GroupMembers {
			after,
			group,
			limit,
			..
		} => {
			let output = read!(facts::Request::GroupMembers {
				after: after.clone(),
				group: group.clone(),
				limit: *limit,
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::Member {
			limit,
			member,
			read,
			..
		} => match read {
			super::search::MemberRead::Groups { after } => {
				let output = read!(facts::Request::MemberGroups {
					after: after.clone(),
					limit: *limit,
					member: member.clone(),
				});
				let (next, groups) = output.into_member_groups()?;

				ReadOutput::MemberGroups { groups, next }
			},
			super::search::MemberRead::Organizations { after } => {
				let output = read!(facts::Request::MemberOrganizations {
					after: after.clone(),
					limit: *limit,
					member: member.clone(),
				});
				let (next, organizations) = output.into_member_organizations()?;

				ReadOutput::MemberOrganizations {
					next,
					organizations,
				}
			},
		},
		Read::ProcessObjectDescendants {
			after,
			limit,
			object,
			..
		} => {
			let output = read!(facts::Request::ObjectChildren {
				after: after.clone(),
				limit: *limit,
				object: object.clone()
			});
			let (next, ids) = output.into_ids()?;
			ReadOutput::Ids { ids, next }
		},
		Read::ObjectChildren {
			after,
			limit,
			object,
			..
		}
		| Read::SubtreeObjectChildren {
			after,
			limit,
			object,
			..
		} => {
			if matches!(read, Read::SubtreeObjectChildren { .. }) {
				let output = read!(facts::Request::ObjectIndexed {
					object: object.clone(),
				});
				if !output.into_bool()? {
					return Ok(ControlFlow::Break(ReadOutput::Missing));
				}
			}
			let output = read!(facts::Request::ObjectChildren {
				after: after.clone(),
				limit: *limit,
				object: object.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::Delegation {
			after,
			limit,
			read,
			resource,
			..
		} => {
			let request = match read {
				super::search::DelegationRead::Delegations => facts::Request::Delegations {
					after: after.clone(),
					limit: *limit,
					resource: resource.clone(),
				},
				super::search::DelegationRead::ObjectParents => facts::Request::ObjectParents {
					after: after.clone(),
					limit: *limit,
					object: resource.clone().try_into()?,
				},
				super::search::DelegationRead::ObjectProcesses => facts::Request::ObjectProcesses {
					after: after.clone(),
					limit: *limit,
					object: resource.clone().try_into()?,
				},
				super::search::DelegationRead::ProcessParents => facts::Request::ProcessParents {
					after: after.clone(),
					limit: *limit,
					process: resource.clone().try_into()?,
				},
			};
			let output = read!(request);
			match read {
				super::search::DelegationRead::Delegations => {
					let facts::Output::Delegations { delegations, next } = output else {
						return Err(tg::error!("expected delegation facts"));
					};
					ReadOutput::Delegations { delegations, next }
				},
				super::search::DelegationRead::ObjectProcesses => {
					let (next, processes) = output.into_object_processes()?;
					ReadOutput::ObjectProcesses { next, processes }
				},
				super::search::DelegationRead::ObjectParents
				| super::search::DelegationRead::ProcessParents => {
					let (next, ids) = output.into_ids()?;
					ReadOutput::Ids { ids, next }
				},
			}
		},

		Read::ObjectParents {
			after,
			limit,
			object,
			..
		} => {
			let output = read!(facts::Request::ObjectParents {
				after: after.clone(),
				limit: *limit,
				object: object.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::OrganizationMembers {
			after,
			limit,
			organization,
			..
		} => {
			let output = read!(facts::Request::OrganizationMembers {
				after: after.clone(),
				limit: *limit,
				organization: organization.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::CreatorProcesses {
			after,
			limit,
			creator,
			..
		} => {
			let output = read!(facts::Request::CreatorProcesses {
				after: after.clone(),
				limit: *limit,
				creator: creator.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::CreatorSandboxes {
			after,
			limit,
			creator,
			..
		} => {
			let output = read!(facts::Request::CreatorSandboxes {
				after: after.clone(),
				limit: *limit,
				creator: creator.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::OwnerProcesses {
			after,
			limit,
			owner,
			..
		} => {
			let output = read!(facts::Request::OwnerProcesses {
				after: after.clone(),
				limit: *limit,
				owner: owner.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::OwnerSandboxes {
			after,
			limit,
			owner,
			..
		} => {
			let output = read!(facts::Request::OwnerSandboxes {
				after: after.clone(),
				limit: *limit,
				owner: owner.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::Process { process } => {
			let output = read!(facts::Request::Process {
				process: process.clone(),
			});
			let process = output.into_process()?;

			ReadOutput::Process(process)
		},
		Read::ProcessChildren {
			after,
			limit,
			process,
			..
		}
		| Read::SubtreeProcessChildren {
			after,
			limit,
			process,
			..
		} => {
			let output = read!(facts::Request::ProcessChildren {
				after: after.clone(),
				limit: *limit,
				process: process.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::ProcessObjectChildren {
			after,
			limit,
			process,
			..
		}
		| Read::ProcessObjects {
			after,
			limit,
			process,
		} => {
			let output = read!(facts::Request::ProcessObjects {
				after: after.clone(),
				limit: *limit,
				process: process.clone(),
			});
			let (next, objects) = output.into_process_objects()?;

			ReadOutput::ProcessObjects { next, objects }
		},
		Read::ProcessParents {
			after,
			limit,
			process,
			..
		} => {
			let output = read!(facts::Request::ProcessParents {
				after: after.clone(),
				limit: *limit,
				process: process.clone(),
			});
			let (next, ids) = output.into_ids()?;

			ReadOutput::Ids { ids, next }
		},
		Read::Resolve { selector, .. } => {
			let resource = match resolve(client, selector).await? {
				ControlFlow::Break(resource) => resource,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};

			ReadOutput::Resolved(resource)
		},
		Read::SubjectPermissions {
			after,
			limit,
			subject,
			..
		} => {
			let output = read!(facts::Request::SubjectPermissions {
				after: after.clone(),
				limit: *limit,
				subject: subject.clone(),
			});
			let (next, permissions) = output.into_permissions()?;

			ReadOutput::Permissions { next, permissions }
		},
	};

	Ok(ControlFlow::Break(output))
}

fn check_matches_output(check: &super::Check, output: facts::Output) -> tg::Result<bool> {
	let value = check.matches(output)?;

	Ok(value)
}

async fn resolve<E>(
	client: &facts::Client<E>,
	selector: &tg::Selector<tg::Id>,
) -> Result<ControlFlow<Option<(tg::Id, bool)>, E>, tg::Error>
where
	E: Clone + Send + Sync + 'static,
{
	match selector {
		tg::Selector::Id(id) => {
			let output = client.read(facts::Request::Id { id: id.clone() }).await?;
			let id = match output {
				ControlFlow::Break(output) => output.into_id()?,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};

			Ok(ControlFlow::Break(id.map(|id| (id, true))))
		},
		tg::Selector::Specifier(specifier) => {
			let mut prefixes = specifier.prefixes().collect::<Vec<_>>();
			prefixes.reverse();
			for prefixes in prefixes.chunks(client.concurrency()) {
				let results =
					futures::future::try_join_all(prefixes.iter().cloned().map(|specifier| {
						let client = client.clone();
						let request = facts::Request::Specifier {
							specifier: specifier.clone(),
						};
						async move {
							let output = client.read(request).await?;

							Ok::<_, tg::Error>((specifier, output))
						}
					}))
					.await?;
				for (prefix, output) in results {
					let id = match output {
						ControlFlow::Break(output) => output.into_id()?,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					if let Some(id) = id {
						let exact = &prefix == specifier;

						return Ok(ControlFlow::Break(Some((id, exact))));
					}
				}
			}

			Ok(ControlFlow::Break(None))
		},
	}
}

fn aspect_matches(
	wanted: tangram_index::process::object::Kind,
	actual: tangram_index::process::object::Kind,
) -> bool {
	match wanted {
		tangram_index::process::object::Kind::Command => actual.is_command(),
		tangram_index::process::object::Kind::Error => actual.is_error(),
		tangram_index::process::object::Kind::Log => actual.is_log(),
		tangram_index::process::object::Kind::Output => actual.is_output(),
	}
}

fn finish_process(state: &mut State, key: &Key, verified: bool) -> Outcome {
	if verified {
		state.verify_derived(key.clone());
	} else {
		state.deny_derived(key);
	}
	match state.outcome(key) {
		outcome @ (Outcome::Verified | Outcome::Denied) => outcome,
		Outcome::Exhausted => unreachable!(),
		Outcome::Pending => Outcome::Exhausted,
	}
}

fn context(
	principal: &tg::Principal,
	arg: &super::Arg,
	process_parent_delegation: bool,
) -> SearchContext {
	(
		principal.clone(),
		arg.grants.clone(),
		arg.subject.clone(),
		process_parent_delegation,
	)
}

fn normalize_permissions(
	resource: Option<&(tg::Id, bool)>,
	permissions: tg::authorization::permission::Set,
) -> tg::Result<Option<tg::authorization::permission::Set>> {
	let Some((resource, exact)) = resource else {
		return Ok(None);
	};
	if *exact {
		return Ok(Some(permissions));
	}

	super::permissions_for_specifier_prefix(resource, permissions)
}

fn principal_is_resource(principal: &tg::Principal, resource: &tg::Id) -> bool {
	matches!(principal, tg::Principal::Process(process) if tg::Id::from(process.clone()) == *resource)
}

#[cfg(test)]
mod tests {
	use {
		super::*,
		crate::batch::search::{AncestorNodeRead, MemberRead, Permission},
		std::{
			sync::{
				Arc,
				atomic::{AtomicUsize, Ordering},
			},
			time::Duration,
		},
		tokio::sync::Barrier,
	};

	mod budget;
	mod fanout;
	mod resume;

	#[test]
	fn a_direct_permission_is_evaluated_by_the_shared_policy() {
		let object = object(0);
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user.clone());
		let outcome = run(&[arg(object.clone().into(), None)], &principal, |read| {
			let Read::AncestorNode {
				key,
				read: AncestorNodeRead::ResourcePermissions { .. },
				..
			} = read
			else {
				return default_output(read);
			};
			let permission = Permission {
				direct: false,
				permission: key.1,
				resource: key.0.clone(),
				subject: tg::authorization::Subject::User(user.clone()),
			};
			ReadOutput::Permissions {
				next: None,
				permissions: vec![permission],
			}
		});

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn a_group_membership_is_evaluated_by_the_shared_policy() {
		let group = tg::group::Id::new();
		let object = object(0);
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user);
		let outcome = run(
			&[arg(object.clone().into(), None)],
			&principal,
			|read| match read {
				Read::AncestorNode {
					key,
					read: AncestorNodeRead::ResourcePermissions { .. },
					..
				} => {
					let permission = Permission {
						direct: false,
						permission: key.1,
						resource: key.0.clone(),
						subject: tg::authorization::Subject::Group(group.clone()),
					};
					ReadOutput::Permissions {
						next: None,
						permissions: vec![permission],
					}
				},
				Read::Member {
					read: MemberRead::Groups { .. },
					..
				} => ReadOutput::MemberGroups {
					groups: vec![group.clone()],
					next: None,
				},
				_ => default_output(read),
			},
		);

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn ancestor_and_descendant_membership_searches_meet() {
		let descendant_group = tg::group::Id::new();
		let ancestor_group = tg::group::Id::new();
		let object = object(0);
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user.clone());
		let outcome = run(
			&[arg(object.clone().into(), None)],
			&principal,
			|read| match read {
				Read::AncestorNode {
					key,
					read: AncestorNodeRead::ResourcePermissions { .. },
					..
				} if key.0 == tg::Id::from(object.clone()) => {
					let permission = Permission {
						direct: false,
						permission: key.1,
						resource: key.0.clone(),
						subject: tg::authorization::Subject::Group(ancestor_group.clone()),
					};

					ReadOutput::Permissions {
						next: None,
						permissions: vec![permission],
					}
				},
				Read::GroupMembers { group, .. } if group == &ancestor_group => ReadOutput::Ids {
					ids: vec![descendant_group.clone().into()],
					next: None,
				},
				Read::Member {
					member,
					read: MemberRead::Groups { .. },
					..
				} if member == &tg::Id::from(user.clone()) => ReadOutput::MemberGroups {
					groups: vec![descendant_group.clone()],
					next: None,
				},
				_ => default_output(read),
			},
		);

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn ancestor_search_traverses_memberships_in_reverse() {
		let group = tg::group::Id::new();
		let object = object(0);
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user.clone());
		let mut config = super::super::Config::default();
		config.permissions.ancestor.max_depth = 1;
		config.permissions.descendant.max_nodes = 0;
		let outcome = run_with_config(
			&[arg(object.clone().into(), None)],
			config,
			&principal,
			|read| match read {
				Read::AncestorNode {
					key,
					read: AncestorNodeRead::ResourcePermissions { .. },
					..
				} => {
					let permission = Permission {
						direct: false,
						permission: key.1,
						resource: key.0.clone(),
						subject: tg::authorization::Subject::Group(group.clone()),
					};

					ReadOutput::Permissions {
						next: None,
						permissions: vec![permission],
					}
				},
				Read::GroupMembers {
					group: read_group, ..
				} if read_group == &group => ReadOutput::Ids {
					ids: vec![user.clone().into()],
					next: None,
				},
				_ => default_output(read),
			},
		);

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn descendant_search_traverses_memberships_forward() {
		let group = tg::group::Id::new();
		let object = object(0);
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user.clone());
		let mut config = super::super::Config::default();
		config.permissions.ancestor.max_nodes = 0;
		config.permissions.descendant.max_depth = 1;
		let outcome = run_with_config(
			&[arg(object.clone().into(), None)],
			config,
			&principal,
			|read| match read {
				Read::Member {
					member,
					read: MemberRead::Groups { .. },
					..
				} if member == &tg::Id::from(user.clone()) => ReadOutput::MemberGroups {
					groups: vec![group.clone()],
					next: None,
				},
				Read::SubjectPermissions {
					subject: tg::authorization::Subject::Group(read_group),
					..
				} if read_group == &group => {
					let permission = Permission {
						direct: false,
						permission: tg::authorization::Permission::Object(
							tg::authorization::permission::object::Permission::Node,
						),
						resource: object.clone().into(),
						subject: tg::authorization::Subject::Group(group.clone()),
					};

					ReadOutput::Permissions {
						next: None,
						permissions: vec![permission],
					}
				},
				_ => default_output(read),
			},
		);

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn a_missing_resource_is_denied_without_starting_a_search() {
		let object = object(0);
		let outcome = run(
			&[arg(object.into(), None)],
			&tg::Principal::Anonymous,
			|read| match read {
				Read::Resolve { .. } => ReadOutput::Resolved(None),
				_ => panic!("a missing resource must not start a permission search"),
			},
		);

		assert!(matches!(outcome[0], super::super::Outcome::Unsatisfied));
	}

	#[test]
	fn an_invalid_resource_permission_pair_is_denied_by_the_shared_policy() {
		let object = object(0);
		let permissions = tg::authorization::permission::Set::from_permission(
			tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Read,
			),
		);
		let arg = super::super::Arg {
			subject: None,
			requested: permissions,
			required: permissions,
			resource: tg::Selector::Id(object.into()),
			grants: Vec::new(),
		};
		let outcome = run(&[arg], &tg::Principal::Anonymous, default_output);

		assert!(matches!(outcome[0], super::super::Outcome::Unsatisfied));
	}

	#[tokio::test]
	async fn independent_grant_contexts_request_facts_concurrently() {
		let first = object(0);
		let second = object(1);
		let args = [
			arg(first.clone().into(), Some(empty_grant(object(2)))),
			arg(second.clone().into(), Some(empty_grant(object(3)))),
		];
		let active = Arc::new(AtomicUsize::new(0));
		let barrier = Arc::new(Barrier::new(2));
		let maximum = Arc::new(AtomicUsize::new(0));
		let (client, receiver) = facts::channel::<!>(2);
		let verify = Batch::verify(
			&args,
			client,
			super::super::Config::default(),
			&tg::Principal::Anonymous,
		);
		let provide = facts::serve(receiver, 2, {
			let active = active.clone();
			let barrier = barrier.clone();
			let maximum = maximum.clone();
			move |request| {
				let active = active.clone();
				let barrier = barrier.clone();
				let maximum = maximum.clone();
				async move {
					let output = match request {
						facts::Request::Id { id } => facts::Output::Id(Some(id)),
						facts::Request::Delegations { .. } => facts::Output::Delegations {
							delegations: Vec::new(),
							next: None,
						},
						facts::Request::ObjectParents { .. } => facts::Output::Ids {
							ids: Vec::new(),
							next: None,
						},
						facts::Request::ObjectProcesses { .. } => facts::Output::ObjectProcesses {
							next: None,
							processes: Vec::new(),
						},
						facts::Request::ResourcePermissions { .. } => {
							let current = active.fetch_add(1, Ordering::SeqCst) + 1;
							maximum.fetch_max(current, Ordering::SeqCst);
							barrier.wait().await;
							active.fetch_sub(1, Ordering::SeqCst);

							facts::Output::Permissions {
								next: None,
								permissions: Vec::new(),
							}
						},
						facts::Request::SubjectPermissions { .. } => facts::Output::Permissions {
							next: None,
							permissions: Vec::new(),
						},
						facts::Request::TargetTags { .. } => facts::Output::Tags {
							next: None,
							tags: Vec::new(),
						},
						request => panic!("received an unexpected fact request: {request:?}"),
					};

					Ok(ControlFlow::Break(output))
				}
			}
		});
		let (outcome, ()) = tokio::time::timeout(
			Duration::from_secs(1),
			futures::future::join(verify, provide),
		)
		.await
		.unwrap();
		let outcome = match outcome.unwrap() {
			ControlFlow::Break(outcome) => outcome
				.into_iter()
				.map(|result| result.outcome)
				.collect::<Vec<_>>(),
			ControlFlow::Continue(error) => match error {},
		};

		assert!(
			outcome
				.iter()
				.all(|outcome| matches!(outcome, super::super::Outcome::Unsatisfied))
		);
		assert_eq!(maximum.load(Ordering::SeqCst), 2);
	}

	#[test]
	fn process_subtree_uses_the_general_node_outcome_without_deriving_an_aspect() {
		let process = tg::process::Id::new();
		let resource = tg::Id::from(process);
		let node = (
			resource.clone(),
			tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Node,
			),
			None,
		);
		let subtree = (
			resource.clone(),
			tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Subtree,
			),
			None,
		);
		let mut state = State::default();
		state.deny_ancestor_or_descendant(&node);
		state.deny_ancestor_or_descendant(&subtree);
		let mut search = SubtreeEvaluation::new_process(
			&resource,
			tg::authorization::permission::process::Permission::Subtree,
			Outcome::Denied,
			None,
		)
		.unwrap();

		let reads = search
			.take_reads(
				super::super::Config::default(),
				&tg::Principal::Anonymous,
				&[],
				&mut state,
				1,
			)
			.unwrap();

		assert!(reads.is_empty());
		assert_eq!(search.outcome(), Some(Outcome::Denied));
	}

	#[test]
	fn process_parent_delegation_ignores_the_permission_source() {
		let matching = object(0);
		let mismatching = object(1);
		let process = tg::process::Id::new();
		let user = tg::user::Id::new();
		let principal = tg::Principal::User(user.clone());
		let args = [
			arg(matching.clone().into(), None),
			arg(mismatching.clone().into(), None),
		];
		let outcome = run(&args, &principal, |read| {
			let Read::AncestorNode {
				key,
				read: AncestorNodeRead::ResourcePermissions { .. },
				..
			} = read
			else {
				return default_output(read);
			};
			let permissions = if key.0 == tg::Id::from(matching.clone()) {
				vec![process_permission(&matching, &process, true, key.1)]
			} else if key.0 == tg::Id::from(mismatching.clone()) {
				vec![process_permission(&mismatching, &process, false, key.1)]
			} else if key.0 == tg::Id::from(process.clone()) {
				vec![Permission {
					direct: false,
					permission: key.1,
					resource: key.0.clone(),
					subject: tg::authorization::Subject::User(user.clone()),
				}]
			} else {
				Vec::new()
			};
			ReadOutput::Permissions {
				next: None,
				permissions,
			}
		});

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
		assert!(matches!(outcome[1], super::super::Outcome::Satisfied));
	}

	#[test]
	fn root_verification_completes_without_requesting_facts() {
		let object = object(0);
		let outcome = run(&[arg(object.into(), None)], &tg::Principal::Root, |_| {
			panic!("root verification must not request datastore facts")
		});

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
	}

	#[test]
	fn exact_grants_do_not_require_a_search_budget() {
		let object = object(0);
		let grant = tg::authorization::Grant {
			expires_at: i64::MAX,
			permissions: vec![tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			)],
			resource: object.clone().into(),
			root: None,
			subject: None,
			sync: None,
		};
		let args = [
			arg(object.clone().into(), Some(grant)),
			arg(object.into(), None),
		];
		let mut config = super::super::Config::default();
		for search in [
			&mut config.permissions.ancestor,
			&mut config.permissions.descendant,
		] {
			search.max_depth = 0;
			search.max_edges = 0;
			search.max_nodes = 0;
		}
		config.permissions.subtree.max_depth = 0;
		config.permissions.subtree.max_objects = 0;
		let outcomes = run_with_config(
			&args,
			config,
			&tg::Principal::Anonymous,
			|read| match read {
				Read::Resolve { .. } => default_output(read),
				_ => panic!("exact grants must not search the graph"),
			},
		);
		assert_eq!(outcomes[0], super::super::Outcome::Satisfied);
		assert_eq!(outcomes[1], super::super::Outcome::Exhausted);
	}

	#[test]
	fn grant_policy_is_isolated_between_batch_arguments() {
		let parent = object(0);
		let child = object(1);
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let grant = tg::authorization::Grant {
			expires_at: i64::MAX,
			permissions: vec![permission],
			resource: parent.clone().into(),
			root: None,
			subject: None,
			sync: None,
		};
		let args = [
			arg(child.clone().into(), Some(grant)),
			arg(child.clone().into(), None),
		];
		let outcome = run(&args, &tg::Principal::Anonymous, |read| match read {
			Read::ObjectChildren { object, .. } if object == &parent => ReadOutput::Ids {
				ids: vec![child.clone().into()],
				next: None,
			},
			Read::ObjectParents { object, .. } if object == &child => ReadOutput::Ids {
				ids: vec![parent.clone().into()],
				next: None,
			},
			_ => default_output(read),
		});

		assert!(matches!(outcome[0], super::super::Outcome::Satisfied));
		assert!(matches!(outcome[1], super::super::Outcome::Unsatisfied));
	}

	fn arg(resource: tg::Id, grant: Option<tg::authorization::Grant>) -> super::super::Arg {
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let permissions = tg::authorization::permission::Set::from_permission(permission);

		super::super::Arg {
			subject: None,
			requested: permissions,
			required: permissions,
			resource: tg::Selector::Id(resource),
			grants: grant.into_iter().collect(),
		}
	}

	fn empty_grant(resource: tg::object::Id) -> tg::authorization::Grant {
		tg::authorization::Grant {
			expires_at: i64::MAX,
			permissions: Vec::new(),
			resource: resource.into(),
			root: None,
			subject: None,
			sync: None,
		}
	}

	fn default_output(read: &Read) -> ReadOutput {
		match read {
			Read::AncestorCache { .. } => unreachable!(),
			Read::AncestorChecks(checks) => {
				ReadOutput::Bools(vec![false; checks.candidates().len()])
			},
			Read::DescendantChecks(checks) => {
				ReadOutput::Bools(vec![false; checks.candidates().len()])
			},
			Read::AncestorNode { read, .. } => match read {
				AncestorNodeRead::Delegations { .. } => ReadOutput::Delegations {
					delegations: Vec::new(),
					next: None,
				},
				AncestorNodeRead::Group { .. } => ReadOutput::Group(None),
				AncestorNodeRead::ObjectProcesses { .. } => ReadOutput::ObjectProcesses {
					next: None,
					processes: Vec::new(),
				},
				AncestorNodeRead::ResourcePermissions { .. } => ReadOutput::Permissions {
					next: None,
					permissions: Vec::new(),
				},
				AncestorNodeRead::ProcessPrincipals { .. }
				| AncestorNodeRead::SandboxPrincipals { .. } => ReadOutput::Principals(None),
				AncestorNodeRead::Secret { .. } => ReadOutput::Secret(None),
				AncestorNodeRead::Tag { .. } => ReadOutput::Tag(None),
			},
			Read::Member { read, .. } => match read {
				MemberRead::Groups { .. } => ReadOutput::MemberGroups {
					groups: Vec::new(),
					next: None,
				},
				MemberRead::Organizations { .. } => ReadOutput::MemberOrganizations {
					next: None,
					organizations: Vec::new(),
				},
			},
			Read::GroupMembers { .. } | Read::OrganizationMembers { .. } => ReadOutput::Ids {
				ids: Vec::new(),
				next: None,
			},
			Read::ObjectChildren { .. }
			| Read::ProcessObjectDescendants { .. }
			| Read::Delegation { .. }
			| Read::ObjectParents { .. }
			| Read::CreatorProcesses { .. }
			| Read::CreatorSandboxes { .. }
			| Read::OwnerProcesses { .. }
			| Read::OwnerSandboxes { .. }
			| Read::ProcessChildren { .. }
			| Read::ProcessParents { .. }
			| Read::Resolve { .. }
			| Read::SubtreeObjectChildren { .. }
			| Read::SubtreeProcessChildren { .. } => match read {
				Read::Resolve { selector, .. } => {
					let resource = match selector {
						tg::Selector::Id(id) => Some((id.clone(), true)),
						tg::Selector::Specifier(_) => None,
					};
					ReadOutput::Resolved(resource)
				},
				_ => ReadOutput::Ids {
					ids: Vec::new(),
					next: None,
				},
			},
			Read::Process { .. } => ReadOutput::Process(None),
			Read::ProcessObjectChildren { .. } | Read::ProcessObjects { .. } => {
				ReadOutput::ProcessObjects {
					next: None,
					objects: Vec::new(),
				}
			},
			Read::SubjectPermissions { .. } => ReadOutput::Permissions {
				next: None,
				permissions: Vec::new(),
			},
		}
	}

	fn object(value: u8) -> tg::object::Id {
		tg::object::Id::new(tg::object::Kind::Blob, &vec![value].into())
	}

	fn process_permission(
		resource: &tg::object::Id,
		subject: &tg::process::Id,
		direct: bool,
		permission: tg::authorization::Permission,
	) -> Permission {
		Permission {
			direct,
			permission,
			resource: resource.clone().into(),
			subject: tg::authorization::Subject::Process(subject.clone()),
		}
	}

	fn run(
		args: &[super::super::Arg],
		principal: &tg::Principal,
		output: impl FnMut(&Read) -> ReadOutput,
	) -> Vec<super::super::Outcome> {
		run_with_config(args, super::super::Config::default(), principal, output)
	}

	fn run_with_config(
		args: &[super::super::Arg],
		config: super::super::Config,
		principal: &tg::Principal,
		mut output: impl FnMut(&Read) -> ReadOutput,
	) -> Vec<super::super::Outcome> {
		let mut batch = Batch::new(args, config, principal).unwrap();
		while !batch.complete() {
			for read in batch.take_reads(4).unwrap() {
				let value = output(&read);
				batch.apply(read, value).unwrap();
			}
		}

		batch.into_outcomes().unwrap()
	}
}
