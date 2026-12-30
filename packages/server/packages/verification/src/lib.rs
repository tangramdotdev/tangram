use {
	self::proofs::Proofs,
	futures::{FutureExt as _, future::BoxFuture},
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		authorization::Outcome,
		config::{VerificationPermissions, verification_search_config},
		verify::{Arg as VerifyArg, Condition, Output},
	},
};

mod ancestors;
mod batch;
mod cache;
mod delegation;
mod principals;
mod proofs;
mod store;
#[cfg(test)]
mod tests;

pub use {
	self::batch::{Arg, verify_batch, verify_batch_with_principals},
	tangram_cache::permission::Entry,
};

/// The component.
pub struct Component {
	cache: store::PermissionCache,
}

#[derive(Clone, Copy, Debug)]
struct Authorization {
	expires_at: Option<i64>,
	permissions: tg::authorization::permission::Set,
}

#[derive(Clone)]
struct Item {
	ancestors: Vec<tg::Id>,
	conditions: Vec<Condition>,
	entries: Vec<Entry>,
	error: Option<tg::Error>,
	exhausted: bool,
	ignore_sync_errors: bool,
	indexed: Proofs,
	principal: tg::Principal,
	proofs: Proofs,
	requested: tg::authorization::permission::Set,
	required: tg::authorization::permission::Set,
	resource: tg::Selector<tg::Id>,
	storage: tg::storage::Set,
	stored: tg::storage::Set,
}

impl Component {
	#[must_use]
	pub fn new(arg: &tangram_server_core::component::Arg<'_>) -> Self {
		Self {
			cache: store::PermissionCache::new(
				arg.config
					.verification
					.permissions
					.cache
					.near_cache_capacity,
			),
		}
	}

	async fn verify_batch(
		&self,
		session: &Session,
		args: Vec<(tg::authorization::Subject, VerifyArg)>,
	) -> tg::Result<Vec<Output>> {
		// Batch checks with the same search and resolution settings, retaining the input order.
		let mut groups = std::collections::BTreeMap::new();
		for (position, (subject, arg)) in args.into_iter().enumerate() {
			let (principal, scope) = match subject {
				tg::authorization::Subject::Public => (tg::Principal::Anonymous, None),
				tg::authorization::Subject::Tag(_) => (tg::Principal::Anonymous, Some(subject)),
				_ => (subject.try_to_principal()?, None),
			};
			let search = arg.search;
			let searches = arg.searches.clone();
			let settings = (
				arg.searches.is_some(),
				arg.resolve_principals,
				arg.resolve_syncs,
				arg.current_sync.clone(),
				scope,
			);
			let item = Item::new(arg, principal)?;
			let unnamed = VerificationPermissions::is_unnamed(item.requested.kind());

			// Use the configured searches unless the arg overrides them.
			let searches = search.then(|| {
				searches.unwrap_or_else(|| {
					let config = &session.server.config.verification.permissions.searches;
					config.for_kind(item.requested.kind()).clone()
				})
			});
			let settings = (searches, settings);
			let key = (settings, unnamed);
			groups
				.entry(key)
				.or_insert_with(Vec::new)
				.push((position, item));
		}

		// Read the direct grants for distinct tag subjects together before checking each subject's remaining permissions.
		if groups.len() > 1 {
			let mut requests = Vec::new();
			let mut items = Vec::new();
			for (((_, (.., subject)), _), group) in &mut groups {
				let Some(subject) = subject else {
					continue;
				};
				for (_, item) in group {
					let arg = item.permission_args(Some(subject)).next();
					if let Some(arg) = arg {
						requests.push(arg);
						items.push(item);
					}
				}
			}
			if !requests.is_empty() {
				let outputs = session.server.index.get_permissions(&requests).await?;
				for (item, output) in items.into_iter().zip(outputs) {
					item.insert_permissions(&output.permissions, output.expires_at);
				}
			}
		}

		let mut outputs = Vec::new();
		for (
			((searches, (overridden, resolve_principals, resolve_syncs, current_sync, subject)), _),
			group,
		) in groups
		{
			let (positions, items): (Vec<_>, Vec<_>) = group.into_iter().unzip();
			let lookup = cache::Lookup {
				component: self,
				current_sync: current_sync.as_ref(),
				pending: BTreeSet::new(),
				resolve_principals,
				resolve_syncs,
				search_overrides: searches.as_ref().filter(|_| overridden),
				searches: searches.as_ref(),
				session,
			};
			let results = self
				.verify_batch_inner(&lookup, items, subject.as_ref())
				.await?;
			outputs.extend(positions.into_iter().zip(results));
		}
		outputs.sort_unstable_by_key(|(position, _)| *position);
		Ok(outputs.into_iter().map(|(_, output)| output).collect())
	}

	async fn verify_batch_inner(
		&self,
		lookup: &cache::Lookup<'_>,
		mut items: Vec<Item>,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<Vec<Output>> {
		let session = lookup.session;
		self.verify_direct(session, &mut items, subject).await?;
		self.verify_cached(lookup, &mut items, subject).await?;
		for item in &items {
			item.cache_indexed(session, subject).await;
		}

		if lookup.resolve_syncs {
			Self::check_sync_errors(&mut items)?;
		}

		// Log each exhausted search, because the caller does not report it to the client.
		for item in items.iter().filter(|item| item.exhausted && !item.proven()) {
			tracing::debug!(principal = ?item.principal, resource = ?item.resource, "the permission search was exhausted");
		}

		// Create the outputs.
		let requirements = items
			.iter()
			.map(|item| (item.required, item.storage))
			.collect::<Vec<_>>();
		let exhausted = items.iter().map(|item| item.exhausted).collect::<Vec<_>>();
		let stored = items.iter().map(|item| item.stored).collect();
		let conditions = items
			.iter_mut()
			.map(|item| std::mem::take(&mut item.conditions))
			.collect();
		let outputs = items
			.iter()
			.map(|item| item.proofs.output(item.requested))
			.collect();
		let outputs = Self::verify_outputs(outputs, stored, conditions, &requirements, &exhausted);

		Ok(outputs)
	}

	fn check_sync_errors(items: &mut [Item]) -> tg::Result<()> {
		// Return the error of a sync for an item that remains unproven.
		for item in items {
			if !item.ignore_sync_errors
				&& !item.proven()
				&& let Some(error) = item.error.take()
			{
				return Err(tg::error!(
					!error,
					"failed to verify the resource through a sync"
				));
			}
		}

		Ok(())
	}

	async fn verify_direct(
		&self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		let config = &session.server.config.verification.permissions;
		let physical_store = session.has_physical_store_access();
		for item in items.iter_mut() {
			// Allow physical store reads without supplying optional permissions for grants.
			if physical_store
				&& item.principal == session.context.principal
				&& matches!(&item.resource, tg::Selector::Id(id) if id.kind().is_object())
				&& matches!(item.required, tg::authorization::permission::Set::Object(_))
			{
				item.insert_direct(item.required);
			}

			// Apply unrestricted reads before checking the principal.
			if !config.unnamed && matches!(item.resource, tg::Selector::Id(_)) {
				let mut permissions = item.requested.empty_like();
				for permission in item.requested.iter() {
					if !config.requires_permission(permission) {
						permissions.insert(permission.into());
					}
				}
				item.insert_direct(permissions);
				if permissions.contains(item.requested) {
					continue;
				}
			}

			// Prove the permissions that the principal has on every resource or on its own resource.
			if subject.is_none()
				&& (matches!(item.principal, tg::Principal::Root)
					|| (session.context.origin == tangram_server_core::context::Origin::Host
						&& matches!(
							&item.principal,
							tg::Principal::Runner(runner)
								if session
									.server
									.components
									.runner
									.local_runner_id(&session.server)
									.as_ref()
									== Some(runner)
						))
					|| Self::principal_is_resource(item)
					|| self.sandbox_owns_process(session, item).await?)
			{
				item.insert_direct(item.requested);
			}
		}

		// Read the storage.
		Self::read_storage(session, items).await?;

		Ok(())
	}

	fn principal_is_resource(item: &Item) -> bool {
		let tg::Selector::Id(id) = &item.resource else {
			return false;
		};
		item.principal.to_id().as_ref() == Some(id)
			&& matches!(
				(item.requested, &item.principal),
				(
					tg::authorization::permission::Set::Process(_),
					tg::Principal::Process(_)
				) | (
					tg::authorization::permission::Set::Sandbox(_),
					tg::Principal::Sandbox(_)
				) | (
					tg::authorization::permission::Set::User(_),
					tg::Principal::User(_)
				)
			)
	}

	async fn sandbox_owns_process(&self, session: &Session, item: &Item) -> tg::Result<bool> {
		let (
			tg::Selector::Id(id),
			tg::authorization::permission::Set::Process(_),
			tg::Principal::Sandbox(sandbox),
		) = (&item.resource, item.requested, &item.principal)
		else {
			return Ok(false);
		};
		let Ok(process) = tg::process::Id::try_from(id.clone()) else {
			return Ok(false);
		};
		if let Some(process_sandbox) = session
			.server
			.components
			.runner
			.state()
			.try_get_process_sandbox(&process)
		{
			return Ok(process_sandbox == *sandbox);
		}
		let output = session
			.server
			.components
			.process
			.try_get_process_local_inner(session, &process, false)
			.await?;
		let owns = output.is_some_and(|output| output.data.sandbox.as_ref() == Some(sandbox));

		Ok(owns)
	}

	async fn verify_index(
		&self,
		lookup: &cache::Lookup<'_>,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
		search: bool,
		delegations: &[&delegation::Delegation],
	) -> tg::Result<()> {
		let session = lookup.session;
		if !search || items.iter().all(Item::proven) {
			return Ok(());
		}

		let positions = Self::unproven(items);
		Self::verify_initial(lookup, items, subject, &positions, delegations).await?;
		if items.iter().all(Item::proven) {
			return Ok(());
		}

		// A missing object's bytes can only arrive through writes. Named permissions
		// come from database writes. Neither case needs an update snapshot.
		use tg::authorization::permission::Set;
		let storage_only = items.iter().all(|item| {
			item.required.is_empty()
				&& match item.storage {
					tg::storage::Set::Object(storage) => {
						tg::object::storage::Set::NODE.contains(storage)
					},
					tg::storage::Set::Process(storage) => {
						tg::process::storage::Set::NODE.contains(storage)
					},
				}
		});
		let named_only = items.iter().all(|item| {
			item.storage.is_empty()
				&& matches!(
					item.required,
					Set::Group(_)
						| Set::Organization(_)
						| Set::Tag(_)
						| Set::Secret(_)
						| Set::User(_)
				)
		});
		if delegations.is_empty() && (storage_only || named_only) {
			tangram_server_core::checkpoint!(session.server, "verification.index.wait").await;
			if storage_only {
				session.wait_for_index_writes().await?;
			} else {
				session.wait_for_database_index_writes().await?;
			}
			Self::read_index(session, items, subject, delegations).await?;
		} else {
			let snapshot = Self::await_writes(session, items, subject, delegations).await?;
			let now = session.server.clock.unix_timestamp();
			let root_storage = delegations
				.iter()
				.any(|d| d.needs_storage_update(&items[d.position], now));
			let updates = Self::required_updates(items, &session.server.config.index, root_storage);
			if !updates.is_empty() {
				session.wait_for_index_updates(snapshot, updates).await?;
				Self::read_index(session, items, subject, delegations).await?;
			}
		}
		self.verify_final(lookup, items, subject, delegations)
			.await?;

		Ok(())
	}

	async fn verify_initial(
		lookup: &cache::Lookup<'_>,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
		positions: &[usize],
		delegations: &[&delegation::Delegation],
	) -> tg::Result<()> {
		let session = lookup.session;
		let Some(searches) = lookup.searches else {
			return Ok(());
		};
		if positions.is_empty() {
			return Ok(());
		}
		for position in positions {
			let item = &mut items[*position];
			tangram_server_core::checkpoint!(
				session.server,
				"verification.index",
				resource = %item.resource,
				storage = !item.stored.contains(item.storage),
			)
			.await;
		}

		// Search for the missing permissions using the initial limits.
		let named = &session
			.server
			.config
			.verification
			.permissions
			.searches
			.named;
		lookup
			.verify_principals(items, positions, subject, &named.initial)
			.await?;
		let config = verification_search_config(&searches.initial);
		delegation::search_index(lookup, items, delegations, config).await?;
		let (search_positions, args) = Self::search_args(items, positions, subject);
		let outputs = batch::search(lookup, args, config).await?;
		Self::apply_search(items, &search_positions, outputs);
		Self::read_storage(session, items).await?;

		Ok(())
	}

	async fn verify_final(
		&self,
		lookup: &cache::Lookup<'_>,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
		delegations: &[&delegation::Delegation],
	) -> tg::Result<()> {
		let session = lookup.session;
		let Some(searches) = lookup.searches else {
			return Ok(());
		};
		let positions = Self::unproven(items);
		if positions.is_empty() {
			return Ok(());
		}
		let named = &session
			.server
			.config
			.verification
			.permissions
			.searches
			.named;
		lookup
			.verify_principals(items, &positions, subject, &named.final_)
			.await?;
		let config = verification_search_config(&searches.final_);
		delegation::search_index(lookup, items, delegations, config).await?;
		let (search_positions, args) = Self::search_args(items, &positions, subject);
		let outputs = batch::search(lookup, args, config).await?;
		Self::apply_search(items, &search_positions, outputs);
		Self::read_storage(session, items).await?;

		// Prove the permissions of processes that the index has not recorded through their parents.
		for position in Self::unproven(items) {
			self.verify_process_parent(lookup, &mut items[position], config, subject)
				.await?;
		}

		Ok(())
	}

	fn search_args(
		items: &[Item],
		positions: &[usize],
		subject: Option<&tg::authorization::Subject>,
	) -> (Vec<usize>, Vec<(tg::Principal, Arg)>) {
		// Search for the missing required permissions, and for the missing optional permissions in the same search.
		let mut args = Vec::new();
		let mut search_positions = Vec::new();
		for position in positions {
			let item = &items[*position];
			let required = item.missing_permissions();
			if required.is_empty() {
				continue;
			}
			let mut requested = item.requested;
			requested.remove(item.permissions());
			let arg = Arg {
				entries: item.search_entries(),
				requested,
				required,
				resource: item.resource.clone(),
				subject: subject.cloned(),
			};
			args.push((item.principal.clone(), arg));
			search_positions.push(*position);
		}
		(search_positions, args)
	}

	fn apply_search(
		items: &mut [Item],
		positions: &[usize],
		outputs: Vec<tangram_index::verify::Output>,
	) {
		for (position, output) in std::iter::zip(positions, outputs) {
			let item = &mut items[*position];
			item.exhausted = output.outcome == Outcome::Exhausted;
			let output = Authorization {
				expires_at: output.expires_at,
				permissions: output.permissions,
			};
			item.insert_indexed(output);
		}
	}

	async fn await_writes(
		session: &Session,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
		delegations: &[&delegation::Delegation],
	) -> tg::Result<tangram_index::update::Snapshot> {
		// Retry direct grants and node storage as soon as the writes arrive.
		tangram_server_core::checkpoint!(session.server, "verification.index.wait").await;
		let snapshot = session
			.wait_for_index_writes_with_snapshot(tangram_server_core::indexer::Writes::Both)
			.await?;
		Self::read_index(session, items, subject, delegations).await?;

		Ok(snapshot)
	}

	async fn read_index(
		session: &Session,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
		delegations: &[&delegation::Delegation],
	) -> tg::Result<()> {
		Self::read_storage(session, items).await?;
		delegation::direct(session, items, subject, delegations).await?;
		Ok(())
	}

	fn required_updates(
		items: &[Item],
		index: &tangram_server_core::config::Index,
		root_storage: bool,
	) -> BTreeSet<tg::index::Update> {
		use tg::authorization::permission::Set;
		let mut updates = BTreeSet::new();
		if root_storage {
			updates.insert(tg::index::Update::StorageAndMetadata);
		}
		for item in items {
			// Only object permissions and process permissions covering objects can depend on an object put in FoundationDB.
			let objects = match item.missing_permissions() {
				Set::Object(set) if !set.is_empty() => {
					updates.insert(tg::index::Update::Permission);
					true
				},
				Set::Process(mut set) => {
					use tg::authorization::permission::process::Set;
					set.remove(Set::PARENT);
					if !set.is_empty() {
						updates.insert(tg::index::Update::Permission);
					}
					set.remove(Set::NODE);
					set.remove(Set::SUBTREE);
					!set.is_empty()
				},
				_ => false,
			};
			if objects && matches!(index, tangram_server_core::config::Index::Fdb(_)) {
				updates.insert(tg::index::Update::StorageAndMetadata);
			}

			// An object update can derive subtree storage only after a write has stored the node.
			let derived = match item.stored {
				tg::storage::Set::Object(stored) => {
					stored.contains(tg::object::storage::Set::NODE)
						&& !item.stored.contains(item.storage)
				},
				tg::storage::Set::Process(mut stored) => {
					stored.insert(tg::process::storage::Set::NODE);
					!tg::storage::Set::Process(stored).contains(item.storage)
				},
			};
			if derived {
				updates.insert(tg::index::Update::StorageAndMetadata);
			}
		}

		updates
	}

	async fn read_storage(session: &Session, items: &mut [Item]) -> tg::Result<()> {
		// Collect the resources whose storage is missing.
		let mut objects = Vec::new();
		let mut processes = Vec::new();
		for (position, item) in items.iter().enumerate() {
			if item.stored.contains(item.storage) {
				continue;
			}
			let tg::Selector::Id(id) = &item.resource else {
				return Err(tg::error!("a storage requirement requires a resource id"));
			};
			match item.storage {
				tg::storage::Set::Object(_) => {
					let id = tg::object::Id::try_from(id.clone()).map_err(|_| {
						tg::error!("the storage requirement does not match the resource")
					})?;
					objects.push((position, id));
				},
				tg::storage::Set::Process(_) => {
					let id = tg::process::Id::try_from(id.clone()).map_err(|_| {
						tg::error!("the storage requirement does not match the resource")
					})?;
					processes.push((position, id));
				},
			}
		}

		// Read the storage from the index.
		if !objects.is_empty() {
			let ids = objects.iter().map(|(_, id)| id.clone()).collect::<Vec<_>>();
			let outputs = session.server.index.try_get_objects(&ids).await?;
			for ((position, _), output) in std::iter::zip(objects, outputs) {
				if let Some(object) = output {
					items[position]
						.stored
						.insert(tg::storage::Set::Object(object.storage));
				}
			}
		}
		if !processes.is_empty() {
			let ids = processes
				.iter()
				.map(|(_, id)| id.clone())
				.collect::<Vec<_>>();
			let outputs = session.server.index.try_get_processes(&ids).await?;
			for ((position, _), output) in std::iter::zip(processes, outputs) {
				if let Some(process) = output {
					items[position]
						.stored
						.insert(tg::storage::Set::Process(process.storage));
				}
			}
		}

		Ok(())
	}

	/// Grant the permissions on a process that the index has not recorded whose subtree forms the process's parent grants, finding the parent in the runner's state or the process's control service.
	async fn verify_process_parent(
		&self,
		lookup: &cache::Lookup<'_>,
		item: &mut Item,
		config: tangram_index::verify::Config,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		let session = lookup.session;
		// Skip every item other than one of missing process permissions without storage.
		let tg::Selector::Id(resource) = &item.resource else {
			return Ok(());
		};
		let Ok(process) = tg::process::Id::try_from(resource.clone()) else {
			return Ok(());
		};
		let tg::authorization::permission::Set::Process(missing) = item.missing_permissions()
		else {
			return Ok(());
		};
		if missing.is_empty() || !item.storage.is_empty() {
			return Ok(());
		}

		// Find the parent of a process that the index has not recorded.
		let Some(parent) = self
			.try_get_unindexed_process_parent(session, &process)
			.await?
		else {
			return Ok(());
		};

		// Search for the subtree forms of the missing permissions on the parent.
		let mut subtree = tg::authorization::permission::process::Set::empty();
		for permission in missing.iter() {
			subtree.insert(
				tg::authorization::permission::process::Set::from_permission(
					permission.to_subtree(),
				),
			);
		}
		let subtree = tg::authorization::permission::Set::Process(subtree);
		let arg = Arg {
			entries: item.search_entries(),
			requested: subtree,
			required: subtree,
			resource: tg::Selector::Id(parent.into()),
			subject: subject.cloned(),
		};
		let output = batch::search(lookup, vec![(item.principal.clone(), arg)], config)
			.await?
			.pop()
			.ok_or_else(|| tg::error!("expected a parent verification outcome"))?;
		let tg::authorization::permission::Set::Process(parent_permissions) = output.permissions
		else {
			return Ok(());
		};

		// Grant each permission whose subtree form the parent grants.
		let mut granted = tg::authorization::permission::process::Set::empty();
		for permission in missing.iter() {
			let subtree = tg::authorization::permission::process::Set::from_permission(
				permission.to_subtree(),
			);
			if parent_permissions.contains(subtree) {
				granted.insert(
					tg::authorization::permission::process::Set::from_permission(permission),
				);
			}
		}
		if granted.is_empty() {
			return Ok(());
		}
		let output = Authorization {
			expires_at: output.expires_at,
			permissions: tg::authorization::permission::Set::Process(granted),
		};
		item.indexed.insert(item.requested, output);
		item.proofs.insert(item.requested, output);

		Ok(())
	}

	/// Get the parent of a process that the index has not recorded, from the runner's state or, waiting for the process's start, from its control service.
	async fn try_get_unindexed_process_parent(
		&self,
		session: &Session,
		process: &tg::process::Id,
	) -> tg::Result<Option<tg::process::Id>> {
		// Use the parent of a process that this runner runs.
		let state = session.server.components.runner.state();
		if let Some(sandbox) = state
			.processes()
			.get(process)
			.map(|entry| entry.value().clone())
			&& let Some(sandbox) = state.sandboxes().get_by_id(&sandbox)
			&& let Some(entry) = sandbox.processes.get(process)
		{
			return Ok(entry.parent.clone());
		}

		// Skip a process that the index has recorded, whose parent the index search already follows.
		if session
			.server
			.index
			.try_get_process(process)
			.await?
			.is_some()
		{
			return Ok(None);
		}

		// Skip a process whose ID is outside the proof window, since a process that is still queued has a recent ID.
		let now = session.server.clock.unix_timestamp();
		let now = now.to_u64().unwrap_or_default() * 1000;
		let window = session.server.config.process.id_proof_window;
		let window = window.as_millis().try_into().unwrap_or(u64::MAX);
		if process
			.timestamp()
			.is_none_or(|timestamp| timestamp.abs_diff(now) > window)
		{
			return Ok(None);
		}

		// Ask the process's control service.
		session
			.server
			.components
			.process
			.try_get_process_parent_from_control_service(session, process)
			.await
	}

	fn unproven(items: &[Item]) -> Vec<usize> {
		items
			.iter()
			.enumerate()
			.filter(|(_, item)| !item.proven())
			.map(|(position, _)| position)
			.collect()
	}

	fn verify_outputs(
		outputs: Vec<Option<Authorization>>,
		stored: Vec<tg::storage::Set>,
		conditions: Vec<Vec<Condition>>,
		requirements: &[(tg::authorization::permission::Set, tg::storage::Set)],
		exhausted: &[bool],
	) -> Vec<Output> {
		std::iter::zip(std::iter::zip(outputs, stored), conditions)
			.enumerate()
			.map(|(position, ((output, storage), conditions))| {
				let (required_permissions, required_storage) = requirements[position];
				let output = output.unwrap_or(Authorization {
					expires_at: None,
					permissions: required_permissions.empty_like(),
				});
				let permissions_satisfied = output.permissions.contains(required_permissions);
				let outcome = if permissions_satisfied && storage.contains(required_storage) {
					Outcome::Satisfied
				} else if exhausted[position] {
					Outcome::Exhausted
				} else {
					Outcome::Unsatisfied
				};
				Output {
					conditions,
					expires_at: output.expires_at,
					outcome,
					permissions: output.permissions,
					storage,
				}
			})
			.collect()
	}
}

impl Item {
	fn new(arg: VerifyArg, principal: tg::Principal) -> tg::Result<Self> {
		let VerifyArg {
			ancestors,
			ignore_sync_errors,
			optional,
			required,
			resource,
			storage,
			..
		} = arg;
		let empty = required.or(optional).map_or_else(
			|| match storage {
				Some(tg::storage::Set::Process(_)) => tg::authorization::permission::Set::Process(
					tg::authorization::permission::process::Set::empty(),
				),
				_ => tg::authorization::permission::Set::Object(
					tg::authorization::permission::object::Set::empty(),
				),
			},
			tg::authorization::permission::Set::empty_like,
		);
		let required = required.unwrap_or(empty);
		let mut requested = required;
		if let Some(optional) = optional {
			if !required.same_kind(optional) {
				return Err(tg::error!("incompatible permission kinds"));
			}
			requested.insert(optional);
		}
		let storage =
			storage.unwrap_or_else(|| tangram_server_core::verify::empty_storage(requested));
		let mut item = Self {
			ancestors,
			conditions: Vec::new(),
			entries: Vec::new(),
			error: None,
			exhausted: false,
			ignore_sync_errors,
			indexed: Proofs::default(),
			principal,
			proofs: Proofs::default(),
			requested,
			required,
			resource,
			storage,
			stored: storage.empty_like(),
		};

		// Initialize the empty permission set.
		let permissions = requested.empty_like();
		let output = Authorization {
			expires_at: None,
			permissions,
		};
		item.proofs.insert(requested, output);

		Ok(item)
	}

	fn permission_args(
		&self,
		subject: Option<&tg::authorization::Subject>,
	) -> impl Iterator<Item = tangram_index::permission::get::Arg> {
		let resource = match &self.resource {
			tg::Selector::Id(id) if !self.permissions().contains(self.requested) => Some(id),
			_ => None,
		};
		let subjects = match subject {
			Some(subject) => [Some(subject.clone()), None],
			None => [
				Some(tg::authorization::Subject::Public),
				(!self.principal.is_anonymous()).then(|| self.principal.to_subject()),
			],
		};
		subjects.into_iter().flatten().filter_map(move |subject| {
			Some(tangram_index::permission::get::Arg {
				resource: resource?.clone(),
				subject,
			})
		})
	}

	fn permissions(&self) -> tg::authorization::permission::Set {
		self.proofs
			.output(self.requested)
			.map_or_else(|| self.requested.empty_like(), |output| output.permissions)
	}

	fn missing_permissions(&self) -> tg::authorization::permission::Set {
		let mut permissions = self.required;
		permissions.remove(self.permissions());
		permissions
	}

	fn proven(&self) -> bool {
		self.permissions().contains(self.required) && self.stored.contains(self.storage)
	}

	fn insert_condition(&mut self, condition: Condition) {
		if let Some(entry) = self.conditions.iter_mut().find(|entry| {
			entry.permissions == condition.permissions
				&& entry.root == condition.root
				&& entry.subject == condition.subject
				&& entry.sync == condition.sync
		}) {
			entry.expires_at = entry.expires_at.max(condition.expires_at);
		} else {
			self.conditions.push(condition);
		}
	}

	fn insert_direct(&mut self, permissions: tg::authorization::permission::Set) {
		let output = Authorization {
			expires_at: None,
			permissions,
		};
		self.proofs.insert(self.requested, output);
	}

	fn search_entries(&self) -> Vec<(tg::Id, Entry)> {
		let tg::Selector::Id(resource) = &self.resource else {
			return Vec::new();
		};
		self.entries
			.iter()
			.cloned()
			.map(|entry| (resource.clone(), entry))
			.collect()
	}

	fn insert_entry(&mut self, entry: &Entry) {
		let mut permissions = self.requested.empty_like();
		for permission in self
			.requested
			.iter()
			.filter(|permission| entry.authorizes(*permission))
		{
			permissions.insert(tg::authorization::permission::Set::from_permission(
				permission,
			));
		}
		let output = Authorization {
			expires_at: Some(entry.expires_at),
			permissions,
		};
		self.proofs.insert(self.requested, output);
	}

	fn insert_permissions(
		&mut self,
		permissions: &[tg::authorization::Permission],
		expires_at: Option<i64>,
	) {
		let mut output = self.requested.empty_like();
		for permission in self.requested.iter().filter(|requested| {
			permissions
				.iter()
				.any(|permission| permission.implies(*requested))
		}) {
			output.insert(tg::authorization::permission::Set::from_permission(
				permission,
			));
		}
		let output = Authorization {
			expires_at,
			permissions: output,
		};
		self.insert_indexed(output);
	}

	fn insert_indexed(&mut self, output: Authorization) {
		self.indexed.insert(self.requested, output);
		self.proofs.insert(self.requested, output);
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::verify::Component for Component {
	fn start_cache(
		&self,
		server: &tangram_server_core::Server,
	) -> Option<tangram_futures::task::Task<()>> {
		self.cache.start(server)
	}
	fn close_cache(&self) {
		self.cache.close();
	}
	fn near_cache_permissions(
		&self,
		principal: &tg::Principal,
		resources: &[tg::Id],
		entry: &tangram_cache::permission::Entry,
		now: i64,
	) {
		self.cache
			.near_cache_permissions(principal, resources, entry, None, now);
	}
	fn cache_permissions(
		&self,
		key: tangram_cache::permission::Key,
		entry: tangram_cache::permission::Entry,
		parent: Option<tg::object::Id>,
		now: i64,
	) -> BoxFuture<'_, ()> {
		self.cache
			.cache_permissions(key, entry, parent, now)
			.boxed()
	}
	fn object_ancestors(
		&self,
		server: &tangram_server_core::Server,
		principal: &tg::Principal,
		id: &tg::object::Id,
	) -> Vec<tg::Id> {
		self.cache
			.object_ancestors(
				principal,
				id,
				server.config.verification.permissions.max_ancestor_hints,
				server.clock.unix_timestamp(),
			)
			.into_iter()
			.map(Into::into)
			.collect()
	}
	fn evict_permissions(&self, principal: tg::Principal) -> BoxFuture<'_, ()> {
		self.cache.evict_principal(principal).boxed()
	}
	fn verify_batch<'a>(
		&'a self,
		session: &'a Session,
		args: Vec<(tg::authorization::Subject, VerifyArg)>,
	) -> BoxFuture<'a, tg::Result<Vec<Output>>> {
		self.verify_batch(session, args).boxed()
	}
}
