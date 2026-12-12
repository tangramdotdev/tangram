use {
	self::proofs::Proofs,
	futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::FuturesUnordered},
	num::ToPrimitive as _,
	std::collections::BTreeSet,
	tangram_client::prelude::*,
	tangram_futures::stream::TryExt as _,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		authorization::{Outcome, Output as Authorization},
		verify::{Arg, Output, ProvenSync, VerifyBatchArg, empty_storage},
	},
};

mod proofs;
#[cfg(test)]
mod tests;

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

struct Item {
	bodies: Vec<tg::authorization::Body>,
	error: Option<tg::Error>,
	exhausted: bool,
	proofs: Proofs,
	requested: tg::authorization::permission::Set,
	required: tg::authorization::permission::Set,
	resource: tg::Selector<tg::Id>,
	storage: tg::storage::Set,
	stored: tg::storage::Set,
	syncs: Vec<ProvenSync>,
	target: tg::authorization::permission::Set,
	tokens: Vec<tg::authorization::Token>,
}

#[derive(Clone)]
struct SyncProof {
	body: tg::authorization::Body,
	principal: tg::Principal,
	sync: Option<tg::sync::Id>,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn verify_batch(
		&self,
		session: &Session,
		arg: VerifyBatchArg<'_>,
	) -> tg::Result<Vec<Output>> {
		let VerifyBatchArg {
			args,
			current_sync,
			defer_sync_errors,
			required,
			search,
			subject,
		} = arg;

		// Create the items.
		let mut items = args
			.into_iter()
			.map(|arg| Item::new(arg, required, subject.as_ref()))
			.collect::<tg::Result<Vec<_>>>()?;

		// Prove the items directly.
		self.verify_direct(session, &mut items, subject.as_ref())
			.await?;

		// Ask the syncs named by the tokens.
		Self::verify_syncs(session, &mut items, current_sync, search).await?;

		// Search the index as a last resort, or read only the subject's or the principal's permissions from the index when searching is not allowed.
		if search {
			self.verify_search(session, &mut items, subject.as_ref())
				.await?;
		} else if let Some(subject) = &subject {
			Self::verify_permissions_with_subjects(
				session,
				&mut items,
				std::slice::from_ref(subject),
			)
			.await?;
		} else {
			Self::verify_permissions(session, &mut items).await?;
		}

		// Return the error of a sync for an item that remains unproven, unless a later exhaustive verification will report it.
		for item in &mut items {
			if !defer_sync_errors
				&& !item.proven()
				&& let Some(error) = item.error.take()
			{
				return Err(tg::error!(
					!error,
					"failed to verify the resource through a sync"
				));
			}
		}

		// Create the outputs.
		let requirements = items
			.iter()
			.map(|item| (item.required, item.storage))
			.collect::<Vec<_>>();
		let exhausted = items.iter().map(|item| item.exhausted).collect::<Vec<_>>();
		let stored = items.iter().map(|item| item.stored).collect();
		let syncs = items
			.iter_mut()
			.map(|item| std::mem::take(&mut item.syncs))
			.collect();
		let outputs = items
			.iter()
			.map(|item| item.proofs.output(item.requested))
			.collect();
		let outputs = Self::verify_outputs(outputs, stored, syncs, &requirements, &exhausted);

		Ok(outputs)
	}

	async fn verify_direct(
		&self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		for item in items.iter_mut() {
			// Prove the permissions of the exact unconditional tokens.
			if let tg::Selector::Id(id) = &item.resource {
				let (exact, other) = std::mem::take(&mut item.tokens)
					.into_iter()
					.partition::<Vec<_>, _>(|token| {
						token.body.resource == *id && !token.body.is_scoped()
					});
				item.tokens = other;
				for token in exact {
					if !session
						.server
						.components
						.authorization
						.verify_token(session, &token)
					{
						continue;
					}
					item.insert_body(&token.body);
					item.bodies.push(token.body);
				}
			}

			// Prove the permissions that the principal has on every resource or on its own resource.
			if subject.is_none()
				&& (matches!(session.context.principal, tg::Principal::Root)
					|| (session.context.origin == tangram_server_core::context::Origin::Host
						&& matches!(
							&session.context.principal,
							tg::Principal::Runner(runner)
								if session
									.server
									.components
									.runner
									.local_runner_id(&session.server)
									.as_ref()
									== Some(runner)
						))
					|| Self::principal_is_resource(session, item)
					|| self.sandbox_owns_process(session, item).await?)
			{
				item.insert_all();
			}
		}

		// Read the storage.
		Self::read_storage(session, items).await?;

		Ok(())
	}

	fn principal_is_resource(session: &Session, item: &Item) -> bool {
		let tg::Selector::Id(id) = &item.resource else {
			return false;
		};
		session.context.principal.to_id().as_ref() == Some(id)
			&& matches!(
				(item.requested, &session.context.principal),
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
		) = (&item.resource, item.requested, &session.context.principal)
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

	async fn verify_syncs(
		session: &Session,
		items: &mut [Item],
		current_sync: Option<&tg::sync::Id>,
		search: bool,
	) -> tg::Result<()> {
		// Extract the scoped tokens so they are never treated as unconditional proofs by later phases.
		let mut proofs = Vec::with_capacity(items.len());
		for item in items.iter_mut() {
			let (scoped_tokens, other) = std::mem::take(&mut item.tokens)
				.into_iter()
				.partition::<Vec<_>, _>(|token| token.body.is_scoped());
			item.tokens = other;
			let tg::Selector::Id(id) = &item.resource else {
				proofs.push(Vec::new());
				continue;
			};
			if item.proven()
				|| !matches!(
					item.requested,
					tg::authorization::permission::Set::Object(_)
						| tg::authorization::permission::Set::Process(_)
				) {
				proofs.push(Vec::new());
				continue;
			}
			let item_proofs = scoped_tokens
				.into_iter()
				.filter_map(|token| {
					let subject = token.body.subject.as_ref()?;
					let principal = if subject.is_public() {
						tg::Principal::Anonymous
					} else {
						subject.try_to_principal().ok()?
					};
					let sync = token.body.sync.clone();

					if Self::sync_token_implied_permissions(&token.body, id).is_empty() {
						return None;
					}
					if !session
						.server
						.components
						.authorization
						.verify_token(session, &token)
					{
						return None;
					}
					Some(SyncProof {
						body: token.body,
						principal,
						sync,
					})
				})
				.collect::<Vec<_>>();
			proofs.push(item_proofs);
		}

		// Check direct permissions (or storage for Root) in the index first, avoiding try_get_syncs on hits.
		Self::verify_syncs_direct_index(session, items, &proofs).await?;

		// Collect the syncs that still need resolution for unproven items.
		let ids = std::iter::zip(items.iter(), &proofs)
			.filter(|(item, _)| !item.proven())
			.flat_map(|(_, item_proofs)| item_proofs.iter().filter_map(|proof| proof.sync.clone()))
			.collect::<BTreeSet<_>>()
			.into_iter()
			.collect::<Vec<_>>();

		// Get the syncs that the index records as finished, whose permissions are already indexed.
		let finished = if ids.is_empty() {
			BTreeSet::new()
		} else {
			session
				.server
				.index
				.try_get_syncs(&ids)
				.await?
				.into_iter()
				.zip(ids)
				.filter_map(|(sync, id)| sync.map(|_| id))
				.collect::<BTreeSet<_>>()
		};

		// For finished syncs and principal-only tokens that missed the direct check, search the index when searching is enabled.
		if search {
			Self::verify_syncs_search_index(session, items, &proofs, Some(&finished)).await?;
		}

		// Ask each remaining unfinished sync for what each unproven item is missing.
		let mut aborts = vec![Vec::new(); items.len()];
		let mut futures = FuturesUnordered::new();
		let mut asked = vec![Vec::new(); items.len()];
		for (position, (item, item_proofs)) in std::iter::zip(items.iter(), proofs).enumerate() {
			let tg::Selector::Id(id) = &item.resource else {
				continue;
			};
			if item.proven() {
				continue;
			}
			let missing = item.missing_permissions();
			let storage = if item.stored.contains(item.storage) {
				empty_storage(missing)
			} else {
				item.storage
			};
			for proof in item_proofs {
				let Some(sync) = proof.sync.clone() else {
					continue;
				};
				if finished.contains(&sync) || Some(&sync) == current_sync {
					continue;
				}
				let implied = Self::sync_token_implied_permissions(&proof.body, id);
				let mut permissions = missing.empty_like();
				for permission in missing.iter() {
					if implied.contains(tg::authorization::permission::Set::from_permission(
						permission,
					)) {
						permissions.insert(tg::authorization::permission::Set::from_permission(
							permission,
						));
					}
				}
				if permissions.is_empty() && storage.is_empty() {
					continue;
				}
				let root = if proof.body.resource == *id {
					proof.body.root.clone().map(tg::Id::from)
				} else {
					Some(proof.body.resource.clone())
				};
				let root_permissions = root
					.as_ref()
					.filter(|_| proof.body.resource != *id)
					.map(|_| Self::permission_set_from_body(&proof.body));
				let arg = tg::sync::service::VerifyArg {
					node: id.clone(),
					permissions,
					principal: Some(proof.principal.clone()),
					root,
					root_permissions,
					storage,
				};
				let (abort, registration) = futures::future::AbortHandle::new_pair();
				aborts[position].push(abort);
				let body = proof.body.clone();
				asked[position].push(proof);
				let remaining = body
					.expires_at
					.saturating_sub(session.server.clock.unix_timestamp())
					.saturating_add(1);
				let duration =
					std::time::Duration::from_secs(u64::try_from(remaining).unwrap_or_default());
				let future = async move {
					let request = session
						.server
						.components
						.sync
						.request_sync_verification(&sync, arg);
					session
						.server
						.clock
						.timeout(duration, request)
						.await
						.unwrap_or(Ok(None))
				};
				let future = futures::future::Abortable::new(future, registration)
					.map(move |result| (position, body, result.ok()));
				futures.push(future.boxed());
			}
		}

		// Apply each answer, and stop asking for an item once it is proven.
		while let Some((position, body, result)) = futures.next().await {
			let item = &mut items[position];
			if body
				.validate_at(session.server.clock.unix_timestamp())
				.is_err()
			{
				continue;
			}
			match result {
				None | Some(Ok(None)) => {},
				Some(Ok(Some(output))) => {
					item.insert_sync_output(session, &output, &body)?;
				},
				Some(Err(error)) => {
					tracing::trace!(%error, "a sync verification request failed");
					item.error.get_or_insert(error);
				},
			}
			if item.proven() {
				for abort in &aborts[position] {
					abort.abort();
				}
			}
		}

		// Re-check the index for unproven items whose sync finished and stopped its service before answering.
		let any_unproven = std::iter::zip(items.iter(), &asked)
			.any(|(item, item_proofs)| !item.proven() && !item_proofs.is_empty());
		if any_unproven {
			Self::verify_syncs_direct_index(session, items, &asked).await?;
			if search {
				Self::verify_syncs_search_index(session, items, &asked, None).await?;
			}
			for item in items.iter_mut() {
				if item.proven() {
					item.error = None;
				}
			}
		}

		Ok(())
	}

	async fn verify_syncs_direct_index(
		session: &Session,
		items: &mut [Item],
		proofs: &[Vec<SyncProof>],
	) -> tg::Result<()> {
		let mut direct_args = Vec::new();
		let mut direct_meta = Vec::new();
		let mut root_objects = Vec::new();
		let mut root_object_meta = Vec::new();
		let mut root_processes = Vec::new();
		let mut root_process_meta = Vec::new();
		for (position, (item, item_proofs)) in std::iter::zip(items.iter(), proofs).enumerate() {
			if item.proven() {
				continue;
			}
			let tg::Selector::Id(id) = &item.resource else {
				continue;
			};
			for (proof_index, proof) in item_proofs.iter().enumerate() {
				if proof
					.body
					.validate_at(session.server.clock.unix_timestamp())
					.is_err()
					|| proof.body.resource != *id
				{
					continue;
				}
				if proof.principal.is_root() {
					if let Ok(object) = tg::object::Id::try_from(id.clone()) {
						root_objects.push(object);
						root_object_meta.push((position, proof_index));
					} else if let Ok(process) = tg::process::Id::try_from(id.clone()) {
						root_processes.push(process);
						root_process_meta.push((position, proof_index));
					}
				} else {
					let arg = tangram_index::permission::get::Arg {
						resource: id.clone(),
						subject: proof.principal.to_subject(),
					};
					direct_args.push(arg);
					direct_meta.push((position, proof_index, false));
					if let Some(root) = &proof.body.root {
						direct_args.push(tangram_index::permission::get::Arg {
							resource: root.clone().into(),
							subject: proof.principal.to_subject(),
						});
						direct_meta.push((position, proof_index, true));
					}
				}
			}
		}
		let mut any_hit = false;
		if !direct_args.is_empty() {
			let outputs = session.server.index.get_permissions(&direct_args).await?;
			for ((position, proof_index, via_root), permissions) in
				std::iter::zip(direct_meta, outputs)
			{
				if via_root
					&& !permissions.iter().any(|permission| {
						*permission
							== tg::authorization::Permission::Object(
								tg::authorization::permission::object::Permission::Subtree,
							)
					}) {
					continue;
				}
				if permissions.is_empty() {
					continue;
				}
				any_hit = true;
				let proof = &proofs[position][proof_index];
				items[position].insert_scoped_permissions(&permissions, &proof.body, None);
			}
		}
		if !root_objects.is_empty() {
			let outputs = session.server.index.try_get_objects(&root_objects).await?;
			for ((position, proof_index), output) in std::iter::zip(root_object_meta, outputs) {
				let Some(object) = output else {
					continue;
				};
				let permissions = Self::object_permissions_from_storage(object.storage);
				if permissions.is_empty() {
					continue;
				}
				any_hit = true;
				let proof = &proofs[position][proof_index];
				items[position]
					.stored
					.insert(tg::storage::Set::Object(object.storage));
				items[position].insert_scoped_permissions(&permissions, &proof.body, None);
			}
		}
		if !root_processes.is_empty() {
			let outputs = session
				.server
				.index
				.try_get_processes(&root_processes)
				.await?;
			for ((position, proof_index), output) in std::iter::zip(root_process_meta, outputs) {
				let Some(process) = output else {
					continue;
				};
				let permissions = Self::process_permissions_from_storage(process.storage);
				if permissions.is_empty() {
					continue;
				}
				any_hit = true;
				let proof = &proofs[position][proof_index];
				items[position]
					.stored
					.insert(tg::storage::Set::Process(process.storage));
				items[position].insert_scoped_permissions(&permissions, &proof.body, None);
			}
		}
		if any_hit {
			Self::read_storage(session, items).await?;
		}

		Ok(())
	}

	async fn verify_syncs_search_index(
		session: &Session,
		items: &mut [Item],
		proofs: &[Vec<SyncProof>],
		finished: Option<&BTreeSet<tg::sync::Id>>,
	) -> tg::Result<()> {
		let config = tangram_server_core::config::verification_search_config(
			&session.server.config.verification.permissions.final_,
		);
		let mut same_args = Vec::new();
		let mut same_meta = Vec::new();
		let mut root_verify_args = Vec::new();
		let mut root_verify_meta = Vec::new();
		let mut root_objects = Vec::new();
		let mut root_object_meta = Vec::new();
		let mut root_processes = Vec::new();
		let mut root_process_meta = Vec::new();
		for (position, (item, item_proofs)) in std::iter::zip(items.iter(), proofs).enumerate() {
			if item.proven() {
				continue;
			}
			let tg::Selector::Id(id) = &item.resource else {
				continue;
			};
			let required = item.missing_permissions();
			let mut requested = item.requested;
			requested.remove(item.permissions());
			if requested.is_empty() {
				continue;
			}
			for (proof_index, proof) in item_proofs.iter().enumerate() {
				if proof
					.body
					.validate_at(session.server.clock.unix_timestamp())
					.is_err()
				{
					continue;
				}
				if let Some(finished) = finished
					&& let Some(sync) = &proof.sync
					&& !finished.contains(sync)
				{
					continue;
				}
				if proof.body.resource == *id {
					if proof.principal.is_root() {
						continue;
					}
					let arg = tangram_index::verify::Arg {
						requested,
						required,
						resource: item.resource.clone(),
						subject: Some(proof.principal.to_subject()),
						tokens: Vec::new(),
					};
					same_args.push(arg);
					same_meta.push((position, proof_index));
				} else if proof.principal.is_root() {
					if let Ok(object) = tg::object::Id::try_from(proof.body.resource.clone()) {
						root_objects.push(object);
						root_object_meta.push((position, proof_index));
					} else if let Ok(process) =
						tg::process::Id::try_from(proof.body.resource.clone())
					{
						root_processes.push(process);
						root_process_meta.push((position, proof_index));
					}
				} else {
					let root_set = Self::permission_set_from_body(&proof.body);
					let arg = tangram_index::verify::Arg {
						requested: root_set,
						required: root_set.empty_like(),
						resource: tg::Selector::Id(proof.body.resource.clone()),
						subject: Some(proof.principal.to_subject()),
						tokens: Vec::new(),
					};
					root_verify_args.push(arg);
					root_verify_meta.push((position, proof_index));
				}
			}
		}

		let mut any_hit = false;

		// Apply exact-resource search results.
		if !same_args.is_empty() {
			let outputs = session
				.server
				.index
				.verify_batch(&same_args, config, &tg::Principal::Anonymous)
				.await?;
			for ((position, proof_index), output) in std::iter::zip(same_meta, outputs) {
				if output.permissions.is_empty() {
					continue;
				}
				let proof = &proofs[position][proof_index];
				let permissions = output.permissions.iter().collect::<Vec<_>>();
				items[position].insert_scoped_permissions(
					&permissions,
					&proof.body,
					output.expires_at,
				);
				any_hit = true;
			}
		}

		// Collect proven root permissions for descendant checks, then verify reachability from each proven root to the target.
		let mut descendant_args = Vec::new();
		let mut descendant_meta = Vec::new();
		let mut push_descendant = |position: usize,
		                           proof_index: usize,
		                           root_permissions: Vec<tg::authorization::Permission>,
		                           root_expires_at: Option<i64>| {
			let proof = &proofs[position][proof_index];
			let filtered = root_permissions
				.into_iter()
				.filter(|permission| {
					permission.is_read_like() && proof.body.authorizes(*permission)
				})
				.collect::<Vec<_>>();
			if filtered.is_empty() {
				return;
			}
			let expires_at = root_expires_at.map_or(proof.body.expires_at, |expiration| {
				expiration.min(proof.body.expires_at)
			});
			let token = tg::authorization::Body {
				expires_at,
				permissions: filtered,
				resource: proof.body.resource.clone(),
				root: None,
				subject: None,
				sync: None,
			};
			let item = &items[position];
			let mut requested = item.requested;
			requested.remove(item.permissions());
			if requested.is_empty() {
				return;
			}
			let arg = tangram_index::verify::Arg {
				requested,
				required: requested.empty_like(),
				resource: item.resource.clone(),
				subject: None,
				tokens: vec![token],
			};
			descendant_args.push(arg);
			descendant_meta.push((position, proof_index, expires_at));
		};

		if !root_verify_args.is_empty() {
			let outputs = session
				.server
				.index
				.verify_batch(&root_verify_args, config, &tg::Principal::Anonymous)
				.await?;
			for ((position, proof_index), output) in std::iter::zip(root_verify_meta, outputs) {
				if output.permissions.is_empty() {
					continue;
				}
				let permissions = output.permissions.iter().collect::<Vec<_>>();
				push_descendant(position, proof_index, permissions, output.expires_at);
			}
		}
		if !root_objects.is_empty() {
			let outputs = session.server.index.try_get_objects(&root_objects).await?;
			for ((position, proof_index), output) in std::iter::zip(root_object_meta, outputs) {
				let Some(object) = output else {
					continue;
				};
				let permissions = Self::object_permissions_from_storage(object.storage);
				push_descendant(position, proof_index, permissions, None);
			}
		}
		if !root_processes.is_empty() {
			let outputs = session
				.server
				.index
				.try_get_processes(&root_processes)
				.await?;
			for ((position, proof_index), output) in std::iter::zip(root_process_meta, outputs) {
				let Some(process) = output else {
					continue;
				};
				let permissions = Self::process_permissions_from_storage(process.storage);
				push_descendant(position, proof_index, permissions, None);
			}
		}

		if !descendant_args.is_empty() {
			let descendant_outputs = session
				.server
				.index
				.verify_batch(&descendant_args, config, &tg::Principal::Anonymous)
				.await?;
			for ((position, proof_index, root_expires_at), output) in
				std::iter::zip(descendant_meta, descendant_outputs)
			{
				if output.permissions.is_empty() {
					continue;
				}
				let tg::Selector::Id(id) = &items[position].resource else {
					continue;
				};
				let proof = &proofs[position][proof_index];
				let implied = Self::sync_token_implied_permissions(&proof.body, id);
				let mut granted = items[position].requested.empty_like();
				for permission in output.permissions.iter() {
					if permission.is_read_like()
						&& implied.contains(tg::authorization::permission::Set::from_permission(
							permission,
						)) {
						granted.insert(tg::authorization::permission::Set::from_permission(
							permission,
						));
					}
				}
				if granted.is_empty() {
					continue;
				}
				let expires_at = output.expires_at.map_or(root_expires_at, |expiration| {
					root_expires_at.min(expiration)
				});
				let output = Authorization {
					expires_at: Some(expires_at),
					outcome: Outcome::Satisfied,
					permissions: granted,
				};
				items[position]
					.proofs
					.insert(items[position].requested, output);
				any_hit = true;
			}
		}

		if any_hit {
			Self::read_storage(session, items).await?;
		}

		Ok(())
	}

	fn permission_set_from_body(
		body: &tg::authorization::Body,
	) -> tg::authorization::permission::Set {
		let mut set = if body.resource.kind().is_object() {
			tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::empty(),
			)
		} else {
			tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::empty(),
			)
		};
		for permission in &body.permissions {
			set.insert(tg::authorization::permission::Set::from_permission(
				*permission,
			));
		}
		set
	}

	fn object_permissions_from_storage(
		storage: tg::object::storage::Set,
	) -> Vec<tg::authorization::Permission> {
		let mut permissions = Vec::new();
		if storage.contains(tg::object::storage::Set::NODE) {
			permissions.push(tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Node,
			));
		}
		if storage.contains(tg::object::storage::Set::SUBTREE) {
			permissions.push(tg::authorization::Permission::Object(
				tg::authorization::permission::object::Permission::Subtree,
			));
		}
		permissions
	}

	fn process_permissions_from_storage(
		storage: tg::process::storage::Set,
	) -> Vec<tg::authorization::Permission> {
		let mut permissions = Vec::new();
		for (flag, permission) in [
			(
				tg::process::storage::Set::NODE,
				tg::authorization::permission::process::Permission::Node,
			),
			(
				tg::process::storage::Set::NODE_COMMAND_OBJECTS,
				tg::authorization::permission::process::Permission::NodeCommandObjects,
			),
			(
				tg::process::storage::Set::NODE_ERROR_OBJECTS,
				tg::authorization::permission::process::Permission::NodeErrorObjects,
			),
			(
				tg::process::storage::Set::NODE_LOG_OBJECTS,
				tg::authorization::permission::process::Permission::NodeLogObjects,
			),
			(
				tg::process::storage::Set::NODE_OUTPUT_OBJECTS,
				tg::authorization::permission::process::Permission::NodeOutputObjects,
			),
			(
				tg::process::storage::Set::SUBTREE,
				tg::authorization::permission::process::Permission::Subtree,
			),
			(
				tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS,
				tg::authorization::permission::process::Permission::SubtreeCommandObjects,
			),
			(
				tg::process::storage::Set::SUBTREE_ERROR_OBJECTS,
				tg::authorization::permission::process::Permission::SubtreeErrorObjects,
			),
			(
				tg::process::storage::Set::SUBTREE_LOG_OBJECTS,
				tg::authorization::permission::process::Permission::SubtreeLogObjects,
			),
			(
				tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS,
				tg::authorization::permission::process::Permission::SubtreeOutputObjects,
			),
		] {
			if storage.contains(flag) {
				permissions.push(tg::authorization::Permission::Process(permission));
			}
		}
		permissions
	}

	fn sync_token_implied_permissions(
		body: &tg::authorization::Body,
		target: &tg::Id,
	) -> tg::authorization::permission::Set {
		let mut implied = if target.kind().is_object() {
			tg::authorization::permission::Set::Object(
				tg::authorization::permission::object::Set::empty(),
			)
		} else {
			tg::authorization::permission::Set::Process(
				tg::authorization::permission::process::Set::empty(),
			)
		};
		if body.resource == *target {
			if target.kind().is_object() {
				for permission in [
					tg::authorization::permission::object::Permission::Node,
					tg::authorization::permission::object::Permission::Subtree,
				] {
					let permission = tg::authorization::Permission::Object(permission);
					if body.authorizes(permission) {
						implied.insert(tg::authorization::permission::Set::from_permission(
							permission,
						));
					}
				}
			} else if target.kind() == tg::id::Kind::Process {
				for permission in [
					tg::authorization::permission::process::Permission::Node,
					tg::authorization::permission::process::Permission::NodeCommandObjects,
					tg::authorization::permission::process::Permission::NodeErrorObjects,
					tg::authorization::permission::process::Permission::NodeLogObjects,
					tg::authorization::permission::process::Permission::NodeOutputObjects,
					tg::authorization::permission::process::Permission::Subtree,
					tg::authorization::permission::process::Permission::SubtreeCommandObjects,
					tg::authorization::permission::process::Permission::SubtreeErrorObjects,
					tg::authorization::permission::process::Permission::SubtreeLogObjects,
					tg::authorization::permission::process::Permission::SubtreeOutputObjects,
				] {
					let permission = tg::authorization::Permission::Process(permission);
					if body.authorizes(permission) {
						implied.insert(tg::authorization::permission::Set::from_permission(
							permission,
						));
					}
				}
			}
			return implied;
		}
		if body.resource.kind().is_object() {
			if target.kind().is_object()
				&& body.authorizes(tg::authorization::Permission::Object(
					tg::authorization::permission::object::Permission::Subtree,
				)) {
				let mut set = tg::authorization::permission::object::Set::NODE;
				set.insert(tg::authorization::permission::object::Set::SUBTREE);
				implied = tg::authorization::permission::Set::Object(set);
			}
			return implied;
		}
		if body.resource.kind() == tg::id::Kind::Process {
			if target.kind().is_object() {
				let grants_objects = [
					tg::authorization::permission::process::Permission::NodeCommandObjects,
					tg::authorization::permission::process::Permission::NodeErrorObjects,
					tg::authorization::permission::process::Permission::NodeLogObjects,
					tg::authorization::permission::process::Permission::NodeOutputObjects,
				]
				.into_iter()
				.any(|permission| {
					body.authorizes(tg::authorization::Permission::Process(permission))
				});
				if grants_objects {
					let mut set = tg::authorization::permission::object::Set::NODE;
					set.insert(tg::authorization::permission::object::Set::SUBTREE);
					implied = tg::authorization::permission::Set::Object(set);
				}
			} else if target.kind() == tg::id::Kind::Process {
				for permission in [
					tg::authorization::permission::process::Permission::Node,
					tg::authorization::permission::process::Permission::NodeCommandObjects,
					tg::authorization::permission::process::Permission::NodeErrorObjects,
					tg::authorization::permission::process::Permission::NodeLogObjects,
					tg::authorization::permission::process::Permission::NodeOutputObjects,
					tg::authorization::permission::process::Permission::Subtree,
					tg::authorization::permission::process::Permission::SubtreeCommandObjects,
					tg::authorization::permission::process::Permission::SubtreeErrorObjects,
					tg::authorization::permission::process::Permission::SubtreeLogObjects,
					tg::authorization::permission::process::Permission::SubtreeOutputObjects,
				] {
					let subtree = tg::authorization::Permission::Process(permission.to_subtree());
					if body.authorizes(subtree) {
						implied.insert(tg::authorization::permission::Set::from_permission(
							tg::authorization::Permission::Process(permission),
						));
					}
				}
			}
		}
		implied
	}

	async fn verify_permissions(session: &Session, items: &mut [Item]) -> tg::Result<()> {
		// Get the subjects of the principal without its memberships.
		let principal = &session.context.principal;
		let mut subjects = vec![tg::authorization::Subject::Public];
		if !matches!(principal, tg::Principal::Anonymous) {
			subjects.push(principal.try_to_subject()?);
		}
		Self::verify_permissions_with_subjects(session, items, &subjects).await?;

		Ok(())
	}

	async fn verify_permissions_with_subjects(
		session: &Session,
		items: &mut [Item],
		subjects: &[tg::authorization::Subject],
	) -> tg::Result<()> {
		// Read the subjects' permissions on the resources of the items whose permissions are unproven.
		let mut args = Vec::new();
		for (position, item) in items.iter().enumerate() {
			if item.permissions().contains(item.target) {
				continue;
			}
			let tg::Selector::Id(id) = &item.resource else {
				continue;
			};
			for subject in subjects {
				let arg = tangram_index::permission::get::Arg {
					resource: id.clone(),
					subject: subject.clone(),
				};
				args.push((position, arg));
			}
		}
		Self::read_permissions(session, items, args, |_| true).await?;

		// Read the storage.
		Self::read_storage(session, items).await?;

		Ok(())
	}

	async fn read_permissions(
		session: &Session,
		items: &mut [Item],
		args: Vec<(usize, tangram_index::permission::get::Arg)>,
		filter: impl Fn(&tg::authorization::Permission) -> bool,
	) -> tg::Result<()> {
		if args.is_empty() {
			return Ok(());
		}
		let (positions, args): (Vec<_>, Vec<_>) = args.into_iter().unzip();
		let outputs = session.server.index.get_permissions(&args).await?;
		for (position, permissions) in std::iter::zip(positions, outputs) {
			let permissions = permissions
				.into_iter()
				.filter(|permission| filter(permission))
				.collect::<Vec<_>>();
			items[position].insert_permissions(&permissions);
		}
		Ok(())
	}

	async fn verify_search(
		&self,
		session: &Session,
		items: &mut [Item],
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
		// Collect the bodies of the remaining valid tokens of the unproven items.
		let positions = Self::unproven(items);
		if positions.is_empty() {
			return Ok(());
		}
		for position in &positions {
			let item = &mut items[*position];
			for token in std::mem::take(&mut item.tokens) {
				if !token.body.is_scoped()
					&& session
						.server
						.components
						.authorization
						.verify_token(session, &token)
				{
					item.bodies.push(token.body);
				}
			}
			let token_resource = item
				.bodies
				.iter()
				.map(|body| body.resource.to_string())
				.collect::<Vec<_>>()
				.join(",");
			tangram_server_core::checkpoint!(
				session.server,
				"verification.index",
				resource = %item.resource,
				storage = !item.stored.contains(item.storage),
				token_resource,
			)
			.await;
		}

		// Search with the initial configuration, and start awaiting indexing if the search outlasts the delay.
		let verification = &session.server.config.verification;
		let config = tangram_server_core::config::verification_search_config(
			&verification.permissions.initial,
		);
		let (search_positions, args) = Self::search_args(items, &positions, subject);
		let search = Self::search(session, args, config);
		tokio::pin!(search);
		let delayed = match verification.index.delay {
			Some(delay) => tokio::time::timeout(delay, &mut search).await.ok(),
			None => Some((&mut search).await),
		};
		let indexed = if let Some(outputs) = delayed {
			Self::apply_search(items, &search_positions, outputs?);
			false
		} else {
			let indexing = Self::await_indexing(session);
			tokio::pin!(indexing);
			tokio::select! {
				outputs = &mut search => {
					Self::apply_search(items, &search_positions, outputs?);
					Self::read_storage(session, items).await?;
					if Self::unproven(items).is_empty() {
						return Ok(());
					}
					indexing.await?;
				},
				result = &mut indexing => {
					result?;
					Self::apply_search(items, &search_positions, search.await?);
				},
			}
			true
		};
		Self::read_storage(session, items).await?;

		// Await indexing, then search with the final configuration.
		let positions = Self::unproven(items);
		if positions.is_empty() {
			return Ok(());
		}
		if !indexed {
			Self::await_indexing(session).await?;
		}
		let config = tangram_server_core::config::verification_search_config(
			&verification.permissions.final_,
		);
		let (search_positions, args) = Self::search_args(items, &positions, subject);
		let outputs = Self::search(session, args, config).await?;
		Self::apply_search(items, &search_positions, outputs);
		Self::read_storage(session, items).await?;

		// Prove the permissions of processes that the index has not recorded through their parents.
		for position in Self::unproven(items) {
			self.verify_process_parent(session, &mut items[position], config, subject)
				.await?;
		}

		Ok(())
	}

	fn search_args(
		items: &[Item],
		positions: &[usize],
		subject: Option<&tg::authorization::Subject>,
	) -> (Vec<usize>, Vec<tangram_index::verify::Arg>) {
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
			let arg = tangram_index::verify::Arg {
				requested,
				required,
				resource: item.resource.clone(),
				subject: subject.cloned(),
				tokens: item.bodies.clone(),
			};
			args.push(arg);
			search_positions.push(*position);
		}
		(search_positions, args)
	}

	async fn search(
		session: &Session,
		args: Vec<tangram_index::verify::Arg>,
		config: tangram_index::verify::Config,
	) -> tg::Result<Vec<tangram_index::verify::Output>> {
		if args.is_empty() {
			return Ok(Vec::new());
		}
		session
			.server
			.index
			.verify_batch(&args, config, &session.context.principal)
			.await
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
				outcome: output.outcome,
				permissions: output.permissions,
			};
			item.proofs.insert(item.requested, output);
		}
	}

	async fn await_indexing(session: &Session) -> tg::Result<()> {
		tangram_server_core::checkpoint!(session.server, "verification.index.wait").await;
		let arg = tg::index::Arg {
			database: true,
			..Default::default()
		};
		session
			.server
			.components
			.indexer
			.index(session, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to index"))?
			.try_last()
			.await
			.map_err(|error| tg::error!(!error, "failed to index"))?;

		Ok(())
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
		session: &Session,
		item: &mut Item,
		config: tangram_index::verify::Config,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<()> {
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
		let arg = tangram_index::verify::Arg {
			requested: subtree,
			required: subtree,
			resource: tg::Selector::Id(parent.into()),
			subject: subject.cloned(),
			tokens: item.bodies.clone(),
		};
		let output = session
			.server
			.index
			.verify_batch(&[arg], config, &session.context.principal)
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
			outcome: Outcome::Satisfied,
			permissions: tg::authorization::permission::Set::Process(granted),
		};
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
		syncs: Vec<Vec<ProvenSync>>,
		requirements: &[(tg::authorization::permission::Set, tg::storage::Set)],
		exhausted: &[bool],
	) -> Vec<Output> {
		std::iter::zip(std::iter::zip(outputs, stored), syncs)
			.enumerate()
			.map(|(position, ((output, storage), syncs))| {
				let (required_permissions, required_storage) = requirements[position];
				let output = output.unwrap_or(Authorization {
					expires_at: None,
					outcome: Outcome::Unsatisfied,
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
					expires_at: output.expires_at,
					outcome,
					permissions: output.permissions,
					storage,
					syncs,
				}
			})
			.collect()
	}
}

impl Item {
	fn new(
		arg: Arg,
		required: Option<tg::authorization::permission::Set>,
		subject: Option<&tg::authorization::Subject>,
	) -> tg::Result<Self> {
		let Arg {
			permissions: requested,
			resource,
			storage,
			tokens,
			trusted,
		} = arg;
		let required = required.unwrap_or(requested);
		if !requested.contains(required) {
			return Err(tg::error!(
				"the required permissions must be contained in the requested permissions"
			));
		}

		// Prove every requested permission for a subject, which has no optional permissions, and only the required permissions otherwise.
		let target = if subject.is_some() {
			requested
		} else {
			required
		};

		// Scoped verification must not borrow the caller's authority.
		let (tokens, trusted) = if subject.is_some() {
			(Vec::new(), None)
		} else {
			(tokens, trusted)
		};

		let mut item = Self {
			bodies: Vec::new(),
			error: None,
			exhausted: false,
			proofs: Proofs::default(),
			requested,
			required,
			resource,
			storage,
			stored: storage.empty_like(),
			syncs: Vec::new(),
			target,
			tokens,
		};

		// Prove the empty permissions and the trusted permissions.
		let permissions = trusted.unwrap_or_else(|| requested.empty_like());
		let output = Authorization {
			expires_at: None,
			outcome: Outcome::Satisfied,
			permissions,
		};
		item.proofs.insert(requested, output);

		Ok(item)
	}

	fn permissions(&self) -> tg::authorization::permission::Set {
		self.proofs
			.output(self.requested)
			.map_or_else(|| self.requested.empty_like(), |output| output.permissions)
	}

	fn missing_permissions(&self) -> tg::authorization::permission::Set {
		let mut permissions = self.target;
		permissions.remove(self.permissions());
		permissions
	}

	fn proven(&self) -> bool {
		self.permissions().contains(self.target) && self.stored.contains(self.storage)
	}

	fn insert_all(&mut self) {
		let output = Authorization {
			expires_at: None,
			outcome: Outcome::Satisfied,
			permissions: self.requested,
		};
		self.proofs.insert(self.requested, output);
	}

	fn insert_body(&mut self, body: &tg::authorization::Body) {
		let mut permissions = self.requested.empty_like();
		for permission in self
			.requested
			.iter()
			.filter(|permission| body.authorizes(*permission))
		{
			permissions.insert(tg::authorization::permission::Set::from_permission(
				permission,
			));
		}
		let output = Authorization {
			expires_at: Some(body.expires_at),
			outcome: Outcome::Satisfied,
			permissions,
		};
		self.proofs.insert(self.requested, output);
	}

	fn insert_permissions(&mut self, permissions: &[tg::authorization::Permission]) {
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
			expires_at: None,
			outcome: Outcome::Satisfied,
			permissions: output,
		};
		self.proofs.insert(self.requested, output);
	}

	fn insert_scoped_permissions(
		&mut self,
		permissions: &[tg::authorization::Permission],
		scope: &tg::authorization::Body,
		expires_at: Option<i64>,
	) {
		let mut output = self.requested.empty_like();
		for requested in self.requested.iter() {
			let sync_grants = permissions
				.iter()
				.any(|permission| permission.is_read_like() && permission.implies(requested));
			let token_grants = scope.authorizes(requested);
			if sync_grants && token_grants {
				output.insert(tg::authorization::permission::Set::from_permission(
					requested,
				));
			}
		}
		if output.is_empty() {
			return;
		}
		let expires_at = expires_at.map_or(scope.expires_at, |expiration| {
			expiration.min(scope.expires_at)
		});
		let output = Authorization {
			expires_at: Some(expires_at),
			outcome: Outcome::Satisfied,
			permissions: output,
		};
		self.proofs.insert(self.requested, output);
		self.record_proven_sync(scope, expires_at);
	}

	fn insert_sync_output(
		&mut self,
		session: &Session,
		output: &tg::sync::service::Output,
		scope: &tg::authorization::Body,
	) -> tg::Result<()> {
		let tg::Selector::Id(id) = self.resource.clone() else {
			return Err(tg::error!("expected an ID for a sync verification"));
		};
		let storage = match output {
			tg::sync::service::Output::Object(output) => tg::storage::Set::Object(output.storage),
			tg::sync::service::Output::Process(output) => tg::storage::Set::Process(output.storage),
		};
		self.stored.insert(storage);
		let implied = Component::sync_token_implied_permissions(scope, &id);
		let now = session.server.clock.unix_timestamp();
		for body in output.tokens() {
			if body.resource != id {
				return Err(tg::error!(
					"received an authorization body for the wrong resource from a sync"
				));
			}
			body.validate_at(now).map_err(|error| {
				tg::error!(!error, "received an invalid authorization body from a sync")
			})?;
			let expires_at = body.expires_at.min(scope.expires_at);
			let permissions = self
				.requested
				.iter()
				.filter(|permission| {
					permission.is_read_like()
						&& body.authorizes(*permission)
						&& implied.contains(tg::authorization::permission::Set::from_permission(
							*permission,
						))
				})
				.collect::<Vec<_>>();
			if permissions.is_empty() {
				continue;
			}
			let capped = tg::authorization::Body {
				expires_at,
				permissions,
				resource: id.clone(),
				root: None,
				subject: None,
				sync: None,
			};
			self.insert_body(&capped);
			self.record_proven_sync(scope, expires_at);
			if !self.bodies.contains(&capped) {
				self.bodies.push(capped);
			}
		}

		Ok(())
	}

	fn record_proven_sync(&mut self, scope: &tg::authorization::Body, expires_at: i64) {
		let tg::Selector::Id(id) = &self.resource else {
			return;
		};
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		if scope.resource != *id || !scope.authorizes(subtree) {
			return;
		}
		let Ok(resource) = tg::object::Id::try_from(id.clone()) else {
			return;
		};
		let root = scope.root.clone().unwrap_or(resource);
		let (Some(subject), Some(sync)) = (&scope.subject, &scope.sync) else {
			return;
		};
		if let Some(existing) = self.syncs.iter_mut().find(|existing| {
			existing.root == root && existing.subject == *subject && existing.sync == *sync
		}) {
			existing.expires_at = existing.expires_at.max(expires_at);
		} else {
			let proven = ProvenSync {
				expires_at,
				root,
				subject: subject.clone(),
				sync: sync.clone(),
			};
			self.syncs.push(proven);
		}
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::verify::Component for Component {
	fn verify_batch<'a>(
		&'a self,
		session: &'a Session,
		arg: VerifyBatchArg<'a>,
	) -> BoxFuture<'a, tg::Result<Vec<Output>>> {
		self.verify_batch(session, arg).boxed()
	}
}
