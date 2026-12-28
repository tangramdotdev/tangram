use {
	crate::{Server, Session, authorization::cache, verify},
	std::collections::{BTreeMap, BTreeSet},
	tangram_client::{
		authorization::{
			Permission,
			permission::{Set, object},
		},
		prelude::*,
	},
};

impl verify::Output {
	/// Transfer only the source's own dependency. Copying its other process
	/// conditions connects every sibling that uses the same command object.
	fn prepare_handoff_conditions(
		&mut self,
		source: &tg::Principal,
		destination: Option<&tg::Principal>,
		received: bool,
		requested: object::Set,
	) {
		let permission = if requested.contains(object::Set::SUBTREE) {
			Set::Object(object::Set::SUBTREE)
		} else {
			Set::Object(requested)
		};
		let conditions = &mut self.conditions;
		if let tg::Principal::Process(_) = source {
			// A sync can still be needed to supply bytes after permission is proven.
			let subject = source.to_subject();
			let proven = self.permissions.contains(permission);

			// Give the destination only its own ancestors if the source has the permission only through the destination, so that the destination does not gain a condition for each such source.
			let circular = !proven
				&& destination
					.map(tg::Principal::to_subject)
					.filter(|destination| *destination != subject)
					.is_some_and(|destination| {
						conditions
							.iter()
							.any(|condition| condition.permissions.contains(permission))
							&& conditions.iter().all(|condition| {
								condition.subject == destination && condition.sync.is_none()
							})
					});
			if circular {
				conditions.retain(|condition| condition.root.is_some());
				return;
			}

			// A validated ancestor may be the only key under which the process
			// can prove this permission. Keep its original expiration.
			conditions.retain(|condition| {
				condition.sync.is_some()
					|| (!proven && condition.subject == subject && condition.root.is_some())
			});
			// Do not depend on the source for an object that it received from the destination, even if the source's own conditions are no longer cached.
			if !proven
				&& !received
				&& !conditions
					.iter()
					.any(|condition| condition.permissions.contains(permission))
			{
				conditions.push(verify::Condition {
					expires_at: i64::MAX,
					permissions: permission,
					root: None,
					subject,
					sync: None,
				});
			}
		}
	}

	/// Reuse the parent's proof across all descendants reached through its bytes.
	#[must_use]
	pub fn descendant_permissions(&self, parent: &tg::object::Id) -> Self {
		let subtree = Permission::Object(object::Permission::Subtree);
		let permissions = if self.permissions.contains(subtree) {
			Set::from_permission(subtree)
		} else {
			Set::Object(object::Set::empty())
		};
		let conditions = self
			.conditions
			.iter()
			.filter(|condition| condition.permissions.contains(subtree))
			.map(|condition| verify::Condition {
				permissions: Set::from_permission(subtree),
				root: Some(condition.root.clone().unwrap_or_else(|| parent.clone())),
				..condition.clone()
			})
			.collect();
		Self {
			conditions,
			expires_at: self.expires_at,
			..Self::with_permissions(permissions)
		}
	}
}

impl Server {
	pub async fn cache_verified_permissions(
		&self,
		principal: &tg::Principal,
		resource: impl Into<tg::Id>,
		output: &verify::Output,
	) {
		let arg = cache::Arg::from_verification(resource, output, None);
		self.cache_permissions(principal, arg).await;
	}
}

impl Session {
	/// Verify all objects before writing any permissions. The same result
	/// supplies both the process and its sandbox for artifact reads. The
	/// received objects are those that the source has from the destination.
	pub async fn handoff_permissions(
		&self,
		source: &tg::Principal,
		destination: &tg::Principal,
		sandbox: Option<&tg::sandbox::Id>,
		args: impl IntoIterator<Item = verify::Arg>,
		proven: Option<&BTreeMap<tg::object::Id, object::Set>>,
		received: Option<&BTreeSet<tg::object::Id>>,
	) -> tg::Result<()> {
		// Drop the conditions on the destination only if the sandbox does not also receive them.
		let recipient = sandbox.is_none().then_some(destination);
		let outputs = self
			.verify_handoff_permissions(source, recipient, args, proven, received)
			.await?;
		let sandbox = sandbox.cloned().map(tg::Principal::Sandbox);
		for (object, mut output) in outputs {
			if source == destination {
				output.conditions.clear();
			}
			let sandbox = sandbox.as_ref().filter(|_| object.is_artifact());
			for principal in std::iter::once(destination).chain(sandbox) {
				self.server
					.cache_verified_permissions(principal, object.clone(), &output)
					.await;
			}
		}
		Ok(())
	}

	/// The caller has followed a module path from the authorized object to the descendant.
	pub async fn handoff_descendant_permissions(
		&self,
		resource: tg::Id,
		authorization: &tg::node::Arg<tg::object::Id>,
	) -> tg::Result<()> {
		let authorization_resource: tg::Id = authorization.node.clone().into();
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		if resource == authorization_resource {
			return Ok(());
		}
		let arg = verify::Arg::new(authorization.clone())
			.required(permission)
			.search(false)
			.resolve_principals(false)
			.resolve_syncs(false);
		let output = self.verify(arg).await?;
		let descendants = output.descendant_permissions(&authorization.node);
		self.server
			.cache_verified_permissions(&self.context.principal, resource, &descendants)
			.await;
		Ok(())
	}

	pub async fn handoff_object_children(
		&self,
		parent: &tg::object::Id,
		children: &BTreeSet<tg::object::Id>,
		output: &verify::Output,
	) {
		for child in children {
			let arg = cache::Arg::from_verification(child.clone(), output, Some(parent));
			self.cache_permissions(arg).await;
		}
	}

	/// Verify the entire batch before caching anything. The process ID may
	/// only become known after the runner accepts its assignment.
	pub async fn verify_handoff_permissions(
		&self,
		source: &tg::Principal,
		destination: Option<&tg::Principal>,
		args: impl IntoIterator<Item = verify::Arg>,
		proven: Option<&BTreeMap<tg::object::Id, object::Set>>,
		received: Option<&BTreeSet<tg::object::Id>>,
	) -> tg::Result<Vec<(tg::object::Id, verify::Output)>> {
		let args = args.into_iter();
		let mut results = Vec::with_capacity(args.size_hint().0);
		let mut pending = Vec::new();
		let mut checks = Vec::new();
		for arg in args {
			let tg::Selector::Id(resource) = &arg.resource else {
				return Err(tg::error!("expected an object ID"));
			};
			let object = tg::object::Id::try_from(resource.clone())?;
			let mut requested = object::Set::empty();
			for set in arg.required.into_iter().chain(arg.optional) {
				let Set::Object(set) = set else {
					return Err(tg::error!("expected object permissions"));
				};
				requested.insert(set);
			}
			let known = proven
				.and_then(|permissions| permissions.get(&object))
				.copied()
				.unwrap_or_default();
			let known = proven_permissions(known, requested);
			if known.contains(requested) && arg.storage.is_none() {
				results.push((object, verify::Output::with_permissions(Set::Object(known))));
				continue;
			}
			pending.push((object, known, requested, arg.storage));
			checks.push(
				arg.search(false)
					.resolve_principals(false)
					.resolve_syncs(false),
			);
		}
		if checks.is_empty() {
			return Ok(results);
		}
		let outputs = if source == &self.context.principal {
			self.verify_batch(checks).await?
		} else {
			self.server
				.verify_batch(
					self.context.origin,
					checks.into_iter().map(|arg| (source.to_subject(), arg)),
				)
				.await?
		};
		for ((object, known, requested, storage), mut output) in std::iter::zip(pending, outputs) {
			output.permissions.insert(Set::Object(known));
			if output.permissions.contains(Set::Object(requested))
				&& storage.is_some_and(|required| output.storage.contains(required))
			{
				output.conditions.clear();
			} else {
				let received = received.is_some_and(|objects| objects.contains(&object));
				output.prepare_handoff_conditions(source, destination, received, requested);
			}
			results.push((object, output));
		}
		Ok(results)
	}
}

fn proven_permissions(known: object::Set, requested: object::Set) -> object::Set {
	if known.contains(object::Set::SUBTREE) {
		return requested;
	}
	if requested.contains(object::Set::NODE) {
		return known;
	}
	object::Set::empty()
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn existing_proofs_only_supply_requested_permissions() {
		let node = object::Set::NODE;
		let subtree = object::Set::SUBTREE;
		assert_eq!(proven_permissions(subtree, node), node);
		assert!(proven_permissions(node, subtree).is_empty());
		let mut both = node;
		both.insert(subtree);
		assert_eq!(proven_permissions(node, both), node);
		assert_eq!(proven_permissions(subtree, both), both);
	}

	#[test]
	fn node_only_handoff_does_not_create_a_subtree_condition() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let mut output = verify::Output::with_permissions(Set::Object(object::Set::empty()));
		output.prepare_handoff_conditions(&source, None, false, object::Set::NODE);
		assert_eq!(
			output.conditions[0].permissions,
			Set::Object(object::Set::NODE)
		);
	}

	#[test]
	fn process_handoff_depends_only_on_the_immediate_process() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let mut output = verify::Output::with_permissions(Set::Object(object::Set::NODE));
		output.expires_at = Some(42);
		output.conditions = (0..256)
			.map(|_| verify::Condition {
				expires_at: 39,
				permissions: Set::Object(object::Set::SUBTREE),
				root: None,
				subject: tg::Principal::Process(tg::process::Id::new()).to_subject(),
				sync: None,
			})
			.collect();
		output.prepare_handoff_conditions(&source, None, false, object::Set::SUBTREE);
		assert_eq!(output.permissions, Set::Object(object::Set::NODE));
		assert_eq!(output.expires_at, Some(42));
		let [condition] = output.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.subject, source.to_subject());
		assert_eq!(condition.permissions, Set::Object(object::Set::SUBTREE));
		assert!(condition.sync.is_none());
	}

	#[test]
	fn a_permission_from_the_destination_is_not_handed_back() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let destination = tg::Principal::Process(tg::process::Id::new());
		let other = tg::Principal::Process(tg::process::Id::new());
		let parent = tg::object::Id::from(tg::blob::Id::new(b"ancestor"));
		let subtree = Set::Object(object::Set::SUBTREE);
		let condition =
			|subject: &tg::Principal, root: Option<&tg::object::Id>| verify::Condition {
				expires_at: 37,
				permissions: subtree,
				root: root.cloned(),
				subject: subject.to_subject(),
				sync: None,
			};
		let prepare = |conditions: Vec<verify::Condition>| {
			let mut output = verify::Output::with_permissions(Set::Object(object::Set::NODE));
			output.conditions = conditions;
			output.prepare_handoff_conditions(
				&source,
				Some(&destination),
				false,
				object::Set::SUBTREE,
			);
			assert_eq!(output.permissions, Set::Object(object::Set::NODE));
			output.conditions
		};

		// The destination gains nothing from its own permission.
		assert!(prepare(vec![condition(&destination, None)]).is_empty());

		// The destination keeps the ancestor through which it has the permission.
		let conditions = prepare(vec![
			condition(&destination, None),
			condition(&destination, Some(&parent)),
		]);
		let [ancestor] = conditions.as_slice() else {
			panic!()
		};
		assert_eq!(ancestor.expires_at, 37);
		assert_eq!(ancestor.root.as_ref(), Some(&parent));
		assert_eq!(ancestor.subject, destination.to_subject());

		// The destination depends on a source that may have the permission another way.
		for conditions in [
			vec![],
			vec![condition(&destination, None), condition(&other, None)],
		] {
			let conditions = prepare(conditions);
			let [condition] = conditions.as_slice() else {
				panic!()
			};
			assert_eq!(condition.subject, source.to_subject());
		}
	}

	#[test]
	fn an_object_received_from_the_destination_does_not_depend_on_the_source() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let destination = tg::Principal::Process(tg::process::Id::new());
		let subtree = object::Set::SUBTREE;

		// The source has no cached conditions once its permissions are evicted.
		let mut output = verify::Output::with_permissions(Set::Object(object::Set::empty()));
		output.prepare_handoff_conditions(&source, Some(&destination), true, subtree);
		assert!(output.conditions.is_empty());

		// A sync can still supply the object.
		let sync = tg::sync::Key {
			nonce: tg::Nonce::new(),
			principal: source.clone(),
		};
		output.conditions.push(verify::Condition {
			expires_at: 37,
			permissions: Set::Object(subtree),
			root: None,
			subject: destination.to_subject(),
			sync: Some(sync.clone()),
		});
		output.prepare_handoff_conditions(&source, Some(&destination), true, subtree);
		let [condition] = output.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.sync.as_ref(), Some(&sync));
	}

	#[test]
	fn an_inherited_condition_still_checks_the_process_on_the_ancestor() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let parent = tg::object::Id::from(tg::blob::Id::new(b"ancestor"));
		let mut output = verify::Output::with_permissions(Set::Object(object::Set::empty()));
		output.conditions.push(verify::Condition {
			expires_at: 37,
			permissions: Set::Object(object::Set::SUBTREE),
			root: Some(parent.clone()),
			subject: source.to_subject(),
			sync: None,
		});
		output.prepare_handoff_conditions(&source, None, false, object::Set::SUBTREE);
		assert!(output.permissions.is_empty());
		let [condition] = output.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.root.as_ref(), Some(&parent));
		assert_eq!(condition.expires_at, 37);
	}

	#[test]
	fn pending_subtree_sync_does_not_also_depend_on_the_process() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let mut output = verify::Output::with_permissions(Set::Object(object::Set::empty()));
		output.conditions.push(verify::Condition {
			expires_at: 37,
			permissions: Set::Object(object::Set::SUBTREE),
			root: None,
			subject: source.to_subject(),
			sync: Some(tg::sync::Key {
				nonce: tg::Nonce::new(),
				principal: source.clone(),
			}),
		});
		output.prepare_handoff_conditions(&source, None, false, object::Set::SUBTREE);
		assert!(output.permissions.is_empty());
		let [condition] = output.conditions.as_slice() else {
			panic!()
		};
		assert!(condition.sync.is_some());
	}

	#[test]
	fn proven_subtree_preserves_expiration_and_storage_sync() {
		let source = tg::Principal::Process(tg::process::Id::new());
		let subtree = Set::Object(object::Set::SUBTREE);
		let mut output = verify::Output::with_permissions(subtree);
		output.expires_at = Some(42);
		let sync = tg::sync::Key {
			nonce: tg::Nonce::new(),
			principal: source.clone(),
		};
		output.conditions.push(verify::Condition {
			expires_at: 37,
			permissions: subtree,
			root: None,
			subject: source.to_subject(),
			sync: Some(sync.clone()),
		});
		let parent = tg::object::Id::from(tg::blob::Id::new(b"parent"));
		let child = output.descendant_permissions(&parent);
		assert_eq!(child.permissions, subtree);
		assert_eq!(child.expires_at, Some(42));
		let [condition] = child.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.root.as_ref(), Some(&parent));
		assert_eq!(condition.expires_at, 37);
		assert_eq!(condition.sync.as_ref(), Some(&sync));
		output.prepare_handoff_conditions(&source, None, false, object::Set::SUBTREE);
		let [condition] = output.conditions.as_slice() else {
			panic!()
		};
		assert_eq!(condition.sync.as_ref(), Some(&sync));
	}
}
