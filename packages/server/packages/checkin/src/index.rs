use {
	crate::{
		Component, {Graph, IndexCheckoutArgs, IndexObjectArgs},
	},
	indexmap::IndexMap,
	num::ToPrimitive as _,
	std::{collections::VecDeque, path::Path},
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

pub(super) struct CheckinIndexArg<'a> {
	pub arg: &'a tg::checkin::Arg,
	pub checkout_put: Option<[u8; 16]>,
	pub graph: &'a Graph,
	pub index_checkout_args: IndexCheckoutArgs,
	pub index_object_args: IndexObjectArgs,
	pub root: &'a Path,
	pub touched_at: i64,
}

impl Component {
	pub(super) fn checkin_index(
		session: &Session,
		arg: CheckinIndexArg<'_>,
	) -> tg::Result<tangram_index::write::Arg> {
		let CheckinIndexArg {
			arg,
			checkout_put,
			graph,
			index_checkout_args,
			index_object_args,
			root,
			touched_at,
		} = arg;
		// Create put checkout args.
		let mut put_index_checkout_args = Vec::new();
		if arg.options.checkout_pointers {
			if arg.options.destructive {
				let index = graph.paths.get(root).unwrap();
				let dependencies = Self::checkin_get_checkout_dependencies(graph, *index);
				let id: tg::artifact::Id = graph
					.nodes
					.get(index)
					.unwrap()
					.id
					.as_ref()
					.unwrap()
					.clone()
					.try_into()
					.unwrap();
				let put = checkout_put
					.ok_or_else(|| tg::error!("expected the put token of the checkout"))?;
				// Match the permissions established by checkin for this object.
				let object = tg::object::Id::from(id.clone());
				let permission = if graph
					.object_permissions(&object)
					.contains(tg::authorization::permission::object::Set::SUBTREE)
				{
					tg::authorization::permission::object::Permission::Subtree
				} else {
					tg::authorization::permission::object::Permission::Node
				};
				let token = session.server.components.authorization.create_token(
					session,
					id.clone().into(),
					vec![tg::authorization::Permission::Object(permission)],
					i64::MAX,
				)?;

				put_index_checkout_args.push(tangram_index::checkout::put::Arg {
					dependencies,
					id: id.into(),
					put,
					replace: false,
					tokens: tg::authorization::Tokens::with_authorization(token),
					touched_at,
				});
			} else {
				// Add checkout args.
				for mut arg in index_checkout_args {
					let id = tg::artifact::Id::try_from(arg.id.clone())
						.map_err(|_| tg::error!("expected an artifact id"))?;
					let token = session
						.server
						.components
						.authorization
						.create_permanent_object_token(session, &id)?;
					arg.tokens = tg::authorization::Tokens::with_authorization(token);
					put_index_checkout_args.push(arg);
				}
			}
		}

		// Create put object args in reverse topological order, each with the permissions on its object.
		let put_permission_args = Self::checkin_index_create_permissions(
			session,
			graph,
			&index_object_args,
			arg.options.public,
			touched_at,
		)?;
		let mut put_index_object_args: Vec<_> = index_object_args.into_values().rev().collect();
		let put_permission_args = tangram_index::object::put::bundle_permissions(
			&mut put_index_object_args,
			put_permission_args,
		);

		// Create the index writes.
		let arg = tangram_index::write::Arg {
			writes: put_index_checkout_args
				.into_iter()
				.map(|arg| tangram_index::Write::PutCheckout(Box::new(arg)))
				.chain(
					put_index_object_args
						.into_iter()
						.map(|arg| tangram_index::Write::PutObject(Box::new(arg))),
				)
				.chain(
					put_permission_args
						.into_iter()
						.map(|arg| tangram_index::Write::PutPermission(Box::new(arg))),
				)
				.collect(),
		};

		Ok(arg)
	}

	fn checkin_index_create_permissions(
		session: &Session,
		graph: &Graph,
		objects: &IndexObjectArgs,
		public: bool,
		touched_at: i64,
	) -> tg::Result<Vec<tangram_index::permission::put::Arg>> {
		let mut subjects = Vec::new();
		match &session.context.principal {
			tg::Principal::Anonymous | tg::Principal::Root => (),
			principal => subjects.push(principal.try_to_subject()?),
		}
		if public || matches!(session.context.principal, tg::Principal::Anonymous) {
			subjects.push(tg::authorization::Subject::Public);
		}
		if subjects.is_empty() {
			return Ok(Vec::new());
		}

		// Build a parent count for the new object graph.
		let mut parents = vec![0; objects.len()];
		for object in objects.values() {
			for child in &object.children {
				if let Some(index) = objects.get_index_of(child) {
					parents[index] += 1;
				}
			}
		}
		let mut queue = parents
			.iter()
			.enumerate()
			.filter_map(|(index, &parents)| (parents == 0).then_some(index))
			.collect::<VecDeque<_>>();

		// Emit a minimal set of permissions in parent-to-child order.
		let expires_at = touched_at
			+ session
				.server
				.config
				.object
				.permission_time_to_live
				.as_secs()
				.to_i64()
				.unwrap();
		let mut args = Vec::new();
		let mut covered = vec![false; objects.len()];
		let mut external = IndexMap::<_, bool, tg::id::BuildHasher>::default();
		while let Some(index) = queue.pop_front() {
			let (id, object) = objects.get_index(index).unwrap();
			let mut subtree = false;
			if !covered[index] {
				let permissions = graph.object_permissions(id);
				let permission =
					if permissions.contains(tg::authorization::permission::object::Set::SUBTREE) {
						subtree = true;
						tg::authorization::permission::object::Permission::Subtree
					} else {
						tg::authorization::permission::object::Permission::Node
					};
				let permissions = tg::authorization::Permission::Object(permission).into();
				for subject in &subjects {
					let arg = tangram_index::permission::put::Arg {
						created_at: touched_at,
						permissions,
						resource: id.clone().into(),
						source: tangram_index::permission::Source::Direct {
							expires_at: Some(expires_at),
						},
						subject: subject.clone(),
						time_to_touch: Some(session.server.config.object.permission_time_to_touch),
						version: None,
					};
					args.push(arg);
				}
			}

			let covers_children = covered[index] || subtree;
			for child in &object.children {
				if let Some(child_index) = objects.get_index_of(child) {
					covered[child_index] |= covers_children;
					parents[child_index] -= 1;
					if parents[child_index] == 0 {
						queue.push_back(child_index);
					}
				} else {
					external
						.entry(child.clone())
						.and_modify(|covered| *covered |= covers_children)
						.or_insert(covers_children);
				}
			}
		}

		// Emit permissions for uncovered external boundaries without descending into old graphs.
		for (id, _) in external.iter().filter(|(_, covered)| !**covered) {
			let permissions = graph.object_permissions(id);
			let permission =
				if permissions.contains(tg::authorization::permission::object::Set::SUBTREE) {
					tg::authorization::permission::object::Permission::Subtree
				} else if permissions.contains(tg::authorization::permission::object::Set::NODE) {
					tg::authorization::permission::object::Permission::Node
				} else {
					continue;
				};
			let permissions = tg::authorization::Permission::Object(permission).into();
			for subject in &subjects {
				let arg = tangram_index::permission::put::Arg {
					created_at: touched_at,
					permissions,
					resource: id.clone().into(),
					source: tangram_index::permission::Source::Direct {
						expires_at: Some(expires_at),
					},
					subject: subject.clone(),
					time_to_touch: Some(session.server.config.object.permission_time_to_touch),
					version: None,
				};
				args.push(arg);
			}
		}

		Ok(args)
	}

	pub(super) async fn checkin_enqueue_index(
		session: &Session,
		arg: tangram_index::write::Arg,
		checkin_arg: &tg::checkin::Arg,
		root: &Path,
	) -> tg::Result<()> {
		let updates = checkin_arg
			.updates
			.iter()
			.map(ToString::to_string)
			.collect::<Vec<_>>()
			.join(",");
		crate::checkpoint!(
			session.server,
			"checkin.index",
			path = %root.display(),
			updates,
		)
		.await;
		let arg = tangram_server_core::indexer::EnqueueArg::with_index(arg);
		session
			.server
			.components
			.indexer
			.enqueue(&session.server, arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to index the checkin"))?;

		Ok(())
	}
}
