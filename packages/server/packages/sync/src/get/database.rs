use {
	crate::{Component, graph::Graph},
	futures::{FutureExt as _, StreamExt as _, TryStreamExt as _},
	indoc::formatdoc,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_core::{Session, database::Transaction},
};

#[cfg(test)]
mod tests;

#[derive(Clone, Default, Eq, PartialEq)]
struct Specifiers {
	ids_by_specifier: BTreeMap<tg::Specifier, tg::Id>,
	specifiers_by_id: BTreeMap<tg::Id, tg::Specifier>,
}

struct SyncGetDatabaseWithTransactionArg<'a> {
	authorized_state: &'a (
		Specifiers,
		BTreeMap<tg::Id, tg::Specifier>,
		BTreeMap<tg::tag::Id, tg::Id>,
	),
	force: bool,
	nodes: &'a [tg::sync::PutNodeMessage],
	public: &'a BTreeSet<tg::tag::Id>,
	tag_permissions: &'a BTreeMap<tg::tag::Id, Vec<tg::authorization::Permission>>,
	touched_at: i64,
}

impl Specifiers {
	fn insert(&mut self, id: tg::Id, specifier: tg::Specifier) {
		self.ids_by_specifier.insert(specifier.clone(), id.clone());
		self.specifiers_by_id.insert(id, specifier);
	}

	fn remove_id(&mut self, id: &tg::Id) {
		if let Some(specifier) = self.specifiers_by_id.remove(id) {
			self.ids_by_specifier.remove(&specifier);
		}
	}
}

impl Component {
	pub(super) async fn sync_get_database(
		&self,
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		arg: &tg::sync::Arg,
		sync: &tg::sync::Id,
	) -> tg::Result<()> {
		let force = arg.force;

		// Get the staged nodes.
		let mut nodes = {
			let graph = graph.lock().unwrap();
			graph
				.local_messages()
				.into_iter()
				.filter(|node| !matches!(node, tg::sync::PutNodeMessage::Sandbox(_)))
				.collect::<Vec<_>>()
		};
		if nodes.is_empty() {
			return Ok(());
		}

		// Send the database nodes to the primary region.
		if !session.server.is_primary_region() {
			let public = Self::sync_get_database_public_tags(arg, &nodes)?;
			let tag_permissions = Self::sync_get_database_tag_permissions(session, graph, &nodes)?;
			for node in &mut nodes {
				if let tg::sync::PutNodeMessage::Tag(tag) = node {
					let permissions = tag_permissions
						.get(&tag.id)
						.ok_or_else(|| tg::error!("missing tag target permissions"))?;
					tag.permissions = Some(permissions.clone());
				}
			}
			self.sync_get_database_to_primary_region(session, nodes, force, &public)
				.await?;

			return Ok(());
		}

		// Preserve permissions established by the sync and capture any remaining permissions later.
		let tag_permissions = Self::sync_get_database_tag_permissions(session, graph, &nodes)?;
		let touched_at = session.server.clock.unix_timestamp();

		// Sort the nodes so that parents are written before their children.
		nodes.sort_by_key(Self::sync_get_database_node_depth);

		let options = session
			.server
			.config
			.verification
			.write_retry
			.clone()
			.into();
		let component = self.clone();
		let session = session.clone();
		let _invalidated_specifiers = tangram_futures::retry(&options, || {
			let nodes = nodes.clone();
			let component = component.clone();
			let session = session.clone();
			let tag_permissions = tag_permissions.clone();
			let sync = sync.clone();
			async move {
				match component
					.sync_get_database_attempt(
						&session,
						&nodes,
						arg,
						&tag_permissions,
						touched_at,
						&sync,
					)
					.await?
				{
					ControlFlow::Break(output) => Ok(ControlFlow::Break(output)),
					ControlFlow::Continue(()) => Ok(ControlFlow::Continue(tg::error!(
						"the named node ids kept changing while authorizing the write"
					))),
				}
			}
		})
		.await?;
		session
			.server
			.components
			.indexer
			.spawn_publish_database_index_queue_notification_task(&session.server);

		Ok(())
	}

	async fn sync_get_database_attempt(
		&self,
		session: &Session,
		nodes: &[tg::sync::PutNodeMessage],
		arg: &tg::sync::Arg,
		tag_permissions: &BTreeMap<tg::tag::Id, Vec<tg::authorization::Permission>>,
		touched_at: i64,
		sync: &tg::sync::Id,
	) -> tg::Result<ControlFlow<BTreeSet<tg::Specifier>>> {
		let force = arg.force;
		let public = Self::sync_get_database_public_tags(arg, nodes)?;
		let authorized_state = self
			.sync_get_database_authorize(session, nodes, force, &public, sync)
			.await?;
		tangram_server_core::checkpoint!(session.server, "sync.get.database.authorized").await;
		let component = self.clone();
		let session = session.clone();
		let output = session
			.server
			.database
			.run(|transaction| {
				let authorized_state = authorized_state.clone();
				let nodes = nodes.to_vec();
				let component = component.clone();
				let public = public.clone();
				let session = session.clone();
				let tag_permissions = tag_permissions.clone();
				async move {
					let arg = SyncGetDatabaseWithTransactionArg {
						authorized_state: &authorized_state,
						force,
						nodes: &nodes,
						public: &public,
						tag_permissions: &tag_permissions,
						touched_at,
					};
					component
						.sync_get_database_with_transaction(&session, transaction, arg)
						.await
				}
				.boxed()
			})
			.await?;

		let (specifiers, users) = match output {
			ControlFlow::Break(output) => output,
			ControlFlow::Continue(()) => return Ok(ControlFlow::Continue(())),
		};
		session
			.server
			.components
			.authentication
			.invalidate_user_authentication(&session.server, &users)
			.await;

		Ok(ControlFlow::Break(specifiers))
	}

	async fn sync_get_database_to_primary_region(
		&self,
		session: &Session,
		mut nodes: Vec<tg::sync::PutNodeMessage>,
		force: bool,
		public: &BTreeSet<tg::tag::Id>,
	) -> tg::Result<()> {
		// Start a sync to the primary region, naming the tags to grant public read access to as its roots.
		let roots = public
			.iter()
			.map(|id| tg::Referent::with_node(tg::Selector::Id(id.clone().into())))
			.collect();
		let region_secret = if nodes
			.iter()
			.any(|node| matches!(node, tg::sync::PutNodeMessage::Tag(_)))
		{
			let secret = session
				.server
				.config
				.region_secret
				.as_deref()
				.filter(|secret| !secret.is_empty())
				.ok_or_else(|| tg::error!("a region secret is required to forward tags"))?;
			Some(secret)
		} else {
			None
		};

		// Forward the complete set of database nodes without requesting their children or tag targets from the secondary region.
		let primary_region_arg = tg::sync::Arg {
			ancestors: tg::node::AncestorsPull::Missing,
			eager: true,
			force,
			public: !public.is_empty(),
			roots,
			..Default::default()
		};
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		nodes.sort_by_key(Self::sync_get_database_node_depth);
		let messages = nodes
			.into_iter()
			.map(|node| {
				Ok::<_, tg::Error>(tg::sync::Message::Put(tg::sync::PutMessage::Node(node)))
			})
			.chain([
				Ok(tg::sync::Message::Get(tg::sync::GetMessage::End)),
				Ok(tg::sync::Message::Put(tg::sync::PutMessage::End)),
				Ok(tg::sync::Message::End),
			]);
		let messages = std::iter::once(Ok(tg::sync::Message::Put(tg::sync::PutMessage::EndRoots)))
			.chain(messages);
		let input = futures::stream::iter(messages).boxed();
		let result = client
			.sync_with_region_secret(primary_region_arg, region_secret, input)
			.await;
		let (_, output) = tangram_futures::retry::once(result)
			.map_err(|error| tg::error!(!error, "failed to start the primary region sync"))?;
		let mut output = std::pin::pin!(output);
		let mut get_end_received = false;
		let mut end_received = false;
		while let Some(message) = output.try_next().await? {
			match message {
				tg::sync::Message::Get(
					tg::sync::GetMessage::Prioritize(_) | tg::sync::GetMessage::Root(_),
				)
				| tg::sync::Message::Put(tg::sync::PutMessage::Root(_)) => {
					return Err(tg::error!("unexpected sync root"));
				},
				tg::sync::Message::Get(tg::sync::GetMessage::End) => {
					get_end_received = true;
				},
				tg::sync::Message::Get(
					tg::sync::GetMessage::Output(_) | tg::sync::GetMessage::Progress(_),
				)
				| tg::sync::Message::Put(
					tg::sync::PutMessage::End
					| tg::sync::PutMessage::EndRoots
					| tg::sync::PutMessage::Progress(_),
				) => {},
				tg::sync::Message::End => {
					end_received = true;
					break;
				},
				tg::sync::Message::Get(
					tg::sync::GetMessage::Node(_) | tg::sync::GetMessage::Available(_),
				)
				| tg::sync::Message::Put(
					tg::sync::PutMessage::Missing(_)
					| tg::sync::PutMessage::Node(_)
					| tg::sync::PutMessage::Pending(_),
				) => {
					return Err(tg::error!("unexpected primary region sync message"));
				},
			}
		}
		if !get_end_received || !end_received {
			return Err(tg::error!(
				"the primary region sync ended before completion"
			));
		}

		Ok(())
	}

	async fn sync_get_database_with_transaction(
		&self,
		session: &Session,
		transaction: &Transaction<'_>,
		arg: SyncGetDatabaseWithTransactionArg<'_>,
	) -> tg::Result<
		ControlFlow<
			ControlFlow<(BTreeSet<tg::Specifier>, Vec<tg::user::Id>)>,
			tangram_server_core::database::Error,
		>,
	> {
		let SyncGetDatabaseWithTransactionArg {
			authorized_state,
			force,
			nodes,
			public,
			tag_permissions,
			touched_at,
		} = arg;
		let (specifiers, replacement_roots, tag_targets) = authorized_state;
		let batch_size = session.server.config.sync.get.database.batch_size;
		let invalidated_specifiers = nodes
			.iter()
			.filter_map(|node| match node {
				tg::sync::PutNodeMessage::Tag(message) => Some(message.specifier.clone()),
				_ => None,
			})
			.collect::<BTreeSet<_>>();
		let (mut stored_specifiers, actual_tag_targets) =
			match Self::sync_get_database_specifiers_and_tag_targets_with_transaction(
				transaction,
				nodes,
				batch_size,
			)
			.await?
			{
				ControlFlow::Break(output) => output,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		if &stored_specifiers != specifiers || &actual_tag_targets != tag_targets {
			return Ok(ControlFlow::Break(ControlFlow::Continue(())));
		}

		// Recheck and delete the authorized replacement subtrees.
		let actual_replacement_roots = if force {
			Self::sync_get_database_replacement_roots(&stored_specifiers, nodes)?
		} else {
			BTreeMap::new()
		};
		if &actual_replacement_roots != replacement_roots {
			return Ok(ControlFlow::Break(ControlFlow::Continue(())));
		}
		let mut batch = tangram_index::write::Arg::default();
		if !replacement_roots.is_empty() {
			let roots = replacement_roots.keys().cloned().collect::<Vec<_>>();
			let replaced_ids_and_specifiers = match session
				.server
				.components
				.node
				.collect_named_subtrees_with_transaction(transaction, &roots, batch_size)
				.await?
			{
				ControlFlow::Break(ids_and_specifiers) => ids_and_specifiers,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			match session
				.server
				.components
				.node
				.delete_named_nodes_with_transaction(
					session,
					transaction,
					&replaced_ids_and_specifiers,
					&mut batch,
					batch_size,
				)
				.await?
			{
				ControlFlow::Break(()) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
			for (id, _) in replaced_ids_and_specifiers {
				stored_specifiers.remove_id(&id);
			}
		}

		// Validate the incoming specifiers and insert their new entries.
		let created = Self::sync_get_database_validate_nodes(&mut stored_specifiers, nodes)?;
		if !created.is_empty() {
			session.verify_anonymous_ownership(&session.context.principal)?;
		}
		let specifiers = nodes
			.iter()
			.map(|node| {
				let id = Self::sync_get_database_node_id(node)?;
				let parent = Self::sync_get_database_node_parent(node)?;
				let specifier = Self::sync_get_database_node_specifier(node)?;
				Ok((id, parent.cloned(), specifier.clone()))
			})
			.collect::<tg::Result<Vec<_>>>()?
			.into_iter()
			.filter(|(id, _, _)| created.contains(id))
			.collect::<Vec<_>>();
		match Self::sync_get_database_insert_specifiers_with_transaction(
			transaction,
			&specifiers,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Pipeline the independent named-node writes and accounting lookup.
		let (groups, organizations, secrets, tag_accounts, tags, users) = futures::join!(
			Self::sync_get_database_put_groups_with_transaction(transaction, nodes, batch_size),
			Self::sync_get_database_put_organizations_with_transaction(
				transaction,
				nodes,
				batch_size,
			),
			Self::sync_get_database_put_secrets_with_transaction(
				session,
				transaction,
				nodes,
				&created,
				force,
				batch_size,
			),
			self.sync_get_database_tag_accounts_with_transaction(
				session,
				transaction,
				nodes,
				&stored_specifiers,
			),
			Self::sync_get_database_put_tags_with_transaction(
				transaction,
				nodes,
				tag_permissions,
				batch_size,
			),
			Self::sync_get_database_put_users_with_transaction(transaction, nodes, batch_size),
		);
		match groups? {
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		match organizations? {
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		match secrets? {
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		let tag_accounts = match tag_accounts? {
			ControlFlow::Break(tag_accounts) => tag_accounts,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let tag_permissions = match tags? {
			ControlFlow::Break(tag_permissions) => tag_permissions,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		match users? {
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		// Create the index writes.
		let put_batch = Self::sync_get_database_batch(
			session,
			nodes,
			&created,
			&tag_accounts,
			&tag_permissions,
			touched_at,
		)?;
		batch.writes.extend(put_batch.writes);

		// Grant public read access to the tags.
		for id in public {
			let permission = tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Read,
			);
			let arg = tg::grant::grant::Arg {
				create: false,
				permissions: tg::Either::Left(permission.into()),
				resource: tg::Referent::with_node(tg::Selector::Id(id.clone().into())),
				subject: tg::authorization::Subject::Public.into(),
			};
			match session
				.server
				.components
				.grant
				.grant_with_transaction(session, transaction, arg, &mut batch)
				.await?
			{
				ControlFlow::Break(_) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		match session
			.server
			.components
			.indexer
			.enqueue_database_index_queue_with_transaction(&session.server, transaction, &batch)
			.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		let users = tangram_server_authentication_common::deleted_users(&batch);

		Ok(ControlFlow::Break(ControlFlow::Break((
			invalidated_specifiers,
			users,
		))))
	}

	async fn sync_get_database_authorize(
		&self,
		session: &Session,
		nodes: &[tg::sync::PutNodeMessage],
		force: bool,
		public: &BTreeSet<tg::tag::Id>,
		sync: &tg::sync::Id,
	) -> tg::Result<(
		Specifiers,
		BTreeMap<tg::Id, tg::Specifier>,
		BTreeMap<tg::tag::Id, tg::Id>,
	)> {
		if session.context.principal.is_anonymous()
			&& nodes.iter().any(|node| {
				!matches!(
					node,
					tg::sync::PutNodeMessage::Group(_)
						| tg::sync::PutNodeMessage::Organization(_)
						| tg::sync::PutNodeMessage::Tag(_)
				)
			}) {
			return Err(tg::error!("unauthorized"));
		}

		// Read the existing IDs, specifiers, and tag targets from the database.
		let batch_size = session.server.config.sync.get.database.batch_size;
		let nodes = nodes.to_vec();
		let connection_options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let (existing_specifiers, tag_targets) = session
			.server
			.database
			.run_with_options(connection_options, |transaction| {
				let nodes = nodes.clone();
				async move {
					Self::sync_get_database_specifiers_and_tag_targets_with_transaction(
						transaction,
						&nodes,
						batch_size,
					)
					.await
				}
				.boxed()
			})
			.await?;

		// Validate the conflicts and collect all required authorizations.
		let replacement_roots = if force {
			Self::sync_get_database_replacement_roots(&existing_specifiers, &nodes)?
		} else {
			BTreeMap::new()
		};
		let mut authorizations = Vec::new();
		for node in &nodes {
			let id = Self::sync_get_database_node_id(node)?;
			let specifier = Self::sync_get_database_node_specifier(node)?;
			let by_id = existing_specifiers.specifiers_by_id.get(&id);
			let by_specifier = existing_specifiers.ids_by_specifier.get(specifier);
			if !force {
				Self::sync_get_database_validate_id_and_specifier(
					&id,
					specifier,
					by_id,
					by_specifier,
				)?;
				if let tg::sync::PutNodeMessage::Tag(message) = node
					&& by_id == Some(specifier)
					&& tag_targets
						.get(&message.id)
						.is_some_and(|target| target != &message.target)
				{
					return Err(tg::error!("the tag already has a different target"));
				}
			}
			let cross_kind_replacement = by_specifier
				.is_some_and(|existing| existing != &id && existing.kind() != id.kind());
			if cross_kind_replacement {
				if let Some(parent) = specifier.parent()
					&& let Some(parent) = existing_specifiers.ids_by_specifier.get(&parent)
				{
					let permission =
						tangram_server_grant_common::write_permission_for_resource(parent)?;
					let permissions =
						tg::authorization::permission::Set::from_permission(permission);
					let resource = tg::Selector::<tg::Id>::Id(parent.clone());
					authorizations.push((resource, false, permissions));
				}
				continue;
			}
			let allow_unclaimed = by_specifier.is_none()
				&& specifier.ancestors().all(|specifier| {
					!existing_specifiers
						.ids_by_specifier
						.contains_key(&specifier)
				});
			let public = matches!(node, tg::sync::PutNodeMessage::Tag(message) if public.contains(&message.id));
			let permission = if public && (by_id.is_some() || by_specifier.is_some()) {
				tangram_server_grant_common::admin_permission_for_resource(&id)?
			} else {
				tangram_server_grant_common::write_permission_for_resource(&id)?
			};
			let permissions = tg::authorization::permission::Set::from_permission(permission);
			let resource = tg::Selector::<tg::Id>::Specifier(specifier.clone());
			authorizations.push((resource, allow_unclaimed, permissions));
		}
		for id in replacement_roots.keys() {
			let permission = tangram_server_node_common::delete_permission_for_named_node(id)?;
			let permissions = tg::authorization::permission::Set::from_permission(permission);
			let resource = tg::Selector::<tg::Id>::Id(id.clone());
			authorizations.push((resource, false, permissions));
		}

		// Authorize the writes.
		for authorizations in authorizations.chunks(batch_size) {
			let args = authorizations
				.iter()
				.map(|(resource, _, permissions)| (resource.clone(), *permissions))
				.collect::<Vec<_>>();
			let outputs = session.authorize_batch(args, Some(sync)).await?;
			tangram_server_core::authorization::check_exhaustion(&outputs)?;
			for ((resource, allow_unclaimed, permissions), output) in
				std::iter::zip(authorizations, outputs)
			{
				let authorized = output.permissions.contains(*permissions)
					|| (*allow_unclaimed
						&& match resource {
							tg::Selector::Specifier(specifier) => {
								std::iter::once(specifier.clone())
									.chain(specifier.ancestors())
									.all(|specifier| {
										!existing_specifiers
											.ids_by_specifier
											.contains_key(&specifier)
									})
							},
							tg::Selector::Id(_) => false,
						});
				if !authorized {
					return Err(tg::error!("unauthorized"));
				}
			}
		}

		Ok((existing_specifiers, replacement_roots, tag_targets))
	}

	async fn sync_get_database_specifiers_and_tag_targets_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<
		ControlFlow<
			(Specifiers, BTreeMap<tg::tag::Id, tg::Id>),
			tangram_server_core::database::Error,
		>,
	> {
		let specifiers = match Self::sync_get_database_specifiers_with_transaction(
			transaction,
			nodes,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(specifiers) => specifiers,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let tag_targets = match Self::sync_get_database_tag_targets_with_transaction(
			transaction,
			nodes,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(tag_targets) => tag_targets,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		Ok(ControlFlow::Break((specifiers, tag_targets)))
	}

	async fn sync_get_database_tag_targets_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<ControlFlow<BTreeMap<tg::tag::Id, tg::Id>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::tag::Id,
			#[tangram_database(as = "db::value::FromStr")]
			target: tg::Id,
		}

		let ids = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Tag(message) = node else {
					return None;
				};

				Some(message.id.clone())
			})
			.collect::<BTreeSet<_>>()
			.into_iter()
			.collect::<Vec<_>>();
		let mut tag_targets = BTreeMap::new();
		for ids in ids.chunks(batch_size) {
			let p = transaction.p();
			let placeholders = (1..=ids.len())
				.map(|index| format!("{p}{index}"))
				.collect::<Vec<_>>()
				.join(", ");
			let statement = format!("select id, target from tags where id in ({placeholders});");
			let params = ids
				.iter()
				.map(ToString::to_string)
				.map(db::Value::from)
				.collect();
			let result = transaction
				.query_all_into::<Row>(statement.into(), params)
				.await;
			let rows =
				tangram_server_core::database::retry!(result, "failed to read the tag targets");
			for row in rows {
				tag_targets.insert(row.id, row.target);
			}
		}

		Ok(ControlFlow::Break(tag_targets))
	}

	fn sync_get_database_tag_permissions(
		session: &Session,
		graph: &Arc<Mutex<Graph>>,
		nodes: &[tg::sync::PutNodeMessage],
	) -> tg::Result<BTreeMap<tg::tag::Id, Vec<tg::authorization::Permission>>> {
		let mut outputs = BTreeMap::new();
		let graph = graph.lock().unwrap();
		for node in nodes {
			let tg::sync::PutNodeMessage::Tag(message) = node else {
				continue;
			};
			if let Some(permissions) = &message.permissions {
				if !Self::valid_tag_target_permissions(&message.target, permissions) {
					return Err(tg::error!("invalid tag target permissions"));
				}
				outputs.insert(message.id.clone(), permissions.clone());
				continue;
			}
			if let Some(permissions) =
				Self::sync_get_database_tag_permissions_from_tokens(session, message)?
			{
				outputs.insert(message.id.clone(), permissions);
				continue;
			}
			let (aspects, permissions) =
				if let Ok(id) = tg::object::Id::try_from(message.target.clone()) {
					let aspects = vec![tg::authorization::Permission::Object(
						tg::authorization::permission::object::Permission::Node,
					)];
					let permissions = graph.object_local_permissions(&id);
					(aspects, permissions)
				} else if let Ok(id) = tg::process::Id::try_from(message.target.clone()) {
					let aspects = [
						tg::authorization::permission::process::Permission::Node,
						tg::authorization::permission::process::Permission::NodeCommandObjects,
						tg::authorization::permission::process::Permission::NodeErrorObjects,
						tg::authorization::permission::process::Permission::NodeLogObjects,
						tg::authorization::permission::process::Permission::NodeOutputObjects,
					]
					.into_iter()
					.map(tg::authorization::Permission::Process)
					.collect::<Vec<_>>();
					let permissions = graph.process_local_permissions(&id);
					(aspects, permissions)
				} else {
					return Err(tg::error!("invalid tag target"));
				};
			let permissions = if matches!(session.context.principal, tg::Principal::Root) {
				aspects
					.into_iter()
					.map(tg::authorization::Permission::subtree)
					.collect()
			} else {
				aspects
					.into_iter()
					.filter_map(|aspect| {
						[aspect.subtree(), aspect]
							.into_iter()
							.find(|permission| permissions.contains(*permission))
					})
					.collect()
			};
			outputs.insert(message.id.clone(), permissions);
		}

		Ok(outputs)
	}

	fn valid_tag_target_permissions(
		target: &tg::Id,
		permissions: &[tg::authorization::Permission],
	) -> bool {
		if target.kind().is_object() {
			permissions
				.iter()
				.all(|permission| matches!(permission, tg::authorization::Permission::Object(_)))
		} else if target.kind() == tg::id::Kind::Process {
			permissions.iter().all(|permission| {
				matches!(
						permission,
						tg::authorization::Permission::Process(
							tg::authorization::permission::process::Permission::Node
								| tg::authorization::permission::process::Permission::NodeCommandObjects
								| tg::authorization::permission::process::Permission::NodeErrorObjects
								| tg::authorization::permission::process::Permission::NodeLogObjects
								| tg::authorization::permission::process::Permission::NodeOutputObjects
								| tg::authorization::permission::process::Permission::Subtree
								| tg::authorization::permission::process::Permission::SubtreeCommandObjects
								| tg::authorization::permission::process::Permission::SubtreeErrorObjects
								| tg::authorization::permission::process::Permission::SubtreeLogObjects
								| tg::authorization::permission::process::Permission::SubtreeOutputObjects
						)
					)
			})
		} else {
			false
		}
	}

	fn sync_get_database_tag_permissions_from_tokens(
		session: &Session,
		message: &tg::sync::PutNodeTagMessage,
	) -> tg::Result<Option<Vec<tg::authorization::Permission>>> {
		if message.tokens.is_empty() {
			return Ok(None);
		}
		let mut permissions = BTreeSet::new();
		for token in &message.tokens {
			if token.body.resource != message.target
				|| !session
					.server
					.components
					.authorization
					.verify_token(session, token)
			{
				return Err(tg::error!("invalid tag target token"));
			}
			if !Self::valid_tag_target_permissions(&message.target, &token.body.permissions) {
				return Err(tg::error!("invalid tag target token permissions"));
			}
			// Leave tokens with a subject on the target for verification during capture.
			if !token.body.has_subject() {
				permissions.extend(token.body.permissions.iter().copied());
			}
		}

		Ok(Some(permissions.into_iter().collect()))
	}

	async fn sync_get_database_specifiers_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<ControlFlow<Specifiers, tangram_server_core::database::Error>> {
		// Collect the relevant IDs and specifiers.
		let mut ids = BTreeSet::new();
		let mut specifiers = BTreeSet::new();
		for node in nodes {
			let id = Self::sync_get_database_node_id(node)?;
			let specifier = Self::sync_get_database_node_specifier(node)?;
			ids.insert(id.to_string());
			specifiers.insert(specifier.to_string());
			specifiers.extend(specifier.ancestors().map(|specifier| specifier.to_string()));
		}

		// Load the specifiers in batches.
		let mut stored_specifiers = Specifiers::default();
		let ids = ids.into_iter().collect::<Vec<_>>();
		match Self::sync_get_database_load_specifiers_column_with_transaction(
			transaction,
			&mut stored_specifiers,
			"id",
			&ids,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}
		let specifiers = specifiers.into_iter().collect::<Vec<_>>();
		match Self::sync_get_database_load_specifiers_column_with_transaction(
			transaction,
			&mut stored_specifiers,
			"specifier",
			&specifiers,
			batch_size,
		)
		.await?
		{
			ControlFlow::Break(()) => (),
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		Ok(ControlFlow::Break(stored_specifiers))
	}

	async fn sync_get_database_load_specifiers_column_with_transaction(
		transaction: &Transaction<'_>,
		stored_specifiers: &mut Specifiers,
		column: &str,
		values: &[String],
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::Id,
			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
		}

		for values in values.chunks(batch_size) {
			let p = transaction.p();
			let placeholders = (1..=values.len())
				.map(|index| format!("{p}{index}"))
				.collect::<Vec<_>>()
				.join(", ");
			let statement = formatdoc!(
				"
					select id, specifier
					from specifiers
					where {column} in ({placeholders});
				"
			);
			let params = values.iter().cloned().map(db::Value::from).collect();
			let result = transaction
				.query_all_into::<Row>(statement.into(), params)
				.await;
			let rows =
				tangram_server_core::database::retry!(result, "failed to execute the statement");
			for row in rows {
				stored_specifiers.insert(row.id, row.specifier);
			}
		}

		Ok(ControlFlow::Break(()))
	}

	fn sync_get_database_validate_nodes(
		stored_specifiers: &mut Specifiers,
		nodes: &[tg::sync::PutNodeMessage],
	) -> tg::Result<BTreeSet<tg::Id>> {
		let mut created = BTreeSet::new();
		for node in nodes {
			let (id, name, parent, specifier) = match node {
				tg::sync::PutNodeMessage::Group(message) => (
					message.id.clone().into(),
					message.name.as_str(),
					message.parent.as_ref(),
					&message.specifier,
				),
				tg::sync::PutNodeMessage::Object(_)
				| tg::sync::PutNodeMessage::Process(_)
				| tg::sync::PutNodeMessage::Sandbox(_) => {
					return Err(tg::error!("invalid sync node kind"));
				},
				tg::sync::PutNodeMessage::Organization(message) => (
					message.id.clone().into(),
					message.name.as_str(),
					None,
					&message.specifier,
				),
				tg::sync::PutNodeMessage::Secret(message) => (
					message.id.clone().into(),
					message.name.as_str(),
					message.parent.as_ref(),
					&message.specifier,
				),
				tg::sync::PutNodeMessage::Tag(message) => (
					message.id.clone().into(),
					message.name.as_str(),
					message.parent.as_ref(),
					&message.specifier,
				),
				tg::sync::PutNodeMessage::User(message) => (
					message.id.clone().into(),
					message.name.as_str(),
					None,
					&message.specifier,
				),
			};
			if Self::sync_get_database_validate_node(
				stored_specifiers,
				&id,
				name,
				parent,
				specifier,
			)? {
				created.insert(id);
			}
		}

		Ok(created)
	}

	fn sync_get_database_validate_node(
		stored_specifiers: &mut Specifiers,
		id: &tg::Id,
		name: &str,
		parent: Option<&tg::Id>,
		specifier: &tg::Specifier,
	) -> tg::Result<bool> {
		// Validate the ID and specifier.
		if specifier.components().next().is_none() {
			return Err(tg::error!("invalid specifier"));
		}
		let by_id = stored_specifiers.specifiers_by_id.get(id);
		let by_specifier = stored_specifiers.ids_by_specifier.get(specifier);
		Self::sync_get_database_validate_id_and_specifier(id, specifier, by_id, by_specifier)?;
		let created = by_id.is_none();

		// Validate the name and parent.
		if name != specifier.name() {
			return Err(tg::error!("the name does not match the specifier"));
		}
		if matches!(id.kind(), tg::id::Kind::Organization | tg::id::Kind::User)
			&& specifier.components().count() != 1
		{
			return Err(tg::error!(
				"a user or organization specifier must contain one component"
			));
		}
		let actual_parent = if let Some(parent_specifier) = specifier.parent() {
			let parent = stored_specifiers
				.ids_by_specifier
				.get(&parent_specifier)
				.cloned()
				.ok_or_else(|| tg::error!("the parent does not exist"))?;
			if parent.kind() == tg::id::Kind::Secret {
				return Err(tg::error!("a secret cannot be a parent"));
			}
			if parent.kind() == tg::id::Kind::Tag {
				return Err(tg::error!("a tag cannot be a parent"));
			}
			Some(parent)
		} else {
			None
		};
		if parent != actual_parent.as_ref() {
			return Err(tg::error!("the parent does not match the specifier"));
		}

		// Record the new specifier.
		if created {
			stored_specifiers.insert(id.clone(), specifier.clone());
		}

		Ok(created)
	}

	async fn sync_get_database_insert_specifiers_with_transaction(
		transaction: &Transaction<'_>,
		specifiers: &[(tg::Id, Option<tg::Id>, tg::Specifier)],
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		for specifiers in specifiers.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, specifiers.len(), 4);
			let statement = formatdoc!(
				"
					insert into specifiers (id, key, parent, specifier)
					values {values};
				"
			);
			let params = specifiers
				.iter()
				.flat_map(|(id, parent, specifier)| {
					let key = bytes::Bytes::from(specifier.key());
					db::params![
						id.to_string(),
						key,
						parent.as_ref().map(ToString::to_string),
						specifier.to_string()
					]
				})
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to insert the specifiers");
		}

		Ok(ControlFlow::Break(()))
	}

	async fn sync_get_database_put_groups_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let groups = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Group(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		for groups in groups.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, groups.len(), 3);
			let statement = formatdoc!(
				"
					insert into groups (id, name, parent)
					values {values}
					on conflict (id) do update
					set name = excluded.name, parent = excluded.parent;
				"
			);
			let params = groups
				.iter()
				.flat_map(|message| {
					db::params![
						message.id.to_string(),
						message.name.clone(),
						message.parent.as_ref().map(ToString::to_string)
					]
				})
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to put the groups");
		}

		Ok(ControlFlow::Break(()))
	}

	async fn sync_get_database_put_organizations_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let organizations = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Organization(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		for organizations in organizations.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, organizations.len(), 2);
			let statement = formatdoc!(
				"
					insert into organizations (id, name)
					values {values}
					on conflict (id) do update
					set name = excluded.name;
				"
			);
			let params = organizations
				.iter()
				.flat_map(|message| db::params![message.id.to_string(), message.name.clone()])
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to put the organizations");
		}

		Ok(ControlFlow::Break(()))
	}

	async fn sync_get_database_put_secrets_with_transaction(
		session: &Session,
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		created: &BTreeSet<tg::Id>,
		force: bool,
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::secret::Id,

			key: Option<String>,

			value: String,
		}

		let secrets = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Secret(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		if secrets.is_empty() {
			return Ok(ControlFlow::Break(()));
		}

		// Reject overwriting an existing secret with a different value unless force is set.
		if !force {
			let existing = secrets
				.iter()
				.filter(|message| !created.contains(&tg::Id::from(message.id.clone())))
				.map(|message| (message.id.clone(), message.value.as_str()))
				.collect::<BTreeMap<_, _>>();
			let ids = existing.keys().cloned().collect::<Vec<_>>();
			for ids in ids.chunks(batch_size) {
				let p = transaction.p();
				let placeholders = (1..=ids.len())
					.map(|index| format!("{p}{index}"))
					.collect::<Vec<_>>()
					.join(", ");
				let statement =
					format!("select id, key, value from secrets where id in ({placeholders});");
				let params = ids
					.iter()
					.map(ToString::to_string)
					.map(db::Value::from)
					.collect();
				let result = transaction
					.query_all_into::<Row>(statement.into(), params)
					.await;
				let rows =
					tangram_server_core::database::retry!(result, "failed to read the secrets");
				for row in rows {
					let value = session
						.server
						.components
						.secret
						.open_secret(&row.id, row.key, row.value)?;
					if existing
						.get(&row.id)
						.is_some_and(|incoming| *incoming != value.as_str())
					{
						return Err(tg::error!("the secret already has a different value"));
					}
				}
			}
		}

		// Seal and upsert the new or forced secrets.
		let secrets = secrets
			.into_iter()
			.filter(|message| force || created.contains(&tg::Id::from(message.id.clone())))
			.collect::<Vec<_>>();
		for secrets in secrets.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, secrets.len(), 5);
			let statement = formatdoc!(
				"
					insert into secrets (id, key, name, parent, value)
					values {values}
					on conflict (id) do update
					set key = excluded.key, name = excluded.name, parent = excluded.parent, value = excluded.value;
				"
			);
			let mut params = Vec::with_capacity(secrets.len() * 5);
			for message in secrets {
				let (key, value) = session
					.server
					.components
					.secret
					.seal_secret(&message.id, &message.value)?;
				params.extend(db::params![
					message.id.to_string(),
					key,
					message.name.clone(),
					message.parent.as_ref().map(ToString::to_string),
					value,
				]);
			}
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to put the secrets");
		}

		Ok(ControlFlow::Break(()))
	}

	async fn sync_get_database_put_tags_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		tag_permissions: &BTreeMap<tg::tag::Id, Vec<tg::authorization::Permission>>,
		batch_size: usize,
	) -> tg::Result<
		ControlFlow<
			BTreeMap<tg::tag::Id, (Vec<tg::authorization::Permission>, String)>,
			tangram_server_core::database::Error,
		>,
	> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::tag::Id,
			version: String,
		}

		let tags = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Tag(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		let mut outputs = BTreeMap::new();
		for tags in tags.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, tags.len(), 5);
			let statement = formatdoc!(
				"
					insert into tags (id, name, parent, target, version)
					values {values}
					on conflict (id) do update
					set name = excluded.name, parent = excluded.parent, target = excluded.target,
						version = case when tags.target = excluded.target then tags.version else excluded.version end
					returning id, version;
				"
			);
			let mut params = Vec::with_capacity(tags.len() * 5);
			for message in tags {
				let target = Self::sync_get_database_tag_target(&message.target)?;
				params.extend(db::params![
					message.id.to_string(),
					message.name.clone(),
					message.parent.as_ref().map(ToString::to_string),
					target.to_string(),
					tangram_server_tag_common::version(),
				]);
			}
			let result = transaction
				.query_all_into::<Row>(statement.into(), params)
				.await;
			let rows = tangram_server_core::database::retry!(result, "failed to put the tags");
			for row in rows {
				let permissions = tag_permissions
					.get(&row.id)
					.cloned()
					.ok_or_else(|| tg::error!("missing the tag permissions"))?;
				outputs.insert(row.id, (permissions, row.version));
			}
		}

		Ok(ControlFlow::Break(outputs))
	}

	async fn sync_get_database_put_users_with_transaction(
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		batch_size: usize,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let users = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::User(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		for users in users.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, users.len(), 2);
			let statement = formatdoc!(
				"
					insert into users (id, name)
					values {values}
					on conflict (id) do update
					set name = excluded.name;
				"
			);
			let params = users
				.iter()
				.flat_map(|message| db::params![message.id.to_string(), message.name.clone()])
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to put the users");
		}
		for users in users.chunks(batch_size) {
			let p = transaction.p();
			let placeholders = Self::sync_get_database_placeholders(p, users.len(), 1);
			let statement = format!(r#"delete from user_emails where "user" in ({placeholders});"#);
			let params = users
				.iter()
				.map(|message| db::Value::from(message.id.to_string()))
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to delete the user emails");
		}
		let emails = users
			.iter()
			.flat_map(|message| {
				message
					.emails
					.iter()
					.map(|email| (message.id.to_string(), email.clone()))
			})
			.collect::<Vec<_>>();
		for emails in emails.chunks(batch_size) {
			let p = transaction.p();
			let values = Self::sync_get_database_placeholders(p, emails.len(), 2);
			let statement = formatdoc!(
				r#"
					insert into user_emails ("user", email)
					values {values};
				"#
			);
			let params = emails
				.iter()
				.flat_map(|(user, email)| db::params![user.clone(), email.clone()])
				.collect();
			let result = transaction.execute(statement.into(), params).await;
			tangram_server_core::database::retry!(result, "failed to insert the user emails");
		}

		Ok(ControlFlow::Break(()))
	}

	async fn sync_get_database_tag_accounts_with_transaction(
		&self,
		session: &Session,
		transaction: &Transaction<'_>,
		nodes: &[tg::sync::PutNodeMessage],
		stored_specifiers: &Specifiers,
	) -> tg::Result<
		ControlFlow<
			BTreeMap<tg::tag::Id, Option<tg::usage::Account>>,
			tangram_server_core::database::Error,
		>,
	> {
		let mut accounts = BTreeMap::new();
		if !session.server.config.usage.enabled {
			return Ok(ControlFlow::Break(accounts));
		}
		let tags = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Tag(message) = node else {
					return None;
				};

				Some(message)
			})
			.collect::<Vec<_>>();
		let roots = tags
			.iter()
			.map(|message| {
				message
					.specifier
					.prefixes()
					.next()
					.expect("a specifier should have a component")
			})
			.collect::<BTreeSet<_>>();
		let fallback_required = roots.iter().any(|root| {
			!matches!(
				stored_specifiers
					.ids_by_specifier
					.get(root)
					.map(tg::Id::kind),
				Some(tg::id::Kind::Organization | tg::id::Kind::User)
			)
		});
		let fallback = if fallback_required {
			match session
				.server
				.components
				.usage
				.usage_account_with_transaction(session, transaction, &session.context.principal)
				.await?
			{
				ControlFlow::Break(account) => account,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		} else {
			None
		};
		let root_accounts = roots
			.into_iter()
			.map(|root| {
				let account = match stored_specifiers.ids_by_specifier.get(&root) {
					Some(id) if id.kind() == tg::id::Kind::Organization => {
						Some(tg::usage::Account::Organization(id.clone().try_into()?))
					},
					Some(id) if id.kind() == tg::id::Kind::User => {
						Some(tg::usage::Account::User(id.clone().try_into()?))
					},
					Some(_) | None => fallback.clone(),
				};

				Ok((root, account))
			})
			.collect::<tg::Result<BTreeMap<_, _>>>()?;
		for message in tags {
			let root = message
				.specifier
				.prefixes()
				.next()
				.expect("a specifier should have a component");
			let account = root_accounts
				.get(&root)
				.cloned()
				.ok_or_else(|| tg::error!("missing the tag account"))?;
			accounts.insert(message.id.clone(), account);
		}

		Ok(ControlFlow::Break(accounts))
	}

	fn sync_get_database_batch(
		session: &Session,
		nodes: &[tg::sync::PutNodeMessage],
		created: &BTreeSet<tg::Id>,
		tag_accounts: &BTreeMap<tg::tag::Id, Option<tg::usage::Account>>,
		tag_permissions: &BTreeMap<tg::tag::Id, (Vec<tg::authorization::Permission>, String)>,
		touched_at: i64,
	) -> tg::Result<tangram_index::write::Arg> {
		// Create the index args of the groups that were created, each with its create permission.
		let mut groups = BTreeMap::new();
		for node in nodes {
			let tg::sync::PutNodeMessage::Group(message) = node else {
				continue;
			};
			let id = tg::Id::from(message.id.clone());
			if !created.contains(&id) {
				continue;
			}
			let permissions = Self::sync_get_create_permission(session, &id)?
				.into_iter()
				.collect();
			let arg = tangram_index::group::put::Arg {
				groups: Vec::new(),
				id: message.id.clone(),
				parent: message.parent.clone(),
				permissions,
				specifier: message.specifier.clone(),
			};
			groups.insert(id, arg);
		}

		// Create the writes. A group or a tag carries its ancestors that were created and its create permission, so that its write does not depend on another write.
		let mut batch = tangram_index::write::Arg::default();
		for node in nodes {
			let id = Self::sync_get_database_node_id(node)?;
			let permission = if created.contains(&id) {
				Self::sync_get_create_permission(session, &id)?
			} else {
				None
			};
			match node {
				tg::sync::PutNodeMessage::Group(message) => {
					let arg = tangram_index::group::put::Arg {
						groups: Self::sync_get_database_created_ancestors(
							&groups,
							message.parent.as_ref(),
						),
						id: message.id.clone(),
						parent: message.parent.clone(),
						permissions: permission.into_iter().collect(),
						specifier: message.specifier.clone(),
					};
					batch
						.writes
						.push(tangram_index::Write::PutGroup(Box::new(arg)));
				},
				tg::sync::PutNodeMessage::Object(_)
				| tg::sync::PutNodeMessage::Process(_)
				| tg::sync::PutNodeMessage::Sandbox(_) => {
					return Err(tg::error!("invalid sync node kind"));
				},
				tg::sync::PutNodeMessage::Organization(message) => {
					let arg = tangram_index::organization::put::Arg {
						billing_ready: None,
						id: message.id.clone(),
						specifier: message.specifier.clone(),
					};
					batch
						.writes
						.push(tangram_index::Write::PutOrganization(Box::new(arg)));
					if let Some(permission) = permission {
						batch
							.writes
							.push(tangram_index::Write::PutPermission(Box::new(permission)));
					}
				},
				tg::sync::PutNodeMessage::Secret(message) => {
					let arg = tangram_index::secret::put::Arg {
						groups: Self::sync_get_database_created_ancestors(
							&groups,
							message.parent.as_ref(),
						),
						id: message.id.clone(),
						parent: message.parent.clone(),
						permissions: permission.into_iter().collect(),
						specifier: message.specifier.clone(),
					};
					batch
						.writes
						.push(tangram_index::Write::PutSecret(Box::new(arg)));
				},
				tg::sync::PutNodeMessage::Tag(message) => {
					let (permissions, version) = tag_permissions
						.get(&message.id)
						.cloned()
						.ok_or_else(|| tg::error!("missing the tag permissions"))?;
					let target = Self::sync_get_database_tag_target(&message.target)?;
					let mut proven = tangram_server_authorization_common::capturable_permissions(
						&message.target,
					)?
					.empty_like();
					for permission in permissions {
						proven.insert(permission.into());
					}
					let resource = tg::Referent::with_node_and_local_tokens(
						message.target.clone(),
						message.tokens.clone(),
					);
					let root = (resource, proven);
					let destination = message.id.clone().into();
					let captures = session
						.server
						.components
						.authorization
						.create_captures_with_permissions(
							session,
							destination,
							Some(version.clone()),
							vec![root],
							session.context.principal.clone(),
							touched_at,
						)?;
					let arg = tangram_index::tag::put::Arg {
						account: tag_accounts.get(&message.id).cloned().flatten(),
						captures,
						groups: Self::sync_get_database_created_ancestors(
							&groups,
							message.parent.as_ref(),
						),
						id: message.id.clone(),
						name: message.name.clone(),
						parent: message.parent.clone(),
						permissions: permission.into_iter().collect(),
						specifier: message.specifier.clone(),
						target,
						touched_at,
						version,
					};
					batch
						.writes
						.push(tangram_index::Write::PutTag(Box::new(arg)));
				},
				tg::sync::PutNodeMessage::User(message) => {
					let arg = tangram_index::user::put::Arg {
						billing_ready: None,
						id: message.id.clone(),
						specifier: message.specifier.clone(),
					};
					batch
						.writes
						.push(tangram_index::Write::PutUser(Box::new(arg)));
					if let Some(permission) = permission {
						batch
							.writes
							.push(tangram_index::Write::PutPermission(Box::new(permission)));
					}
				},
			}
		}

		Ok(batch)
	}

	/// Get the index args of the created groups that are ancestors of a node, from the outermost to the node's parent.
	fn sync_get_database_created_ancestors(
		groups: &BTreeMap<tg::Id, tangram_index::group::put::Arg>,
		parent: Option<&tg::Id>,
	) -> Vec<tangram_index::group::put::Arg> {
		let mut ancestors = Vec::new();
		let mut parent = parent;
		while let Some(group) = parent.and_then(|id| groups.get(id)) {
			ancestors.push(group.clone());
			parent = group.parent.as_ref();
		}
		ancestors.reverse();
		ancestors
	}

	fn sync_get_database_tag_target(
		target: &tg::Id,
	) -> tg::Result<tg::Either<tg::object::Id, tg::process::Id>> {
		let target = if let Ok(id) = tg::object::Id::try_from(target.clone()) {
			tg::Either::Left(id)
		} else if let Ok(id) = tg::process::Id::try_from(target.clone()) {
			tg::Either::Right(id)
		} else {
			return Err(tg::error!("invalid tag target"));
		};

		Ok(target)
	}

	fn sync_get_database_placeholders(p: &str, rows: usize, columns: usize) -> String {
		Vec::from_fn(rows, |row| {
			let offset = row * columns;
			let values = (1..=columns)
				.map(|column| format!("{p}{}", offset + column))
				.collect::<Vec<_>>()
				.join(", ");
			format!("({values})")
		})
		.join(", ")
	}

	fn sync_get_database_node_depth(node: &tg::sync::PutNodeMessage) -> usize {
		match node {
			tg::sync::PutNodeMessage::Group(message) => message.specifier.components().count(),
			tg::sync::PutNodeMessage::Object(_)
			| tg::sync::PutNodeMessage::Process(_)
			| tg::sync::PutNodeMessage::Sandbox(_) => usize::MAX,
			tg::sync::PutNodeMessage::Organization(message) => {
				message.specifier.components().count()
			},
			tg::sync::PutNodeMessage::Secret(message) => message.specifier.components().count(),
			tg::sync::PutNodeMessage::Tag(message) => message.specifier.components().count(),
			tg::sync::PutNodeMessage::User(message) => message.specifier.components().count(),
		}
	}

	fn sync_get_database_public_tags(
		arg: &tg::sync::Arg,
		nodes: &[tg::sync::PutNodeMessage],
	) -> tg::Result<BTreeSet<tg::tag::Id>> {
		if !arg.public {
			return Ok(BTreeSet::new());
		}

		// Get the specifiers of the roots.
		let mut ids = BTreeSet::new();
		let mut specifiers = BTreeSet::new();
		for root in arg.get.iter().map(|root| &root.node).chain(&arg.roots) {
			match &root.node {
				tg::Selector::Id(id) => {
					ids.insert(id.clone());
				},
				tg::Selector::Specifier(specifier) => {
					specifiers.insert(specifier.clone());
				},
			}
		}
		for node in nodes {
			if let Ok(id) = Self::sync_get_database_node_id(node)
				&& ids.contains(&id)
				&& let Ok(specifier) = Self::sync_get_database_node_specifier(node)
			{
				specifiers.insert(specifier.clone());
			}
		}

		// Reject pushing a secret directly with public.
		for node in nodes {
			let tg::sync::PutNodeMessage::Secret(message) = node else {
				continue;
			};
			let id = tg::Id::from(message.id.clone());
			if ids.contains(&id) || specifiers.contains(&message.specifier) {
				return Err(tg::error!("a secret cannot be public"));
			}
		}

		// Get the tags that are roots or descendants of roots.
		let tags = nodes
			.iter()
			.filter_map(|node| {
				let tg::sync::PutNodeMessage::Tag(message) = node else {
					return None;
				};
				let public = specifiers.contains(&message.specifier)
					|| message
						.specifier
						.ancestors()
						.any(|specifier| specifiers.contains(&specifier));
				public.then(|| message.id.clone())
			})
			.collect();

		Ok(tags)
	}

	fn sync_get_database_node_id(node: &tg::sync::PutNodeMessage) -> tg::Result<tg::Id> {
		let id = match node {
			tg::sync::PutNodeMessage::Group(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Object(_) | tg::sync::PutNodeMessage::Process(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Sandbox(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Secret(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::Tag(message) => message.id.clone().into(),
			tg::sync::PutNodeMessage::User(message) => message.id.clone().into(),
		};

		Ok(id)
	}

	fn sync_get_database_node_parent(
		node: &tg::sync::PutNodeMessage,
	) -> tg::Result<Option<&tg::Id>> {
		let parent = match node {
			tg::sync::PutNodeMessage::Group(message) => message.parent.as_ref(),
			tg::sync::PutNodeMessage::Object(_)
			| tg::sync::PutNodeMessage::Process(_)
			| tg::sync::PutNodeMessage::Sandbox(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(_) | tg::sync::PutNodeMessage::User(_) => None,
			tg::sync::PutNodeMessage::Secret(message) => message.parent.as_ref(),
			tg::sync::PutNodeMessage::Tag(message) => message.parent.as_ref(),
		};

		Ok(parent)
	}

	fn sync_get_database_node_specifier(
		node: &tg::sync::PutNodeMessage,
	) -> tg::Result<&tg::Specifier> {
		let specifier = match node {
			tg::sync::PutNodeMessage::Group(message) => &message.specifier,
			tg::sync::PutNodeMessage::Object(_)
			| tg::sync::PutNodeMessage::Process(_)
			| tg::sync::PutNodeMessage::Sandbox(_) => {
				return Err(tg::error!("invalid sync node kind"));
			},
			tg::sync::PutNodeMessage::Organization(message) => &message.specifier,
			tg::sync::PutNodeMessage::Secret(message) => &message.specifier,
			tg::sync::PutNodeMessage::Tag(message) => &message.specifier,
			tg::sync::PutNodeMessage::User(message) => &message.specifier,
		};

		Ok(specifier)
	}

	fn sync_get_database_replacement_roots(
		stored_specifiers: &Specifiers,
		nodes: &[tg::sync::PutNodeMessage],
	) -> tg::Result<BTreeMap<tg::Id, tg::Specifier>> {
		let mut candidates = BTreeMap::new();
		for node in nodes {
			let id = Self::sync_get_database_node_id(node)?;
			let specifier = Self::sync_get_database_node_specifier(node)?;
			if let Some(existing_specifier) = stored_specifiers.specifiers_by_id.get(&id)
				&& existing_specifier != specifier
			{
				candidates.insert(id.clone(), existing_specifier.clone());
			}
			if let Some(existing_id) = stored_specifiers.ids_by_specifier.get(specifier)
				&& existing_id != &id
			{
				candidates.insert(existing_id.clone(), specifier.clone());
			}
		}
		let mut candidates = candidates.into_iter().collect::<Vec<_>>();
		candidates.sort_by(|(_, a), (_, b)| {
			a.components()
				.count()
				.cmp(&b.components().count())
				.then_with(|| a.cmp(b))
		});
		let mut replacement_roots = BTreeMap::new();
		for (id, specifier) in candidates {
			let covered = replacement_roots.values().any(|root| {
				root == &specifier || specifier.ancestors().any(|ancestor| &ancestor == root)
			});
			if !covered {
				replacement_roots.insert(id, specifier);
			}
		}

		Ok(replacement_roots)
	}

	fn sync_get_database_validate_id_and_specifier(
		id: &tg::Id,
		specifier: &tg::Specifier,
		by_id: Option<&tg::Specifier>,
		by_specifier: Option<&tg::Id>,
	) -> tg::Result<()> {
		if by_id.is_some_and(|candidate| candidate != specifier) {
			return Err(tg::error!("the id is already in use"));
		}
		if by_specifier.is_some_and(|candidate| candidate != id) {
			return Err(tg::error!("the specifier is already in use"));
		}

		Ok(())
	}
}
