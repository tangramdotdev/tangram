use {
	crate::{Component, graph::put::Node, put::State},
	futures::FutureExt as _,
	indoc::formatdoc,
	std::{ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_index::prelude::*,
	tangram_server_core::Session,
};

#[derive(Clone)]
struct ReadArg {
	children: bool,
	id: tg::Id,
	permissions: tg::authorization::permission::Set,
	send: bool,
}

struct Output {
	children: Vec<tg::Id>,
	message: Option<tg::sync::PutNodeMessage>,
}

impl Component {
	pub(super) async fn sync_put_database(
		&self,
		session: &Session,
		state: Arc<State>,
		mut receiver: tokio::sync::mpsc::Receiver<Node>,
	) -> tg::Result<()> {
		while let Some(node) = receiver.recv().await {
			self.sync_put_database_node(session, &state, node).await?;
		}

		Ok(())
	}

	async fn sync_put_database_node(
		&self,
		session: &Session,
		state: &State,
		node: Node,
	) -> tg::Result<()> {
		// Require network access for syncing a secret, because sync does not verify a checksum.
		if node.id.kind() == tg::id::Kind::Secret {
			session.verify_request_with_network_access()?;
		}

		// Authorize the node.
		let permission = Self::sync_put_database_read_permission(&node.id)?;
		let resource = state.graph.lock().unwrap().resource(node.id.clone());
		let permissions = tg::authorization::permission::Set::from_permission(permission);
		let authorization = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permissions)
					.current_sync(Some(&state.current_sync)),
			)
			.await?;
		let authorized = authorization.permissions.contains(permission);
		let visible = node.id.kind() == tg::id::Kind::Tag
			&& session
				.server
				.index
				.visible(std::slice::from_ref(&node.id), &session.context.principal)
				.await?
				.pop()
				.unwrap();
		if !authorized && !visible {
			state.finish_missing(session, &node).await;
			return Ok(());
		}

		// Read the node.
		let children = node.descendants
			&& match node.id.kind() {
				tg::id::Kind::Group => state.arg.group_children,
				tg::id::Kind::Organization => state.arg.organization_children,
				tg::id::Kind::Tag => state.arg.tag_targets,
				tg::id::Kind::User => state.arg.user_children,
				_ => false,
			};
		let arg = ReadArg {
			children,
			id: node.id.clone(),
			permissions: authorization.permissions,
			send: node.send,
		};
		let output = self.sync_put_database_read(session, arg).await?;
		let Some(output) = output else {
			state.finish_missing(session, &node).await;
			return Ok(());
		};

		if node.descendants {
			state.queue.update(|graph| {
				let goal = graph.remote_process_goal(&node.id, &state.subject);
				graph.update_node_remote_children(&node, &output.children, &goal);
			});
		}

		// Send the node and enqueue its children.
		if output.message.is_some() {
			tangram_server_core::checkpoint!(
				session.server,
				"sync.put.database.node.send",
				descendants = node.descendants,
				id = %node.id,
			)
			.await;
		}
		state.send_node(&node, output.message).await?;
		tangram_server_core::checkpoint!(
			session.server,
			"sync.put.database.node",
			descendants = node.descendants,
			id = %node.id,
		)
		.await;
		let children = output.children.into_iter().map(|child| (child, None));
		state.finish_node(&node, children);

		Ok(())
	}

	async fn sync_put_database_read(
		&self,
		session: &Session,
		arg: ReadArg,
	) -> tg::Result<Option<Output>> {
		let component = self.clone();
		let session = session.clone();
		session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let arg = arg.clone();
				let component = component.clone();
				let session = session.clone();
				async move {
					component
						.sync_put_database_read_with_transaction(&session, transaction, &arg)
						.await
				}
				.boxed()
			})
			.await
	}

	async fn sync_put_database_read_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: &ReadArg,
	) -> tg::Result<ControlFlow<Option<Output>, tangram_server_core::database::Error>> {
		let specifier =
			match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
				transaction,
				&arg.id,
			)
			.await?
			{
				ControlFlow::Break(specifier) => specifier,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
		let Some(specifier) = specifier else {
			return Ok(ControlFlow::Break(None));
		};
		let children = if arg.children {
			match self
				.sync_put_database_read_children_with_transaction(
					session,
					transaction,
					&arg.id,
					arg.permissions,
				)
				.await?
			{
				ControlFlow::Break(children) => children,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		} else {
			Vec::new()
		};
		let message = if arg.send {
			Some(match arg.id.kind() {
				tg::id::Kind::Group => {
					let id = arg.id.clone().try_into()?;
					let group = match session
						.server
						.components
						.group
						.try_get_group_with_transaction(transaction, &id)
						.await?
					{
						ControlFlow::Break(group) => group,
						ControlFlow::Continue(error) => {
							return Ok(ControlFlow::Continue(error));
						},
					}
					.ok_or_else(|| tg::error!("failed to find the group"))?;
					let children = children.clone();
					tg::sync::PutNodeMessage::Group(tg::sync::PutNodeGroupMessage {
						children,
						id,
						name: group.name,
						parent: group.parent,
						specifier,
					})
				},
				tg::id::Kind::Organization => {
					let id = arg.id.clone().try_into()?;
					let organization = match session
						.server
						.components
						.organization
						.try_get_organization_with_transaction(transaction, &id)
						.await?
					{
						ControlFlow::Break(organization) => organization,
						ControlFlow::Continue(error) => {
							return Ok(ControlFlow::Continue(error));
						},
					}
					.ok_or_else(|| tg::error!("failed to find the organization"))?;
					let children = children.clone();
					tg::sync::PutNodeMessage::Organization(tg::sync::PutNodeOrganizationMessage {
						children,
						id,
						name: organization.name,
						specifier,
					})
				},
				tg::id::Kind::Secret => {
					let id = arg.id.clone().try_into()?;
					let (secret, value) = match session
						.server
						.components
						.secret
						.try_get_secret_with_transaction(transaction, &id)
						.await?
					{
						ControlFlow::Break(secret) => secret,
						ControlFlow::Continue(error) => {
							return Ok(ControlFlow::Continue(error));
						},
					}
					.ok_or_else(|| tg::error!("failed to find the secret"))?;
					tg::sync::PutNodeMessage::Secret(tg::sync::PutNodeSecretMessage {
						id,
						name: secret.name,
						parent: secret.parent,
						specifier,
						value,
					})
				},
				tg::id::Kind::Tag => {
					let id = arg.id.clone().try_into()?;
					let data = match session
						.server
						.components
						.tag
						.get_tag_data_with_transaction(transaction, &id)
						.await?
					{
						ControlFlow::Break(data) => data,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					let id = data.id;
					let target = match data.target {
						tg::tag::data::Target::Object(id) => id.into(),
						tg::tag::data::Target::Process(id) => id.into(),
					};
					tg::sync::PutNodeMessage::Tag(tg::sync::PutNodeTagMessage {
						id,
						name: data.name,
						parent: data.parent,
						permissions: None,
						specifier: data.specifier,
						target,
						target_included: !children.is_empty(),
					})
				},
				tg::id::Kind::User => {
					let id = arg.id.clone().try_into()?;
					let user = match session
						.server
						.components
						.user
						.try_get_user_with_transaction(transaction, &id)
						.await?
					{
						ControlFlow::Break(user) => user,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					}
					.ok_or_else(|| tg::error!("failed to find the user"))?;
					let children = children.clone();
					tg::sync::PutNodeMessage::User(tg::sync::PutNodeUserMessage {
						children,
						emails: user.emails,
						id,
						name: user.name,
						specifier,
					})
				},
				_ => return Err(tg::error!(id = %arg.id, "invalid database node kind")),
			})
		} else {
			None
		};
		let output = Output { children, message };

		Ok(ControlFlow::Break(Some(output)))
	}

	async fn sync_put_database_read_children_with_transaction(
		&self,
		session: &Session,
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::Id,
		permissions: tg::authorization::permission::Set,
	) -> tg::Result<ControlFlow<Vec<tg::Id>, tangram_server_core::database::Error>> {
		if id.kind() == tg::id::Kind::Tag {
			let permission = tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Read,
			);
			if !permissions.contains(permission) {
				return Ok(ControlFlow::Break(Vec::new()));
			}
			let tag = id.clone().try_into()?;
			let data = match session
				.server
				.components
				.tag
				.get_tag_data_with_transaction(transaction, &tag)
				.await?
			{
				ControlFlow::Break(data) => data,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			let target = data.target;
			let id: tg::Id = match target {
				tg::tag::data::Target::Object(id) => id.into(),
				tg::tag::data::Target::Process(id) => id.into(),
			};
			return Ok(ControlFlow::Break(vec![id]));
		}
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::Id,
		}
		let p = transaction.p();
		let statement = formatdoc!(
			"
				select id from groups where parent = {p}1
				union all
				select id from secrets where parent = {p}1
				union all
				select id from tags where parent = {p}1
				order by id;
			"
		);
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let children = rows.into_iter().map(|row| row.id).collect();

		Ok(ControlFlow::Break(children))
	}

	fn sync_put_database_read_permission(id: &tg::Id) -> tg::Result<tg::authorization::Permission> {
		let permission = match id.kind() {
			tg::id::Kind::Group => tg::authorization::Permission::Group(
				tg::authorization::permission::group::Permission::Read,
			),
			tg::id::Kind::Organization => tg::authorization::Permission::Organization(
				tg::authorization::permission::organization::Permission::Read,
			),
			tg::id::Kind::Secret => tg::authorization::Permission::Secret(
				tg::authorization::permission::secret::Permission::Read,
			),
			tg::id::Kind::Tag => tg::authorization::Permission::Tag(
				tg::authorization::permission::tag::Permission::Read,
			),
			tg::id::Kind::User => tg::authorization::Permission::User(
				tg::authorization::permission::user::Permission::Read,
			),
			_ => return Err(tg::error!(%id, "invalid database node kind")),
		};

		Ok(permission)
	}
}
