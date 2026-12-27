use {
	crate::Component,
	futures::FutureExt as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_index::prelude::*,
	tangram_server_core::Session,
};

impl Component {
	pub(crate) fn verify_request_can_mutate_remotes(session: &Session) -> tg::Result<()> {
		if matches!(
			session.context.principal,
			tg::Principal::Process(_) | tg::Principal::Sandbox(_)
		) {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}

		Ok(())
	}

	/// Create the error for a caller that owns no remotes, which tells a runner to configure its remote.
	pub(crate) fn no_remotes_error(session: &Session) -> tg::Error {
		if matches!(session.context.principal, tg::Principal::Runner(_)) {
			return tg::error!(
				"a runner cannot own remotes; set runner.remote in the runner's configuration"
			);
		}
		tg::error!(unauthorized, "unauthorized")
	}

	/// Resolve the principal whose remotes a request uses from the arg, or else from the session, where the anonymous principal and runners own no remotes.
	pub(crate) async fn try_resolve_remote_arg_principal(
		&self,
		session: &Session,
		principal: Option<tg::principal::Selector>,
	) -> tg::Result<Option<tg::Principal>> {
		if let Some(principal) = principal {
			let Some(principal) =
				Self::resolve_remote_principal_selector(session, &principal).await?
			else {
				return Err(tg::error!("failed to resolve the remote principal"));
			};
			Self::authorize_remote_principal(session, &principal).await?;
			return Ok(Some(principal));
		}
		let principal = match &session.context.principal {
			tg::Principal::Process(_) | tg::Principal::Sandbox(_) => {
				self.resolve_remote_context_principal(session, &session.context.principal)
					.await?
			},
			principal => principal.clone(),
		};
		let principal = match principal {
			tg::Principal::Anonymous | tg::Principal::Runner(_) => None,
			tg::Principal::Group(id) => Some(tg::Principal::Group(id)),
			tg::Principal::Organization(id) => Some(tg::Principal::Organization(id)),
			tg::Principal::Process(_) => return Err(tg::error!(unauthorized, "unauthorized")),
			tg::Principal::Root => Some(tg::Principal::Root),
			tg::Principal::Sandbox(_) => return Err(tg::error!(unauthorized, "unauthorized")),
			tg::Principal::User(id) => Some(tg::Principal::User(id)),
		};

		Ok(principal)
	}

	pub(crate) async fn try_resolve_remote_selector_principal(
		&self,
		session: &Session,
		remote: &tg::remote::Selector,
		principal: Option<tg::principal::Selector>,
	) -> tg::Result<Option<tg::Principal>> {
		// Resolve the principal from the arg or the session unless the remote is selected by ID alone.
		let (tg::remote::Selector::Id(id), None) = (remote, &principal) else {
			let principal = self
				.try_resolve_remote_arg_principal(session, principal)
				.await?;
			return Ok(principal);
		};

		// Get the principal of the remote, and treat a remote the session may not manage as absent.
		let Some(principal) = Self::try_get_remote_principal(session, id).await? else {
			return Ok(None);
		};
		let default = self.try_resolve_remote_arg_principal(session, None).await?;
		if default.as_ref() != Some(&principal) {
			let authorized = Self::is_remote_principal_authorized(session, &principal).await?;
			if !authorized {
				return Ok(None);
			}
		}

		Ok(Some(principal))
	}

	async fn try_get_remote_principal(
		session: &Session,
		remote: &tg::remote::Id,
	) -> tg::Result<Option<tg::Principal>> {
		let remote = remote.clone();
		session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let remote = remote.clone();
				async move {
					Self::try_get_remote_principal_with_transaction(transaction, &remote).await
				}
				.boxed()
			})
			.await
	}

	async fn try_get_remote_principal_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		remote: &tg::remote::Id,
	) -> tg::Result<ControlFlow<Option<tg::Principal>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "Option<db::value::FromStr>")]
			principal: Option<tg::Principal>,
		}

		let p = transaction.p();
		let statement = format!("select principal from remotes where id = {p}1;");
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![remote.to_string()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let principal = row.map(|row| row.principal.unwrap_or(tg::Principal::Root));

		Ok(ControlFlow::Break(principal))
	}

	async fn authorize_remote_principal(
		session: &Session,
		principal: &tg::Principal,
	) -> tg::Result<()> {
		let authorized = Self::is_remote_principal_authorized(session, principal).await?;
		if !authorized {
			return Err(tg::error!(unauthorized, "unauthorized"));
		}
		Ok(())
	}

	pub(crate) fn remote_principal_id(principal: &tg::Principal) -> tg::Result<tg::Id> {
		match principal {
			tg::Principal::Group(id) => Ok(id.clone().into()),
			tg::Principal::Organization(id) => Ok(id.clone().into()),
			tg::Principal::User(id) => Ok(id.clone().into()),
			_ => Err(tg::error!("invalid remote principal")),
		}
	}

	pub(crate) fn remote_principal_parameter(principal: &tg::Principal) -> Option<String> {
		(!matches!(principal, tg::Principal::Root)).then(|| principal.to_string())
	}

	async fn is_remote_principal_authorized(
		session: &Session,
		principal: &tg::Principal,
	) -> tg::Result<bool> {
		if matches!(principal, tg::Principal::Root) {
			let authorized = matches!(session.context.principal, tg::Principal::Root);
			return Ok(authorized);
		}
		let id = Self::remote_principal_id(principal)?;
		let permission = tangram_server_grant_common::write_permission_for_resource(&id)?;
		let authorization = session
			.verify(tangram_server_core::verify::Arg::new(id).required(permission))
			.await?;
		let authorized = authorization.permissions.contains(permission);

		Ok(authorized)
	}

	async fn resolve_remote_principal_selector(
		session: &Session,
		principal: &tg::principal::Selector,
	) -> tg::Result<Option<tg::Principal>> {
		let principal = principal.clone();
		session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let principal = principal.clone();
				async move {
					Self::resolve_remote_principal_selector_with_transaction(
						transaction,
						&principal,
					)
					.await
				}
				.boxed()
			})
			.await
	}

	async fn resolve_remote_principal_selector_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		principal: &tg::principal::Selector,
	) -> tg::Result<ControlFlow<Option<tg::Principal>, tangram_server_core::database::Error>> {
		match principal {
			tg::principal::Selector::Principal(principal) => match principal {
				tg::Principal::Group(id) => {
					let id = id.clone();
					let specifier = match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
						transaction,
						&id.clone().into(),
					)
					.await?
					{
						ControlFlow::Break(specifier) => specifier,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					Ok(ControlFlow::Break(
						specifier.map(|_| tg::Principal::Group(id)),
					))
				},
				tg::Principal::Organization(id) => {
					let id = id.clone();
					let specifier = match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
						transaction,
						&id.clone().into(),
					)
					.await?
					{
						ControlFlow::Break(specifier) => specifier,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					Ok(ControlFlow::Break(
						specifier.map(|_| tg::Principal::Organization(id)),
					))
				},
				tg::Principal::Root => Ok(ControlFlow::Break(Some(tg::Principal::Root))),
				tg::Principal::User(id) => {
					let id = id.clone();
					let specifier = match tangram_server_node_common::specifier::try_get_specifier_for_id_with_transaction(
						transaction,
						&id.clone().into(),
					)
					.await?
					{
						ControlFlow::Break(specifier) => specifier,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					Ok(ControlFlow::Break(
						specifier.map(|_| tg::Principal::User(id)),
					))
				},
				tg::Principal::Process(_)
				| tg::Principal::Anonymous
				| tg::Principal::Runner(_)
				| tg::Principal::Sandbox(_) => Err(tg::error!("invalid remote principal")),
			},
			tg::principal::Selector::Specifier(specifier) => {
				let id = match tangram_server_node_common::specifier::try_get_id_for_specifier_with_transaction(
					transaction,
					specifier,
				)
				.await?
				{
					ControlFlow::Break(id) => id,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				let Some(id) = id else {
					return Ok(ControlFlow::Break(None));
				};
				let principal = match id.kind() {
					tg::id::Kind::Group => tg::Principal::Group(id.try_into()?),
					tg::id::Kind::Organization => tg::Principal::Organization(id.try_into()?),
					tg::id::Kind::User => tg::Principal::User(id.try_into()?),
					_ => return Err(tg::error!("invalid remote principal")),
				};
				Ok(ControlFlow::Break(Some(principal)))
			},
		}
	}

	pub(crate) async fn resolve_remote_context_principal(
		&self,
		session: &Session,
		principal: &tg::Principal,
	) -> tg::Result<tg::Principal> {
		self.try_resolve_remote_context_principal(session, principal)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the owner"))
	}

	pub(crate) async fn try_resolve_remote_context_principal(
		&self,
		session: &Session,
		principal: &tg::Principal,
	) -> tg::Result<Option<tg::Principal>> {
		let owner = match principal {
			tg::Principal::Process(id) => session
				.server
				.components
				.runner
				.state()
				.try_get_process(id)
				.map(|process| process.owner),
			tg::Principal::Sandbox(id) => session
				.server
				.components
				.runner
				.state()
				.try_get_sandbox(id)
				.map(|sandbox| sandbox.data.owner),
			_ => None,
		};
		if let Some(owner) = owner {
			return Ok(Some(owner));
		}

		let owner = match principal {
			tg::Principal::Process(id) => session
				.server
				.index
				.try_get_process(id)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the process from the index"),
				)?
				.filter(|process| process.status.is_some())
				.map(|process| process.owner),
			tg::Principal::Sandbox(id) => session
				.server
				.index
				.try_get_sandbox(id)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the sandbox from the index"),
				)?
				.and_then(|sandbox| sandbox.data)
				.map(|sandbox| sandbox.data.owner),
			_ => return Ok(Some(principal.clone())),
		};
		if let Some(owner) = owner {
			return Ok(Some(owner));
		}

		// Ask the holder while the index catches up, because a process or a sandbox can send a request before its record is indexed.
		let owner = match principal {
			tg::Principal::Process(id) => session
				.server
				.components
				.process
				.try_get_process_local_inner(session, id, false)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to get the process"))?
				.map(|process| process.data.owner),
			tg::Principal::Sandbox(id) => session
				.server
				.components
				.sandbox
				.try_get_sandbox_local_inner(session, id)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to get the sandbox"))?
				.map(|sandbox| sandbox.data.owner),
			_ => unreachable!(),
		};

		Ok(owner)
	}
}
