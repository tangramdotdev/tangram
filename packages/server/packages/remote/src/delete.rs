use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn try_delete_remote(
		&self,
		session: &Session,
		remote: &tg::remote::Selector,
		arg: tg::remote::delete::Arg,
	) -> tg::Result<Option<()>> {
		if !session.server.is_primary_region() {
			return self
				.delete_remote_primary_region(session, remote, arg)
				.await;
		}
		Self::verify_request_can_mutate_remotes(session)?;
		// Refuse a caller that names no principal and owns no remotes, which is an anonymous caller or a runner.
		if arg.principal.is_none()
			&& self
				.try_resolve_remote_arg_principal(session, None)
				.await?
				.is_none()
		{
			return Err(Self::no_remotes_error(session));
		}
		let Some(principal) = self
			.try_resolve_remote_selector_principal(session, remote, arg.principal)
			.await?
		else {
			return Ok(None);
		};
		let remote = remote.clone();
		let output = session
			.server
			.database
			.run(|transaction| {
				let principal = principal.clone();
				let remote = remote.clone();
				async move {
					Self::delete_remote_with_transaction(transaction, &remote, &principal).await
				}
				.boxed()
			})
			.await
			.map_err(|error| tg::error!(!error, "failed to delete the remote"))?;

		Ok(output)
	}

	async fn delete_remote_primary_region(
		&self,
		session: &Session,
		remote: &tg::remote::Selector,
		arg: tg::remote::delete::Arg,
	) -> tg::Result<Option<()>> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		let deleted = client
			.try_delete_remote(remote, arg)
			.await
			.map_err(|error| {
				tg::error!(!error, "failed to delete the remote in the primary region")
			})?;

		Ok(deleted)
	}

	async fn delete_remote_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		remote: &tg::remote::Selector,
		principal: &tg::Principal,
	) -> tg::Result<ControlFlow<Option<()>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			name: String,
		}

		let p = transaction.p();
		let column = crate::selector_column(remote);
		let statement = formatdoc!(
			r"
				delete from remotes
				where coalesce(principal, '') = {p}1 and {column} = {p}2
				returning name;
			",
		);
		let principal = Self::remote_principal_parameter(principal);
		let params = db::params![principal.as_deref().unwrap_or_default(), remote.to_string()];
		let result = transaction
			.query_optional_into::<Row>(statement.into(), params)
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");

		let Some(row) = row else {
			return Ok(ControlFlow::Break(None));
		};
		let location = tg::Location::with_remote(row.name);
		match tangram_server_response_core::delete_responses_with_transaction(
			transaction,
			Some(location),
		)
		.await?
		{
			ControlFlow::Break(_) => {},
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		}

		Ok(ControlFlow::Break(Some(())))
	}

	pub(crate) async fn delete_remote_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		remote: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		session.verify_request_from_host()?;

		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Delete the remote.
		let remote = remote
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the remote"))?;
		let deleted = self
			.try_delete_remote(session, &remote, arg)
			.await
			.map_err(|error| tg::error!(!error, %remote, "failed to delete the remote"))?;
		if deleted.is_none() {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		}

		// Create the response.
		match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR)) => (),
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		}

		let response = http::Response::builder().empty().unwrap().boxed_body();
		Ok(response)
	}
}
