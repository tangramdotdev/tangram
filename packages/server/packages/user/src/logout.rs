use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::Session,
};

impl Component {
	pub(crate) async fn logout(
		&self,
		session: &Session,
		mut arg: tg::user::logout::Arg,
	) -> tg::Result<()> {
		let location = session.default_location(arg.location.as_ref()).await?;
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(&region).await?;
				let location = tg::Location::Local(tg::location::Local {
					region: Some(region),
				});
				arg.location = Some(location.into());
				client.logout(arg).await?;
			},
			tg::Location::Local(_) => {
				self.logout_local(session).await?;
			},
			tg::Location::Remote(remote) => {
				session
					.server
					.components
					.remote
					.verify_request_can_mutate_remotes(session)?;
				let client = session
					.server
					.components
					.remote
					.get_remote_session(session, &remote.name)
					.await?;
				arg.location = Some(
					tg::Location::Local(tg::location::Local {
						region: remote.region,
					})
					.into(),
				);
				client
					.logout(arg)
					.await
					.map_err(|error| tg::error!(!error, "failed to log out of the remote"))?;
				session
					.server
					.components
					.remote
					.set_remote_token(session, &remote.name, None)
					.await?;
			},
		}
		Ok(())
	}

	async fn logout_local(&self, session: &Session) -> tg::Result<()> {
		if !session.server.is_primary_region() {
			return self.logout_primary_region(session).await;
		}
		session
			.server
			.components
			.token
			.revoke_session_token(session)
			.await?;
		Ok(())
	}

	async fn logout_primary_region(&self, session: &Session) -> tg::Result<()> {
		let client = session
			.get_primary_region_session()
			.await
			.map_err(|error| tg::error!(!error, "failed to get the primary region session"))?;
		let arg = tg::user::logout::Arg {
			location: Some(tg::Location::Local(tg::location::Local::default()).into()),
		};
		client
			.logout(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to log out in the primary region"))?;

		Ok(())
	}

	pub(crate) async fn logout_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		self.logout(session, arg).await?;
		let response = http::Response::builder()
			.status(http::StatusCode::NO_CONTENT)
			.empty()
			.unwrap()
			.boxed_body();

		Ok(response)
	}
}
