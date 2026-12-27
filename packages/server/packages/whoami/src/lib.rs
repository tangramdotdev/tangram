use {
	futures::{FutureExt as _, future::BoxFuture},
	tangram_client::prelude::*,
	tangram_http::{body::Boxed as BoxBody, request::Ext as _, response::Ext as _},
	tangram_server_core::Session,
};

/// The component.
#[derive(Clone, Default)]
pub struct Component {}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	pub(crate) async fn whoami(
		&self,
		session: &Session,
		arg: tg::whoami::Arg,
	) -> tg::Result<tg::Principal> {
		let location = session
			.default_location(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the location"))?;
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				self.whoami_region(session, arg, region).await
			},
			tg::Location::Local(_) => Ok(Self::whoami_local(session)),
			tg::Location::Remote(remote) => self.whoami_remote(session, arg, remote).await,
		}
	}

	fn whoami_local(session: &Session) -> tg::Principal {
		session.context.principal.clone()
	}

	async fn whoami_region(
		&self,
		session: &Session,
		mut arg: tg::whoami::Arg,
		region: String,
	) -> tg::Result<tg::Principal> {
		let client = session.get_region_session(&region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: Some(region.clone()),
			})
			.into(),
		);
		let output = client
			.whoami(arg)
			.await
			.map_err(|error| tg::error!(!error, region = %region, "failed to get the principal"))?;

		Ok(output)
	}

	async fn whoami_remote(
		&self,
		session: &Session,
		mut arg: tg::whoami::Arg,
		remote: tg::location::Remote,
	) -> tg::Result<tg::Principal> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;
		arg.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		let output = client.whoami(arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the principal"),
		)?;

		Ok(output)
	}

	pub(crate) async fn whoami_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let output = self.whoami(session, arg).await.map_err(|error| {
			tangram_server_core::http::replayable_error(error, "failed to get the principal")
		})?;
		let (content_type, body) = match accept
			.as_ref()
			.map(|accept| (accept.type_(), accept.subtype()))
		{
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let body = BoxBody::with_json(&output).unwrap();
				(Some(content_type), body)
			},
			Some((type_, subtype)) => {
				return Err(tg::error!(argument, %type_, %subtype, "invalid accept type"));
			},
		};
		let mut response = http::Response::builder();
		if let Some(content_type) = content_type {
			response = response.header(http::header::CONTENT_TYPE, content_type.to_string());
		}
		let response = response.body(body).unwrap().boxed_body();
		Ok(response)
	}

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::GET, ["whoami"]) => self.whoami_request(session, request).await,
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::whoami::Component for Component {
	fn whoami<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::whoami::Arg,
	) -> BoxFuture<'a, tg::Result<tg::Principal>> {
		self.whoami(session, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}
