use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::{
		Server, Session, location::await_first_found_of_local_regions_remotes_futures,
	},
};

impl Component {
	pub async fn try_get_object_metadata(
		&self,
		session: &Session,
		id: &tg::object::Id,
		mut arg: tg::object::metadata::Arg,
	) -> tg::Result<Option<tg::object::Metadata>> {
		if arg.ancestors.len()
			> session
				.server
				.config
				.verification
				.permissions
				.max_ancestor_hints
		{
			arg.ancestors.clear();
		}

		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the metadata and authorize it without a search.
		let node = if current {
			self.try_get_object_metadata_local_with_server(&session.server, id)
				.await
		} else {
			Ok(None)
		};
		let local = match &node {
			Ok(Some(node)) => self
				.try_get_object_metadata_local(
					session,
					id,
					&arg.ancestors,
					Some(node.clone()),
					false,
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the object metadata")),
			_ => Ok(None),
		};
		if matches!(local, Ok(Some(_))) {
			return local;
		}

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_get_object_metadata_local(session, id, &arg.ancestors, node?, true)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the object metadata"))
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_object_metadata_regions(session, id, &arg.ancestors, &local.regions)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						"failed to get the object metadata from another region"
					)
				})
		};
		let remotes_future = async {
			self.try_get_object_metadata_remotes(session, id, &arg.ancestors, &locations.remotes)
				.await
				.map_err(|error| {
					tg::error!(!error, "failed to get the object metadata from a remote")
				})
		};
		let metadata = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await?;

		Ok(metadata)
	}

	pub(crate) async fn try_get_object_metadata_local(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		node: Option<tg::object::Metadata>,
		exhaustive: bool,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let metadata = match node {
			Some(node) => Some(node),
			None => {
				self.try_get_object_metadata_local_with_server(&session.server, id)
					.await?
			},
		};
		let Some(metadata) = metadata else {
			return Ok(None);
		};
		self.mask_object_metadata(session, id, ancestors, metadata, exhaustive)
			.await
	}

	pub(crate) async fn mask_object_metadata(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		metadata: tg::object::Metadata,
		exhaustive: bool,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let resource = id.clone();
		let authorization = session
			.verify(
				tangram_server_core::verify::Arg::object_read(resource)
					.ancestors(ancestors.to_vec())
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.await?;
		let permissions = authorization.permissions;
		let output = tangram_server_object_common::mask_object_metadata_with_permissions(
			metadata,
			permissions,
		);

		Ok(output)
	}

	async fn try_get_object_metadata_regions(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		regions: &[String],
	) -> tg::Result<Option<tg::object::Metadata>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_object_metadata_region(session, id, ancestors, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(metadata)) => {
					result = Ok(Some(metadata));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(metadata) = result? else {
			return Ok(None);
		};
		Ok(Some(metadata))
	}

	async fn try_get_object_metadata_region(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		region: &str,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let client = session.get_region_session(region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::object::metadata::Arg {
			ancestors: Self::forward_object_ancestors(session, id, ancestors),
			location: Some(location.clone().into()),
		};
		let Some(metadata) = client.try_get_object_metadata(id, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the object metadata"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(metadata))
	}

	async fn try_get_object_metadata_remotes(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<tg::object::Metadata>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_get_object_metadata_remote(session, id, ancestors, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(metadata)) => {
					result = Ok(Some(metadata));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(metadata) = result? else {
			return Ok(None);
		};
		Ok(Some(metadata))
	}

	async fn try_get_object_metadata_remote(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<Option<tg::object::Metadata>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let arg = tg::object::metadata::Arg {
			ancestors: Self::forward_object_ancestors(session, id, ancestors),
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
		};
		let Some(metadata) = client
			.try_get_object_metadata(id, arg)
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					remote = %remote.name,
					"failed to get the object metadata"
				)
			})?
		else {
			return Ok(None);
		};
		Ok(Some(metadata))
	}

	pub(crate) async fn try_get_object_metadata_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		id: &str,
	) -> tg::Result<http::Response<BoxBody>> {
		// Get the accept header.
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;

		// Parse the object id.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the object id"))?;

		// Get the arg.
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the object metadata.
		let Some(output) = self.try_get_object_metadata(session, &id, arg).await? else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

		// Create the response.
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
		let response = response.body(body).unwrap();
		Ok(response)
	}
}

impl Component {
	pub(crate) async fn try_get_object_metadata_local_with_server(
		&self,
		server: &Server,
		id: &tg::object::Id,
	) -> tg::Result<Option<tg::object::Metadata>> {
		Ok(server
			.index
			.try_get_object(id)
			.await?
			.map(|object| object.metadata))
	}
}
