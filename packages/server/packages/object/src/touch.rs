use {
	crate::Component,
	futures::{StreamExt as _, stream::FuturesUnordered},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::{
		Session,
		location::{await_regions_future_then_remotes_future, combine_results},
	},
};

impl Component {
	pub async fn try_touch_object(
		&self,
		session: &Session,
		id: &tg::object::Id,
		mut arg: tg::object::touch::Arg,
	) -> tg::Result<Option<()>> {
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

		// Touch the object locally.
		let current = locations.local.as_ref().is_some_and(|local| local.current);
		let local = if current {
			self.try_touch_object_local(session, id, &arg.ancestors)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to touch the object"))
		} else {
			Ok(None)
		};
		if matches!(local, Ok(Some(()))) {
			return local;
		}

		// Try the regions and then the remotes.
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_touch_object_regions(session, id, &arg.ancestors, &local.regions)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to touch the object in another region"),
				)
		};
		let remotes_future = async {
			self.try_touch_object_remotes(session, id, &arg.ancestors, &locations.remotes)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to touch the object in a remote"))
		};
		let output = await_regions_future_then_remotes_future(regions_future, remotes_future).await;
		let output = combine_results(local, output)?;

		Ok(output)
	}

	async fn try_touch_object_local(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
	) -> tg::Result<Option<()>> {
		// Authorize the node permission, and get the subtree permission if the caller holds it.
		let permission = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let mut requested = tg::authorization::permission::object::Set::empty();
		requested.insert(tg::authorization::permission::object::Set::NODE);
		requested.insert(tg::authorization::permission::object::Set::SUBTREE);
		let requested = tg::authorization::permission::Set::Object(requested);
		let resource = id.clone();
		let output = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.ancestors(ancestors.to_vec())
					.required(permission)
					.optional(requested),
			)
			.await?;
		if !output.permissions.contains(permission) {
			return Ok(None);
		}
		let permissions = output.permissions;

		// Touch the object.
		let Some(_) = self
			.touch_authorized_objects(
				session,
				std::slice::from_ref(id),
				std::slice::from_ref(&permissions),
			)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to touch the object"))?
			.pop()
			.unwrap()
		else {
			return Ok(None);
		};

		Ok(Some(()))
	}

	async fn try_touch_object_regions(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		regions: &[String],
	) -> tg::Result<Option<()>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_touch_object_region(session, id, ancestors, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(error) => {
					result = Err(error);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_touch_object_region(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		region: &str,
	) -> tg::Result<Option<()>> {
		let client = session.get_region_session(region).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::object::touch::Arg {
			ancestors: Self::forward_object_ancestors(session, id, ancestors),
			location: Some(location.clone().into()),
		};
		let Some(()) = client.try_touch_object(id, arg).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to touch the object"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(()))
	}

	async fn try_touch_object_remotes(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<()>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_touch_object_remote(session, id, ancestors, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(error) => {
					result = Err(error);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_touch_object_remote(
		&self,
		session: &Session,
		id: &tg::object::Id,
		ancestors: &[tg::Id],
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<Option<()>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the remote client"),
			)?;

		let arg = tg::object::touch::Arg {
			ancestors: Self::forward_object_ancestors(session, id, ancestors),
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
		};
		let Some(()) = client.try_touch_object(id, arg).await.map_err(
			|error| tg::error!(!error, %id, remote = %remote.name, "failed to touch the object"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(()))
	}

	/// Touch objects with the permissions that the caller has already proved for each, refreshing each object's touch time and the usage row of the session's usage account. This does no authorization.
	pub async fn touch_authorized_objects(
		&self,
		session: &Session,
		ids: &[tg::object::Id],
		permissions: &[tg::authorization::permission::Set],
	) -> tg::Result<Vec<Option<tangram_index::object::Object>>> {
		let touched_at = session.server.clock.unix_timestamp();
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let objects = session
			.server
			.index
			.touch_objects_with_account(
				ids,
				account.as_ref(),
				Some(permissions),
				touched_at,
				session.server.config.object.time_to_touch,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the objects"))?;
		Ok(objects)
	}

	pub(crate) async fn try_touch_object_request(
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
		let arg = request
			.json_or_default()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Touch the object.
		let Some(()) = self
			.try_touch_object(session, &id, arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to touch the object"))?
		else {
			return Ok(http::Response::builder()
				.not_found()
				.empty()
				.unwrap()
				.boxed_body());
		};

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
