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
	pub(crate) async fn try_touch_process(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::touch::Arg,
	) -> tg::Result<Option<()>> {
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		// Touch the process locally.
		let current = locations.local.as_ref().is_some_and(|local| local.current);
		let local = if current {
			self.try_touch_process_local(session, id)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to touch the process"))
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
			self.try_touch_process_regions(session, id, &local.regions)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to touch the process in another region"),
				)
		};
		let remotes_future = async {
			self.try_touch_process_remotes(session, id, &locations.remotes)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to touch the process in a remote"))
		};
		let output = await_regions_future_then_remotes_future(regions_future, remotes_future).await;
		let output = combine_results(local, output)?;

		Ok(output)
	}

	async fn try_touch_process_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
	) -> tg::Result<Option<()>> {
		// Authorize the node permission, and get the other process permissions that the caller holds.
		let permission = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		let requested =
			tg::authorization::permission::Set::Process(Self::process_read_permissions(session));
		let resource = id.clone();
		let output = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.optional(requested),
			)
			.await?;
		if !output.permissions.contains(permission) {
			return Ok(None);
		}
		let permissions = output.permissions;

		// Touch the process.
		let Some(_) = self
			.touch_authorized_processes(
				session,
				std::slice::from_ref(id),
				std::slice::from_ref(&permissions),
			)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to touch the process"))?
			.pop()
			.unwrap()
		else {
			return Ok(None);
		};

		Ok(Some(()))
	}

	async fn try_touch_process_regions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		regions: &[String],
	) -> tg::Result<Option<()>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_touch_process_region(session, id, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_touch_process_region(
		&self,
		session: &Session,
		id: &tg::process::Id,
		region: &str,
	) -> tg::Result<Option<()>> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, %id, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::process::touch::Arg {
			location: Some(location.clone().into()),
		};
		let Some(()) = client.try_touch_process(id, arg).await.map_err(
			|error| tg::error!(!error, region = %region, %id, "failed to touch the process"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(()))
	}

	async fn try_touch_process_remotes(
		&self,
		session: &Session,
		id: &tg::process::Id,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<()>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_touch_process_remote(session, id, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_touch_process_remote(
		&self,
		session: &Session,
		id: &tg::process::Id,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<Option<()>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, %id, "failed to get the remote client"),
			)?;

		let arg = tg::process::touch::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
		};
		let Some(()) = client.try_touch_process(id, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, %id, "failed to touch the process"),
		)?
		else {
			return Ok(None);
		};
		Ok(Some(()))
	}

	/// Touch processes with the permissions that the caller has already proved for each, refreshing each process's touch time and the usage row of the session's usage account. This does no authorization.
	pub async fn touch_authorized_processes(
		&self,
		session: &Session,
		ids: &[tg::process::Id],
		permissions: &[tg::authorization::permission::Set],
	) -> tg::Result<Vec<Option<tangram_index::process::Process>>> {
		let touched_at = session.server.clock.unix_timestamp();
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let processes = session
			.server
			.index
			.touch_processes_with_account(
				ids,
				account.as_ref(),
				Some(permissions),
				touched_at,
				session.server.config.process.time_to_touch,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the processes"))?;
		Ok(processes)
	}

	/// Touch processes with the permissions that the caller has already proved for each, as `touch_authorized_processes` does, and get each process's data. This does no authorization.
	pub async fn touch_authorized_processes_with_data(
		&self,
		session: &Session,
		ids: &[tg::process::Id],
		permissions: &[tg::authorization::permission::Set],
	) -> tg::Result<Vec<Option<(tangram_index::process::Process, Option<tg::process::Data>)>>> {
		let touched_at = session.server.clock.unix_timestamp();
		let account = session
			.server
			.components
			.usage
			.usage_account(session, &session.context.principal)
			.await?;
		let processes = session
			.server
			.index
			.touch_processes_with_data_with_account(
				ids,
				account.as_ref(),
				Some(permissions),
				touched_at,
				session.server.config.process.time_to_touch,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to touch the processes"))?;
		Ok(processes)
	}

	pub(crate) async fn try_touch_process_request(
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

		// Parse the process id.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the process id"))?;

		// Get the arg.
		let arg = request
			.json_or_default()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the request body"))?;

		// Touch the process.
		let Some(()) = self
			.try_touch_process(session, &id, arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to touch the process"))?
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
