use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, stream::FuturesUnordered},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_server_core::{Session, location::await_first_found_of_local_regions_remotes_futures},
};

impl Component {
	pub async fn try_get_process_availability(
		&self,
		session: &Session,
		id: &tg::process::Id,
		arg: tg::process::availability::Arg,
	) -> tg::Result<Option<tg::process::Availability>> {
		tangram_server_core::checkpoint!(session.server, "process.availability", id = %id).await;
		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the storage and authorize it without a search.
		let node = if current {
			self.try_get_process_storage_local(&session.server, id)
				.await
		} else {
			Ok(None)
		};
		let local = match &node {
			Ok(Some(node)) => self
				.try_get_process_availability_local(session, id, Some(*node), false)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the process's availability")),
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
			self.try_get_process_availability_local(session, id, node?, true)
				.await
				.map_err(|error| tg::error!(!error, "failed to get the process's availability"))
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_process_availability_regions(session, id, &local.regions)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						"failed to get the process's availability from another region"
					)
				})
		};
		let remotes_future = async {
			self.try_get_process_availability_remotes(session, id, &locations.remotes)
				.await
				.map_err(|error| {
					tg::error!(
						!error,
						"failed to get the process's availability from a remote"
					)
				})
		};
		let availability = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await?;

		Ok(availability)
	}

	pub(crate) async fn try_get_process_availability_local(
		&self,
		session: &Session,
		id: &tg::process::Id,
		node: Option<tg::process::storage::Set>,
		exhaustive: bool,
	) -> tg::Result<Option<tg::process::Availability>> {
		let mut storage = match node {
			Some(node) => Some(node),
			None => {
				self.try_get_process_storage_local(&session.server, id)
					.await?
			},
		};

		// Read the index again once it has a new process.
		if storage.is_none() && exhaustive && self.wait_for_new_process(session, id).await? {
			storage = self
				.try_get_process_storage_local(&session.server, id)
				.await?;
		}

		let Some(storage) = storage else {
			return Ok(None);
		};
		self.compute_process_availability(session, id, storage, exhaustive)
			.await
	}

	pub(crate) async fn try_get_process_availability_local_with_permissions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		permissions: tg::authorization::permission::Set,
	) -> tg::Result<Option<tg::process::Availability>> {
		let Some(storage) = self
			.try_get_process_storage_local(&session.server, id)
			.await?
		else {
			return Ok(None);
		};
		Ok(Self::compute_process_availability_with_permissions(
			storage,
			permissions,
		))
	}

	pub(crate) async fn compute_process_availability(
		&self,
		session: &Session,
		id: &tg::process::Id,
		storage: tg::process::storage::Set,
		exhaustive: bool,
	) -> tg::Result<Option<tg::process::Availability>> {
		let resource = id.clone();
		let requested =
			tg::authorization::permission::Set::Process(Self::process_read_permissions(session));
		let authorization = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(requested)
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.await?;

		// Leave partial permissions for the search to widen.
		if !exhaustive
			&& authorization.outcome != tangram_server_core::authorization::Outcome::Satisfied
		{
			return Ok(None);
		}

		let permissions = authorization.permissions;
		Ok(Self::compute_process_availability_with_permissions(
			storage,
			permissions,
		))
	}

	pub(crate) fn compute_process_availability_with_permissions(
		storage: tg::process::storage::Set,
		permissions: tg::authorization::permission::Set,
	) -> Option<tg::process::Availability> {
		if !storage.contains(tg::process::storage::Set::NODE) {
			return None;
		}

		// Require the node or the subtree permission, because a permission on a field that has no objects is proven for everyone.
		let node = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Node,
		);
		let subtree = tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::Subtree,
		);
		if !permissions.contains(node) && !permissions.contains(subtree) {
			return None;
		}

		let mut output = tg::process::Availability::default();

		if permissions.contains(subtree) {
			output.subtree = storage.contains(tg::process::storage::Set::SUBTREE);
		}

		if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::SubtreeCommandObjects,
		)) {
			output.node_command_objects =
				storage.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS);
			output.subtree_command_objects =
				storage.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS);
		} else if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeCommandObjects,
		)) {
			output.node_command_objects =
				storage.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS);
		}

		if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::SubtreeErrorObjects,
		)) {
			output.node_error_objects =
				storage.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS);
			output.subtree_error_objects =
				storage.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS);
		} else if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeErrorObjects,
		)) {
			output.node_error_objects =
				storage.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS);
		}

		if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::SubtreeLogObjects,
		)) {
			output.node_log_objects = storage.contains(tg::process::storage::Set::NODE_LOG_OBJECTS);
			output.subtree_log_objects =
				storage.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS);
		} else if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeLogObjects,
		)) {
			output.node_log_objects = storage.contains(tg::process::storage::Set::NODE_LOG_OBJECTS);
		}

		if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::SubtreeOutputObjects,
		)) {
			output.node_output_objects =
				storage.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS);
			output.subtree_output_objects =
				storage.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS);
		} else if permissions.contains(tg::authorization::Permission::Process(
			tg::authorization::permission::process::Permission::NodeOutputObjects,
		)) {
			output.node_output_objects =
				storage.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS);
		}

		Some(output)
	}

	async fn try_get_process_availability_regions(
		&self,
		session: &Session,
		id: &tg::process::Id,
		regions: &[String],
	) -> tg::Result<Option<tg::process::Availability>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_process_availability_region(session, id, region))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(availability)) => {
					result = Ok(Some(availability));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		result
	}

	async fn try_get_process_availability_region(
		&self,
		session: &Session,
		id: &tg::process::Id,
		region: &str,
	) -> tg::Result<Option<tg::process::Availability>> {
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(
				|error| tg::error!(!error, region = %region, "failed to get the region client"),
			)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::process::availability::Arg {
			location: Some(location.clone().into()),
		};
		client.try_get_process_availability(id, arg).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the process's availability"),
		)
	}

	async fn try_get_process_availability_remotes(
		&self,
		session: &Session,
		id: &tg::process::Id,
		remotes: &[tangram_server_core::location::Remote],
	) -> tg::Result<Option<tg::process::Availability>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_get_process_availability_remote(session, id, remote))
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(availability)) => {
					result = Ok(Some(availability));
					break;
				},
				Ok(None) => (),
				Err(source) => {
					result = Err(source);
				},
			}
		}
		result
	}

	async fn try_get_process_availability_remote(
		&self,
		session: &Session,
		id: &tg::process::Id,
		remote: &tangram_server_core::location::Remote,
	) -> tg::Result<Option<tg::process::Availability>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session_for_process(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let arg = tg::process::availability::Arg {
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
		};
		client.try_get_process_availability(id, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the process's availability"),
		)
	}

	pub(crate) async fn try_get_process_availability_request(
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
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the process's availability.
		let Some(output) = self.try_get_process_availability(session, &id, arg).await? else {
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
