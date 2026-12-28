use {
	crate::Component,
	bytes::Bytes,
	futures::{
		FutureExt as _, StreamExt as _, future,
		stream::{FuturesOrdered, FuturesUnordered, TryStreamExt as _},
	},
	num::ToPrimitive as _,
	std::{
		collections::BTreeSet,
		io::{Read as _, Seek as _},
		sync::Mutex,
	},
	tangram_archive::Archive as _,
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::{
		Server, Session, authorization::cache,
		location::await_first_found_of_local_regions_remotes_futures, verify,
	},
	tokio::io::{AsyncReadExt as _, AsyncSeekExt as _},
};

const NODE: tg::authorization::Permission =
	tg::authorization::Permission::Object(tg::authorization::permission::object::Permission::Node);

const SUBTREE: tg::authorization::Permission = tg::authorization::Permission::Object(
	tg::authorization::permission::object::Permission::Subtree,
);

#[derive(deser::Serialize)]
struct JsonOutput {
	#[deser(skip_serializing_if = Option::is_none)]
	availability: Option<tg::object::Availability>,
	data: tg::object::Data,
	#[deser(skip_serializing_if = Option::is_none)]
	metadata: Option<tg::object::Metadata>,
	permissions: tg::authorization::permission::object::Set,
}

impl Component {
	pub async fn try_get_object(
		&self,
		session: &Session,
		id: &tg::object::Id,
		mut arg: tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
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

		// Read the object and verify its permissions without a search.
		let mut verification = verify::Output::with_permissions(empty_permissions());
		let mut node = None;
		let local = async {
			if !current {
				return Ok(None);
			}
			node = self
				.try_get_object_local_with_server(&session.server, id, false)
				.await?;
			verification = Self::verify_object_get(session, id, &arg, false).await?;
			if verification.permissions.contains(NODE)
				&& let Some(output) = node.take()
			{
				let output = self
					.create_object_get_output(session, id, &arg, verification.clone(), output)
					.await?;
				return Ok(Some(output));
			}
			Ok(None)
		}
		.boxed()
		.await;
		if matches!(local, Ok(Some(_))) {
			return local;
		}

		// Search locally for the missing permission or bytes while trying the regions and then the remotes, sharing the permissions proven so far.
		let verification = Mutex::new(verification);
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_get_object_local_with_verification(session, id, &arg, node, &verification)
				.await
		};
		let create_output = async |output| {
			let verification = verification.lock().unwrap().clone();
			self.create_remote_object_get_output(session, id, verification, output)
				.await
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			let Some(output) = self
				.try_get_object_regions(session, id, &local.regions, &arg)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the object from another region"),
				)?
			else {
				return Ok(None);
			};
			let output = create_output(output).await?;
			Ok(Some(output))
		};
		let remotes_future = async {
			let Some(output) = self
				.try_get_object_remotes(session, id, &locations.remotes, &arg)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the object from a remote"),
				)?
			else {
				return Ok(None);
			};
			let output = create_output(output).await?;
			Ok(Some(output))
		};
		let output = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await?;

		Ok(output)
	}

	pub async fn try_get_object_local(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let verification = verify::Output::with_permissions(empty_permissions());
		let verification = Mutex::new(verification);
		self.try_get_object_local_with_verification(session, id, arg, None, &verification)
			.await
	}

	/// Get the object locally, searching only for a permission or bytes that the caller does not already have.
	async fn try_get_object_local_with_verification(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: &tg::object::get::Arg,
		node: Option<tg::object::get::Output>,
		verification: &Mutex<verify::Output>,
	) -> tg::Result<Option<tg::object::get::Output>> {
		// Search for the permission if it is not proven.
		let proven = verification.lock().unwrap().permissions.contains(NODE);
		if !proven {
			let mut output = Self::verify_object_get(session, id, arg, true).await?;
			let mut verification = verification.lock().unwrap();
			output.conditions.append(&mut verification.conditions);
			*verification = output;
			if !verification.permissions.contains(NODE) {
				return Ok(None);
			}
		}

		// Read the object if it was not provided.
		let mut output = match node {
			Some(node) => Some(node),
			None => {
				self.try_get_object_local_with_server(&session.server, id, false)
					.await?
			},
		};

		// Wait for the bytes to arrive through a sync, then read the object again.
		if output.is_none() {
			let storage = tg::storage::Set::Object(tg::object::storage::Set::NODE);
			let arg = verify::Arg::new(id.clone())
				.required(empty_permissions())
				.storage(storage)
				.ancestors(arg.ancestors.clone());
			let outcome = session.verify(arg).boxed().await?.outcome;
			if outcome != tangram_server_core::authorization::Outcome::Satisfied {
				return Ok(None);
			}
			output = self
				.try_get_object_local_with_server(&session.server, id, false)
				.await?;
		}

		// Create the output.
		let Some(output) = output else {
			return Ok(None);
		};
		let verification = verification.lock().unwrap().clone();
		let output = self
			.create_object_get_output(session, id, arg, verification, output)
			.await?;

		Ok(Some(output))
	}

	async fn verify_object_get(
		session: &Session,
		id: &tg::object::Id,
		arg: &tg::object::get::Arg,
		exhaustive: bool,
	) -> tg::Result<verify::Output> {
		let arg = verify::Arg::object_read(id.clone())
			.ancestors(arg.ancestors.clone())
			.search(exhaustive)
			.resolve_syncs(exhaustive);
		let output = session.verify(arg).boxed().await?;

		Ok(output)
	}

	async fn create_object_get_output(
		&self,
		session: &Session,
		id: &tg::object::Id,
		arg: &tg::object::get::Arg,
		verification: verify::Output,
		mut output: tg::object::get::Output,
	) -> tg::Result<tg::object::get::Output> {
		let permissions = verification.permissions;
		let tg::authorization::permission::Set::Object(set) = permissions else {
			unreachable!()
		};
		output.permissions = set;
		if arg.metadata {
			output.metadata = session
				.server
				.index
				.try_get_object(id)
				.await
				.ok()
				.flatten()
				.map(|object| object.metadata);
		}
		Self::cache_object_child_permissions(session, id, &verification, &output.bytes).await?;
		if let Some(metadata) = output.metadata {
			output.metadata = tangram_server_object_common::mask_object_metadata_with_permissions(
				metadata,
				permissions,
			);
		}
		if arg.availability
			&& let Some(storage) = self
				.try_get_object_storage_local(&session.server, id)
				.await?
		{
			output.availability =
				Self::compute_object_availability_with_permissions(storage, permissions);
		}
		Ok(output)
	}

	/// Combine the permissions proven locally with the permissions from a region or remote, then cache and store the object.
	pub(crate) async fn create_remote_object_get_output(
		&self,
		session: &Session,
		id: &tg::object::Id,
		mut verification: verify::Output,
		mut output: tg::object::get::Output,
	) -> tg::Result<tg::object::get::Output> {
		// Cache the permissions from the region or remote.
		if session.server.config.verification.permissions.unnamed {
			let permissions = output
				.permissions
				.iter()
				.map(tg::authorization::Permission::Object);
			session
				.cache_permissions(cache::Arg::new(id.clone(), permissions))
				.await;
		}

		// Combine the permissions.
		verification
			.permissions
			.insert(tg::authorization::permission::Set::Object(
				output.permissions,
			));
		let tg::authorization::permission::Set::Object(set) = verification.permissions else {
			unreachable!()
		};
		output.permissions = set;

		// Cache the children's permissions before storing the object, whose own permission depends on them.
		Self::cache_object_child_permissions(session, id, &verification, &output.bytes).await?;
		self.spawn_remote_object_put_task(session, id, &output);

		Ok(output)
	}

	async fn cache_object_child_permissions(
		session: &Session,
		id: &tg::object::Id,
		verification: &verify::Output,
		bytes: &Bytes,
	) -> tg::Result<()> {
		if !session.server.config.verification.permissions.unnamed {
			return Ok(());
		}
		let subtree = verification.permissions.contains(SUBTREE);
		if !subtree && verification.conditions.is_empty() {
			return Ok(());
		}

		// Read the child relationships from the object bytes without consulting the index.
		let data = tg::object::Data::deserialize(id.kind(), bytes.clone())
			.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
		let mut children = BTreeSet::new();
		data.children(&mut children);
		let descendants = verification.descendant_permissions(id);
		session
			.handoff_object_children(id, &children, &descendants)
			.await;

		// The virtual store reads artifacts as the process's sandbox, including while a sync is still proving the subtree.
		if let tg::Principal::Process(process) = &session.context.principal
			&& children.iter().any(tg::object::Id::is_artifact)
			&& let Some(process) = session
				.server
				.components
				.authentication
				.try_get_authenticated_process(session, process)
				.await?
		{
			let mut sandbox = session.clone();
			sandbox.context.principal = tg::Principal::Sandbox(process.sandbox);
			children.retain(tg::object::Id::is_artifact);
			sandbox
				.handoff_object_children(id, &children, &descendants)
				.await;
		}

		Ok(())
	}

	pub async fn try_get_object_batch_local(
		&self,
		session: &Session,
		objects: &[tg::node::Arg<tg::object::Id>],
		permissions: &[tg::authorization::permission::Set],
		metadata: bool,
	) -> tg::Result<Vec<Option<tg::object::get::Output>>> {
		// Get the objects.
		let ids = objects
			.iter()
			.map(|object| object.node.clone())
			.collect::<Vec<_>>();
		let outputs = self
			.try_get_object_batch_local_with_server(&session.server, &ids, metadata)
			.await?;

		// Mask the outputs.
		let node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let outputs = std::iter::zip(std::iter::zip(objects, outputs), permissions)
			.map(|((object, output), permissions)| {
				let mut output = output?;
				if !permissions.contains(node) {
					tracing::trace!(
						id = %object.node,
						principal = ?session.context.principal,
						"authorization denied"
					);

					return None;
				}
				let tg::authorization::permission::Set::Object(set) = *permissions else {
					unreachable!()
				};
				output.permissions = set;
				if let Some(metadata) = output.metadata.take() {
					output.metadata =
						tangram_server_object_common::mask_object_metadata_with_permissions(
							metadata,
							*permissions,
						);
				}

				Some(output)
			})
			.collect();

		Ok(outputs)
	}

	pub async fn try_get_object_regions(
		&self,
		session: &Session,
		id: &tg::object::Id,
		regions: &[String],
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_object_region(session, id, region, arg))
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

		result
	}

	async fn try_get_object_region(
		&self,
		session: &Session,
		id: &tg::object::Id,
		region: &str,
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let Some(output) = self
			.try_get_object_location(session, id, location, arg)
			.await
			.map_err(
				|error| tg::error!(!error, %id, region = %region, "failed to get the object"),
			)?
		else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	pub async fn try_get_object_remotes(
		&self,
		session: &Session,
		id: &tg::object::Id,
		remotes: &[tangram_server_core::location::Remote],
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let mut futures = remotes
			.iter()
			.map(|remote| self.try_get_object_remote(session, id, remote, arg))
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

		result
	}

	async fn try_get_object_remote(
		&self,
		session: &Session,
		id: &tg::object::Id,
		remote: &tangram_server_core::location::Remote,
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region: None,
		});
		let Some(output) = self
			.try_get_object_location(session, id, location, arg)
			.await
			.map_err(|error| {
				tg::error!(
					!error,
					%id,
					remote = %remote.name,
					"failed to get the object"
				)
			})?
		else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_get_object_location(
		&self,
		session: &Session,
		id: &tg::object::Id,
		location: tg::Location,
		arg: &tg::object::get::Arg,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let ancestors = Self::forward_object_ancestors(session, id, &arg.ancestors);
		let key = crate::TaskKey {
			ancestors,
			availability: arg.availability,
			id: id.clone(),
			location,
			metadata: arg.metadata,
			principal: session.context.principal.clone(),
		};
		self.try_get_object_from_location_task(session, key).await
	}

	async fn try_get_object_from_location_task(
		&self,
		session: &Session,
		key: crate::TaskKey,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let task = self.get_tasks.get_or_spawn_detached(key.clone(), {
			let component = self.clone();
			let session = session.clone();
			move |_stop| async move {
				component
					.try_get_object_from_location_task_inner(&session, key)
					.await
			}
		});
		task.wait()
			.await
			.map_err(|error| tg::error!(!error, "the get object task panicked"))?
	}

	async fn try_get_object_from_location_task_inner(
		&self,
		session: &Session,
		key: crate::TaskKey,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let crate::TaskKey {
			ancestors,
			availability,
			id,
			location,
			metadata,
			principal: _,
		} = key;
		let source = location.clone();

		let (mut output, trusted) = match location {
			tg::Location::Local(local) => {
				let region = local
					.region
					.as_ref()
					.ok_or_else(|| tg::error!("expected the region to be set"))?;
				let client = session
					.get_region_session_for_process(region)
					.await
					.map_err(
						|error| tg::error!(!error, region = %region, "failed to get the region client"),
					)?;
				let location = tg::Location::Local(tg::location::Local {
					region: Some(region.to_owned()),
				});
				let arg = tg::object::get::Arg {
					ancestors,
					availability,
					location: Some(location.into()),
					metadata,
				};
				let output = client.try_get_object(&id, arg).await.map_err(
					|error| tg::error!(!error, %id, region = %region, "failed to get the object"),
				)?;
				(output, false)
			},
			tg::Location::Remote(remote) => {
				let client = session
					.server
					.components
					.remote
					.get_remote_session_for_process(session, &remote.name)
					.await
					.map_err(|error| {
						tg::error!(
							!error,
							remote = %remote.name,
							"failed to get the remote client"
						)
					})?;
				let arg = tg::object::get::Arg {
					ancestors,
					availability,
					location: Some(remote.region.as_deref().map_or_else(
						|| tg::Location::Local(tg::location::Local::default()).into(),
						|region| {
							tg::Location::Local(tg::location::Local {
								region: Some(region.to_owned()),
							})
							.into()
						},
					)),
					metadata,
				};
				let trusted = client.trusted();
				let mut output = client.try_get_object(&id, arg.clone()).await.map_err(
					|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the object"),
				)?;

				// Try again if the remote's cached permission expired and was renewed.
				if output.is_none()
					&& session
						.try_renew_remote_object_permission(&client, &remote, &id)
						.await?
				{
					output = client.try_get_object(&id, arg).await.map_err(
						|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the object"),
					)?;
				}
				(output, trusted)
			},
		};
		if !trusted && let Some(output) = &output {
			let actual = tg::object::Id::new(id.kind(), &output.bytes);
			if id != actual {
				return Err(tg::error!(
					expected = %id,
					actual = %actual,
					"invalid object id"
				));
			}
		}
		// Ignore the permissions from an untrusted remote.
		if !source.is_local()
			&& !trusted
			&& let Some(output) = &mut output
		{
			output.permissions = tg::authorization::permission::object::Set::empty();
		}
		Ok(output)
	}

	fn spawn_remote_object_put_task(
		&self,
		session: &Session,
		id: &tg::object::Id,
		output: &tg::object::get::Output,
	) {
		self.remote_put_tasks
			.spawn(|_| {
				let component = self.clone();
				let session = session.clone();
				let id = id.clone();
				let bytes = output.bytes.clone();
				let metadata = output.metadata.clone();
				async move {
					let arg = tg::object::put::Arg {
						bytes,
						location: None,
						metadata,
						public: false,
					};
					let result = component.put_object_cached(&session, &id, arg).await;
					if let Err(error) = result {
						tracing::error!(error = %error.trace(), "failed to put the remote object");
					}
				}
			})
			.detach();
	}

	pub(crate) async fn try_get_object_request(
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

		// Get the object.
		let Some(output) = self.try_get_object(session, &id, arg).await? else {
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
			None | Some((mime::STAR, mime::STAR) | (mime::APPLICATION, mime::OCTET_STREAM)) => {
				let content_type = mime::APPLICATION_OCTET_STREAM;
				let chunks = output.serialize()?;
				let stream = futures::stream::iter(chunks.map(Ok::<_, tg::Error>));
				let body = BoxBody::with_data_stream(stream);
				(Some(content_type), body)
			},
			Some((mime::APPLICATION, mime::JSON)) => {
				let content_type = mime::APPLICATION_JSON;
				let data = tg::object::Data::deserialize(id.kind(), output.bytes)
					.map_err(|error| tg::error!(!error, "failed to deserialize the object"))?;
				let output = JsonOutput {
					availability: output.availability,
					data,
					metadata: output.metadata,
					permissions: output.permissions,
				};
				let body = BoxBody::with_json(&output)
					.map_err(|error| tg::error!(!error, "failed to serialize the object"))?;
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
	pub async fn try_get_object_local_with_server(
		&self,
		server: &Server,
		id: &tg::object::Id,
		metadata: bool,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let bytes_future = self.try_get_object_bytes_local(server, id);
		let metadata_future = async {
			if metadata {
				server
					.index
					.try_get_object(id)
					.await
					.ok()
					.flatten()
					.map(|object| object.metadata)
			} else {
				None
			}
		};
		let (bytes, metadata) = future::join(bytes_future, metadata_future).await;
		let bytes = bytes?;

		// If the bytes were not found, then return None.
		let Some(bytes) = bytes else {
			return Ok(None);
		};

		// Create the output.
		let output = tg::object::get::Output {
			availability: None,
			bytes,
			metadata,
			permissions: tg::authorization::permission::object::Set::empty(),
		};

		Ok(Some(output))
	}

	pub(crate) fn try_get_object_sync(
		server: &Server,
		id: &tg::object::Id,
		checkout_file: &mut Option<tangram_server_core::object::CheckoutFile>,
	) -> tg::Result<Option<tg::object::get::Output>> {
		let arg = tangram_server_core::cache::object::get::Arg {
			bytes: true,
			id: id.clone(),
			put: None,
		};
		let output = server.cache.try_get_object_sync(&arg)?;
		let object = output.object;
		let Some(object) = object else {
			return Ok(None);
		};
		let bytes = if let Some(bytes) = object.bytes {
			bytes.into_owned().into()
		} else if server.checkouts_enabled()
			&& let Some(checkout_pointer) = object.checkout_pointer
		{
			let Some(bytes) =
				Self::try_read_checkout_pointer_sync(server, &checkout_pointer, checkout_file)?
			else {
				return Ok(None);
			};
			bytes
		} else {
			return Ok(None);
		};
		let output = tg::object::get::Output {
			availability: None,
			bytes,
			metadata: None,
			permissions: tg::authorization::permission::object::Set::empty(),
		};
		Ok(Some(output))
	}

	pub async fn try_get_object_batch_local_with_server(
		&self,
		server: &Server,
		ids: &[tg::object::Id],
		metadata: bool,
	) -> tg::Result<Vec<Option<tg::object::get::Output>>> {
		let bytes_future = self.try_get_object_bytes_batch_local(server, ids);
		let metadata_future = async {
			if metadata {
				server.index.try_get_objects(ids).await.ok().map(|objects| {
					objects
						.into_iter()
						.map(|object| object.map(|object| object.metadata))
						.collect()
				})
			} else {
				None
			}
			.unwrap_or_else(|| vec![None; ids.len()])
		};

		// Fetch bytes and metadata concurrently.
		let (bytes, metadata) = future::join(bytes_future, metadata_future).await;
		let bytes = bytes?;

		// Create the outputs.
		let outputs = std::iter::zip(bytes, metadata)
			.map(|(bytes, metadata)| {
				bytes.map(|bytes| tg::object::get::Output {
					availability: None,
					bytes,
					metadata,
					permissions: tg::authorization::permission::object::Set::empty(),
				})
			})
			.collect();

		Ok(outputs)
	}

	async fn try_get_object_bytes_batch_local(
		&self,
		server: &Server,
		ids: &[tg::object::Id],
	) -> tg::Result<Vec<Option<Bytes>>> {
		let arg = tangram_server_core::cache::object::get::batch::Arg {
			bytes: true,
			ids: ids.to_owned(),
		};
		let output = server
			.cache
			.try_get_object_batch(arg)
			.await
			.map_err(|error| tg::error!(!error, "failed to get objects"))?;
		let output = ids
			.iter()
			.zip(output)
			.map(|(_id, output)| async move {
				let object = output.object;
				let Some(object) = object else {
					return Ok(None);
				};
				if let Some(bytes) = object.bytes {
					return Ok(Some(bytes.into_owned().into()));
				}
				if server.checkouts_enabled()
					&& let Some(checkout_pointer) = object.checkout_pointer
				{
					return self
						.try_read_checkout_pointer(server, &checkout_pointer)
						.await;
				}
				Ok(None)
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?;
		let output = ids
			.iter()
			.zip(output)
			.map(|(id, bytes)| async move {
				if bytes.is_some() {
					return Ok(bytes);
				}

				self.try_get_object_bytes_archive(server, id).await
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>()
			.await?;
		Ok(output)
	}

	async fn try_get_object_bytes_local(
		&self,
		server: &Server,
		id: &tg::object::Id,
	) -> tg::Result<Option<Bytes>> {
		let arg = tangram_server_core::cache::object::get::Arg {
			bytes: true,
			id: id.clone(),
			put: None,
		};
		let output = server
			.cache
			.try_get_object(arg)
			.await
			.map_err(|error| tg::error!(!error, %id, "failed to get the object"))?;
		if let Some(object) = output.object {
			if let Some(bytes) = object.bytes {
				return Ok(Some(bytes.into_owned().into()));
			}
			if server.checkouts_enabled()
				&& let Some(checkout_pointer) = object.checkout_pointer
				&& let Some(bytes) = self
					.try_read_checkout_pointer(server, &checkout_pointer)
					.await?
			{
				return Ok(Some(bytes));
			}
		}

		self.try_get_object_bytes_archive(server, id).await
	}

	async fn try_get_object_bytes_archive(
		&self,
		server: &Server,
		id: &tg::object::Id,
	) -> tg::Result<Option<Bytes>> {
		let Some(archive) = &server.archive else {
			return Ok(None);
		};
		let object =
			server.index.try_get_object(id).await.map_err(
				|error| tg::error!(!error, %id, "failed to get the object from the index"),
			)?;
		if object.is_none() {
			return Ok(None);
		}
		let arg = tangram_archive::object::get::Arg { id: id.clone() };
		let output = archive.try_get_object(arg).await.map_err(
			|error| tg::error!(!error, %id, "failed to get the object from the archive"),
		)?;
		let Some(object) = output.object else {
			return Ok(None);
		};

		// Put the object in the cache with its archived put, so that the cache row cannot replace a pending put of the object whose archive write would then skip it.
		Self::spawn_put_object_in_cache_task(server, id.clone(), object.bytes.clone(), object.put);

		Ok(Some(object.bytes))
	}

	fn spawn_put_object_in_cache_task(
		server: &Server,
		id: tg::object::Id,
		bytes: Bytes,
		put: [u8; 16],
	) {
		tokio::spawn({
			let server = server.clone();
			async move {
				let object = tangram_server_core::cache::object::put::Arg {
					bytes: Some(bytes),
					checkout_pointer: None,
					id: id.clone(),
					length: None,
					put,
				};
				let result = if let Some(cache) = &server.config.object.cache {
					let partition = rand::random_range(0..cache.partition_total);
					let arg = tangram_server_core::cache::object::cache::put::object::Arg {
						cache: uuid::Uuid::now_v7().into_bytes(),
						object,
						partition,
					};
					server.cache.put_object_cache_entry_with_object(arg).await
				} else {
					server.cache.put_object(object).await
				};
				if let Err(error) = result {
					tracing::error!(error = %error.trace(), %id, "failed to put an object in the cache after reading it from the archive");
				}
			}
		});
	}

	async fn try_read_checkout_pointer(
		&self,
		server: &Server,
		checkout_pointer: &tangram_cache::object::checkout::Pointer,
	) -> tg::Result<Option<Bytes>> {
		// Read the leaf from the file.
		let mut path = server
			.checkout_path()
			.join(checkout_pointer.artifact.to_string());
		if let Some(path_) = &checkout_pointer.path {
			path.push(path_);
		}
		let mut file = match tokio::fs::File::open(path).await {
			Ok(file) => file,
			Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
				return Ok(None);
			},
			Err(error) => {
				return Err(tg::error!(
					!error,
					"failed to open the entry in the checkouts directory"
				));
			},
		};

		// Seek.
		file.seek(std::io::SeekFrom::Start(checkout_pointer.position))
			.await
			.map_err(|error| tg::error!(!error, "failed to seek in the file"))?;

		// Read.
		let mut buffer = vec![0; 1 + checkout_pointer.length.to_usize().unwrap()];
		file.read_exact(&mut buffer[1..])
			.await
			.map_err(|error| tg::error!(!error, "failed to read the leaf from the file"))?;

		Ok(Some(buffer.into()))
	}

	fn try_read_checkout_pointer_sync(
		server: &Server,
		checkout_pointer: &tangram_cache::object::checkout::Pointer,
		checkout_file: &mut Option<tangram_server_core::object::CheckoutFile>,
	) -> tg::Result<Option<Bytes>> {
		// Replace the file if necessary.
		match checkout_file {
			Some(tangram_server_core::object::CheckoutFile { artifact, path, .. })
				if artifact == &checkout_pointer.artifact && path == &checkout_pointer.path => {},
			_ => {
				drop(checkout_file.take());
				let mut path = server
					.checkout_path()
					.join(checkout_pointer.artifact.to_string());
				if let Some(path_) = &checkout_pointer.path {
					path = path.join(path_);
				}
				let file_ = std::fs::File::open(&path).map_err(
					|error| tg::error!(!error, path = %path.display(), "failed to open the file"),
				)?;
				checkout_file.replace(tangram_server_core::object::CheckoutFile {
					artifact: checkout_pointer.artifact.clone(),
					file: file_,
					path: checkout_pointer.path.clone(),
				});
			},
		}

		// Seek.
		let file_handle = &mut checkout_file.as_mut().unwrap().file;
		file_handle
			.seek(std::io::SeekFrom::Start(checkout_pointer.position))
			.map_err(|error| tg::error!(!error, "failed to seek the checkout file"))?;

		// Read.
		let mut buffer = vec![0u8; 1 + checkout_pointer.length.to_usize().unwrap()];
		file_handle
			.read_exact(&mut buffer[1..])
			.map_err(|error| tg::error!(!error, "failed to read from the checkout file"))?;

		Ok(Some(buffer.into()))
	}
}

fn empty_permissions() -> tg::authorization::permission::Set {
	tg::authorization::permission::Set::Object(tg::authorization::permission::object::Set::empty())
}
