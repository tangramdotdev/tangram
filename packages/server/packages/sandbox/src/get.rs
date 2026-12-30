use {
	crate::Component,
	futures::{
		FutureExt as _, StreamExt as _,
		stream::{BoxStream, FuturesUnordered},
	},
	tangram_client::prelude::*,
	tangram_http::{
		body::Boxed as BoxBody, request::Ext as _, response::Ext as _, response::builder::Ext as _,
	},
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		location::{await_first_found_of_local_regions_remotes_futures, combine_results},
	},
};

struct TryGetSandboxRemotesArg<'a> {
	cached: bool,
	id: &'a tg::sandbox::Id,
	remotes: &'a [tangram_server_core::location::Remote],
	time_to_live: tg::response::TimeToLive,
}

struct TryGetSandboxRemoteArg<'a> {
	cached: bool,
	id: &'a tg::sandbox::Id,
	remote: &'a tangram_server_core::location::Remote,
	time_to_live: tg::response::TimeToLive,
}

impl Component {
	pub(crate) async fn try_get_sandbox(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: tg::sandbox::get::Arg,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let runner = self.try_get_sandbox_runner(session, id, &arg).boxed().await;
		if let Ok(Some(output)) = &runner
			&& !output.data.status.is_destroyed()
		{
			return runner;
		}
		let mut arg = arg;
		if let Ok(Some(output)) = &runner {
			arg.location = output.location.clone().map(Into::into);
		}

		let locations = session
			.locations(arg.location.as_ref())
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Read the sandbox and authorize it without a search, and then with a search, with one request ID, so that the sandbox's holder answers both reads once.
		let request_id = tangram_server_core::control::id();
		let mut node = None;
		let local = async {
			if !current {
				return Ok(None);
			}
			node = self
				.try_get_sandbox_local_inner(session, id, request_id.clone(), false)
				.boxed()
				.await?;
			self.try_get_sandbox_local(session, id, request_id.clone(), node.clone(), false)
				.await
		}
		.await;
		let local = match local {
			Ok(Some(output)) => {
				let output = Self::select_sandbox_get_output(output, runner);
				return Ok(Some(output));
			},
			Ok(None) => Ok(()),
			Err(error) => Err(error),
		};

		// Search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_get_sandbox_local(session, id, request_id, node, true)
				.await
		};
		let regions_future = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			self.try_get_sandbox_regions(session, id, &local.regions)
				.await
				.map_err(
					|error| tg::error!(!error, %id, "failed to get the sandbox from another region"),
				)
		};
		let remotes_future = async {
			let remotes_arg = TryGetSandboxRemotesArg {
				cached: arg.cached,
				id,
				remotes: &locations.remotes,
				time_to_live: arg.time_to_live,
			};
			self.try_get_sandbox_remotes(session, remotes_arg)
				.await
				.map_err(|error| tg::error!(!error, %id, "failed to get the sandbox from a remote"))
		};
		let output = await_first_found_of_local_regions_remotes_futures(
			local_future,
			regions_future,
			remotes_future,
		)
		.boxed()
		.await;
		let output = match output {
			Ok(Some(output)) => output,
			output => return combine_results(runner, output),
		};
		let output = Self::select_sandbox_get_output(output, runner);

		Ok(Some(output))
	}

	/// Select the output of the runner that holds the sandbox unless the other output is stopped or destroyed.
	fn select_sandbox_get_output(
		output: tg::sandbox::get::Output,
		runner: tg::Result<Option<tg::sandbox::get::Output>>,
	) -> tg::sandbox::get::Output {
		if output.data.status.is_stopped_or_destroyed() {
			return output;
		}
		runner.ok().flatten().unwrap_or(output)
	}

	async fn try_get_sandbox_runner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		arg: &tg::sandbox::get::Arg,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let Some(runner) = self
			.try_get_sandbox_boot_runner(session, id, arg.location.as_ref())
			.await?
		else {
			return Ok(None);
		};
		if !self
			.authorize_sandbox_runner(
				session,
				id,
				tg::authorization::permission::sandbox::Permission::Node,
			)
			.await?
		{
			return Ok(None);
		}
		let Some(output) = session
			.server
			.components
			.runner
			.state()
			.sandboxes()
			.get(runner.index)
			.map(|sandbox| sandbox.data())
		else {
			return Ok(None);
		};

		Ok(Some(output))
	}

	pub(crate) async fn try_get_sandbox_local(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		request_id: String,
		node: Option<tg::sandbox::get::Output>,
		exhaustive: bool,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let permission = tg::authorization::Permission::Sandbox(
			tg::authorization::permission::sandbox::Permission::Node,
		);
		let resource = id.clone();
		let permissions = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.required(permission)
					.search(exhaustive)
					.resolve_syncs(exhaustive),
			)
			.boxed()
			.await?;
		if !permissions.permissions.contains(permission) {
			return Ok(None);
		}
		let output = match node {
			Some(node) => Some(node),
			None => {
				self.try_get_sandbox_local_inner(session, id, request_id, exhaustive)
					.boxed()
					.await?
			},
		};
		let Some(output) = output else {
			return Ok(None);
		};

		Ok(Some(output))
	}

	pub(crate) async fn try_get_sandbox_local_inner(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		request_id: String,
		exhaustive: bool,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		// Subscribe before reading to avoid missing a status change between the read and subscription.
		let mut wakeups = self
			.create_sandbox_status_wakeup_stream(session, id, None, None)
			.await?;

		// Get the sandbox from its holder or the index. A destroyed sandbox requires the index.
		let deadline = session.server.control_read_deadline();
		let arg =
			Self::get_sandbox_holder_arg(session, deadline, request_id, exhaustive, &mut wakeups);
		let index_required = |reply: &tg::sandbox::control::ClientResponseOutput| {
			matches!(
				reply,
				tg::sandbox::control::ClientResponseOutput::Get(output)
					if output.data.data.status.is_destroyed()
			)
		};
		let output = self
			.request_sandbox_holder(session, id, arg, index_required)
			.boxed()
			.await?
			.ok_or_else(|| tg::error!("the sandbox status wakeup stream ended"))?;
		let control = output
			.reply
			.and_then(Result::ok)
			.and_then(|reply| Self::try_get_sandbox_from_holder_reply(session, reply));

		let output = match (control, output.indexed) {
			(None, None) => return Ok(None),
			(None, Some(indexed)) => {
				let Some(data) = indexed.data else {
					return Ok(None);
				};
				data
			},
			(Some(data), None) => data,
			(Some(data), Some(indexed)) => indexed
				.data
				.filter(|data| data.data.status.is_destroyed())
				.unwrap_or(data),
		};

		Ok(Some(output))
	}

	/// Create the arg for a get request to the holder of a sandbox's boot, which the index answers when the holder does not.
	pub(super) fn get_sandbox_holder_arg<'a>(
		session: &Session,
		deadline: tokio::time::Instant,
		id: String,
		exhaustive: bool,
		wakeups: &'a mut BoxStream<'static, ()>,
	) -> crate::holder::Arg<'a> {
		let request = tg::sandbox::control::ServerRequestArg::Get(
			tg::sandbox::control::GetServerRequestArg {},
		);
		let retry = session.server.config.control.get_retry.clone().into();
		let timeout = session.server.config.control.read_timeout;
		let options = tangram_server_core::control::Options { retry, timeout };
		crate::holder::Arg {
			checkpoint: Some("sandbox.get"),
			deadline,
			exhaustive,
			id,
			mode: tangram_server_core::holder::Mode::Read,
			options,
			request,
			wakeups,
		}
	}

	/// Get the sandbox from its holder's reply to a get request.
	pub(super) fn try_get_sandbox_from_holder_reply(
		session: &Session,
		reply: tg::sandbox::control::ClientResponseOutput,
	) -> Option<tg::sandbox::get::Output> {
		let mut output = reply.try_unwrap_get().ok()?.data;
		output.location = Some(tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		}));
		Some(output)
	}

	pub async fn get_sandbox_from_index(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<tangram_index::sandbox::Sandbox> {
		self.try_get_sandbox_from_index(session, id)
			.await?
			.ok_or_else(|| tg::error!(%id, "failed to find the sandbox in the index"))
	}

	/// Read a sandbox from the index, awaiting indexing on a miss only if the read is exhaustive.
	pub(crate) async fn try_get_sandbox_from_index_with_exhaustive(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		exhaustive: bool,
	) -> tg::Result<Option<tangram_index::sandbox::Sandbox>> {
		if exhaustive {
			self.try_get_sandbox_from_index(session, id).await
		} else {
			session.server.index.try_get_sandbox(id).await
		}
	}

	pub async fn try_get_sandbox_from_index(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
	) -> tg::Result<Option<tangram_index::sandbox::Sandbox>> {
		if let Some(sandbox) = session.server.index.try_get_sandbox(id).await? {
			return Ok(Some(sandbox));
		}

		// Await the index writes, which alone produce a sandbox's record.
		session.wait_for_index_writes().await?;

		session.server.index.try_get_sandbox(id).await
	}

	async fn try_get_sandbox_regions(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		regions: &[String],
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let mut futures = regions
			.iter()
			.map(|region| self.try_get_sandbox_region(session, id, region))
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

	async fn try_get_sandbox_region(
		&self,
		session: &Session,
		id: &tg::sandbox::Id,
		region: &str,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let client = session.get_region_session(region).await.map_err(
			|error| tg::error!(!error, region = %region, "failed to get the region client"),
		)?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let arg = tg::sandbox::get::Arg {
			location: Some(location.clone().into()),
			..tg::sandbox::get::Arg::default()
		};
		let Some(mut output) = client.try_get_sandbox(id, arg).await.map_err(
			|error| tg::error!(!error, %id, region = %region, "failed to get the sandbox"),
		)?
		else {
			return Ok(None);
		};
		output.location = Some(location.clone());
		Ok(Some(output))
	}

	async fn try_get_sandbox_remotes(
		&self,
		session: &Session,
		arg: TryGetSandboxRemotesArg<'_>,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let TryGetSandboxRemotesArg {
			cached,
			id,
			remotes,
			time_to_live,
		} = arg;
		let mut futures = remotes
			.iter()
			.map(|remote| {
				let arg = TryGetSandboxRemoteArg {
					cached,
					id,
					remote,
					time_to_live,
				};
				self.try_get_sandbox_remote(session, arg)
			})
			.collect::<FuturesUnordered<_>>();
		let mut result = Ok(None);
		while let Some(next) = futures.next().await {
			match next {
				Ok(Some(output)) => {
					result = Ok(Some(output));
					break;
				},
				Ok(None) => (),
				Err(source) => result = Err(source),
			}
		}
		let Some(output) = result? else {
			return Ok(None);
		};
		Ok(Some(output))
	}

	async fn try_get_sandbox_remote(
		&self,
		session: &Session,
		arg: TryGetSandboxRemoteArg<'_>,
	) -> tg::Result<Option<tg::sandbox::get::Output>> {
		let TryGetSandboxRemoteArg {
			cached,
			id,
			remote,
			time_to_live,
		} = arg;

		let arg = tg::sandbox::get::Arg {
			cached: false,
			location: Some(tg::location::Arg(vec![
				tg::location::arg::Component::Local(tg::location::arg::LocalComponent {
					regions: remote.regions.clone(),
				}),
			])),
			time_to_live: tg::response::TimeToLive::default(),
		};
		let request = tangram_server_response_core::Request::SandboxGet(
			tangram_server_response_core::SandboxGetRequest {
				arg: arg.clone(),
				id: id.clone(),
			},
		);
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the remote client"),
			)?;

		// Get a cached response.
		if let Some(tangram_server_response_core::Response::SandboxGet(response)) = session
			.server
			.components
			.response
			.try_get_response(
				session,
				tg::Location::with_remote(&remote.name),
				&request,
				time_to_live,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the response"))?
			&& let Some(mut output) = response.output
		{
			Self::set_remote_sandbox_location(&mut output, remote);

			return Ok(Some(output));
		}
		if cached {
			return Ok(None);
		}

		// Get the sandbox from the remote.
		let mut output = client.try_get_sandbox(id, arg).await.map_err(
			|error| tg::error!(!error, %id, remote = %remote.name, "failed to get the sandbox"),
		)?;
		if output
			.as_ref()
			.is_some_and(|output| output.data.status.is_destroyed())
		{
			let response = tangram_server_response_core::Response::SandboxGet(
				tangram_server_response_core::SandboxGetResponse {
					output: output.clone(),
				},
			);
			session
				.server
				.components
				.response
				.put_response(
					session,
					tg::Location::with_remote(&remote.name),
					&request,
					&response,
				)
				.await
				.map_err(|error| tg::error!(!error, "failed to put the response"))?;
		}
		if let Some(output) = &mut output {
			Self::set_remote_sandbox_location(output, remote);
		}

		Ok(output)
	}

	fn set_remote_sandbox_location(
		output: &mut tg::sandbox::get::Output,
		remote: &tangram_server_core::location::Remote,
	) {
		let region = match output.location.as_ref() {
			Some(tg::Location::Local(local)) => local.region.clone(),
			_ => None,
		};
		let location = tg::Location::Remote(tg::location::Remote {
			name: remote.name.clone(),
			region,
		});
		output.location = Some(location.clone());
	}

	pub(crate) async fn try_get_sandbox_request(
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

		// Parse the sandbox id.
		let id = id
			.parse()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the sandbox id"))?;

		// Get the arg.
		let (arg, _) = request
			.arg::<tg::sandbox::get::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();

		// Get the sandbox.
		let Some(output) = self.try_get_sandbox(session, &id, arg).boxed().await? else {
			return Ok(http::Response::builder()
				.status(http::StatusCode::NOT_FOUND)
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
