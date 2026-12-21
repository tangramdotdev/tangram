use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, future, stream, stream::BoxStream},
	std::{ops::ControlFlow, pin::pin},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_index::prelude::*,
	tangram_server_core::{Session, authorization::cache},
};

struct NamedNode {
	id: tg::Id,
	location: Option<tg::Location>,
	specifier: tg::Specifier,
	target: Option<tg::Either<tg::object::Id, tg::process::Id>>,
}

struct TryGetRemoteTagTargetArg {
	cached: bool,
	remote: tg::location::Remote,
	specifier: tg::Specifier,
	target: tg::Either<tg::object::Id, tg::process::Id>,
	time_to_live: tg::remote::cache::TimeToLive,
}

impl Component {
	pub(crate) async fn try_resolve_with_follow(
		&self,
		session: &Session,
		reference: &tg::Reference,
		arg: tg::resolve::Arg,
	) -> tg::Result<BoxStream<'static, tg::Result<tg::progress::Event<Option<tg::resolve::Output>>>>>
	{
		session.verify_request_with_network_access()?;
		let output = match reference.node() {
			tg::reference::Node::Id(id) => {
				self.try_resolve_with_follow_id(session, id, reference.options(), &arg)
					.await?
			},
			tg::reference::Node::Specifier(specifier) => {
				self.try_resolve_with_follow_specifier(
					session,
					specifier,
					reference.options(),
					&arg,
				)
				.await?
			},
			_ => unreachable!(),
		};
		let stream = stream::once(future::ok(tg::progress::Event::Output(output))).boxed();

		Ok(stream)
	}

	async fn try_resolve_with_follow_id(
		&self,
		session: &Session,
		id: &tg::Id,
		options: &tg::reference::Options,
		arg: &tg::resolve::Arg,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let output = self
			.try_resolve_with_selector(
				session,
				&tg::Selector::Id(id.clone()),
				options.location.as_ref(),
				arg.cached,
				arg.time_to_live,
			)
			.await?;
		let Some(output) = output else {
			return Ok(None);
		};
		let Some(location) = output.referent.options.location.clone() else {
			return Ok(None);
		};
		match &location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) => {
				return self
					.try_resolve_with_follow_region_id(session, id, options, region, arg)
					.await;
			},
			tg::Location::Remote(remote) => {
				return self
					.try_resolve_with_follow_remote_id(session, id, options, remote.clone(), arg)
					.await;
			},
			tg::Location::Local(tg::location::Local { region: None }) => (),
		}

		let mut index_output = session
			.server
			.components
			.node
			.try_get_nodes_from_index(session, std::slice::from_ref(id), &[])
			.await?;
		let specifier = index_output.specifiers.pop().unwrap();
		let Some(specifier) = specifier else {
			return Ok(None);
		};
		let target = if id.kind() == tg::id::Kind::Tag {
			let id = tg::tag::Id::try_from(id.clone())?;
			let Some(output) = session
				.server
				.components
				.tag
				.try_get_tag_local(session, &id)
				.await?
			else {
				return Ok(None);
			};
			Some(match output.data.target {
				tg::tag::data::Target::Object(id) => tg::Either::Left(id),
				tg::tag::data::Target::Process(id) => tg::Either::Right(id),
			})
		} else {
			None
		};
		let node = NamedNode {
			id: id.clone(),
			location: Some(location),
			specifier,
			target,
		};
		let output = self
			.try_get_named_node_target(session, node, arg.cached, arg.time_to_live)
			.await?;
		let output = match output {
			None => None,
			Some(output) => {
				self.try_resolve_apply_get(session, output, options.get.as_deref())
					.await?
			},
		};

		Ok(output)
	}

	async fn try_resolve_with_follow_region_id(
		&self,
		session: &Session,
		id: &tg::Id,
		options: &tg::reference::Options,
		region: &str,
		arg: &tg::resolve::Arg,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let source = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let mut options = options.clone();
		options.follow = true;
		options.location = Some(tg::Location::Local(tg::location::Local::default()).into());
		let reference = tg::Reference::with_node_and_options(
			tg::reference::Node::Id(id.clone()),
			options.clone(),
		);
		let arg = tg::resolve::Arg {
			cached: arg.cached,
			checkin: arg.checkin.clone(),
			options,
			time_to_live: arg.time_to_live,
		};
		let client = session
			.get_region_session(region)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the region client"))?;
		let stream = client
			.try_resolve(&reference, arg)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to follow the named node"))?;
		let mut stream = pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		if reference.options().get.is_none()
			&& let Some(output) = &mut output
		{
			output.referent.options.location = Some(source.clone());
		}

		Ok(output)
	}

	async fn try_resolve_with_follow_remote_id(
		&self,
		session: &Session,
		id: &tg::Id,
		options: &tg::reference::Options,
		remote: tg::location::Remote,
		arg: &tg::resolve::Arg,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let mut options = options.clone();
		options.follow = true;
		options.location = Some(
			tg::Location::Local(tg::location::Local {
				region: remote.region.clone(),
			})
			.into(),
		);
		let reference = tg::Reference::with_node_and_options(
			tg::reference::Node::Id(id.clone()),
			options.clone(),
		);
		let request_arg = tg::resolve::Arg {
			checkin: arg.checkin.clone(),
			options,
			..tg::resolve::Arg::default()
		};
		let request = tangram_server_remote_core::cache::Request::Resolve(
			tangram_server_remote_core::cache::ResolveRequest {
				arg: request_arg.clone(),
				reference: reference.clone(),
			},
		);
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		if let Some(tangram_server_remote_core::cache::Response::Resolve(response)) = session
			.server
			.components
			.remote
			.try_get_cached_remote_response(session, &remote.name, &request, arg.time_to_live)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the remote cache"))?
		{
			let mut output = response.output;

			if reference.options().get.is_none()
				&& let Some(output) = &mut output
			{
				let location = tg::Location::Remote(remote.clone());
				output.referent.options.location = Some(location.clone());
			}

			return Ok(output);
		}
		if arg.cached {
			return Ok(None);
		}
		let stream = client.try_resolve(&reference, request_arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to follow the named node"),
		)?;
		let mut stream = pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		let response = tangram_server_remote_core::cache::Response::Resolve(
			tangram_server_remote_core::cache::ResolveResponse {
				output: output.clone(),
			},
		);
		session
			.server
			.components
			.remote
			.put_cached_remote_response(session, &remote.name, &request, &response)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the remote cache"))?;
		if reference.options().get.is_none()
			&& let Some(output) = &mut output
		{
			let location = tg::Location::Remote(remote);
			output.referent.options.location = Some(location.clone());
		}

		Ok(output)
	}

	async fn try_resolve_with_follow_specifier(
		&self,
		session: &Session,
		specifier: &tg::specifier::Pattern,
		options: &tg::reference::Options,
		arg: &tg::resolve::Arg,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let node = self
			.try_get_named_node_for_pattern(
				session,
				specifier,
				options,
				arg.cached,
				arg.time_to_live,
			)
			.await?;
		let Some(node) = node else {
			return Ok(None);
		};
		let output = if options.follow {
			self.try_get_named_node_target(session, node, arg.cached, arg.time_to_live)
				.await?
		} else {
			let options = tg::referent::Options {
				location: node.location,
				..tg::referent::Options::default()
			};
			let referent = tg::Referent::new(tg::resolve::Edge::Id(node.id), options);
			Some(tg::resolve::Output { referent })
		};
		let output = match output {
			None => None,
			Some(output) => {
				self.try_resolve_apply_get(session, output, options.get.as_deref())
					.await?
			},
		};

		Ok(output)
	}

	async fn try_get_named_node_for_pattern(
		&self,
		session: &Session,
		pattern: &tg::specifier::Pattern,
		options: &tg::reference::Options,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<NamedNode>> {
		if !pattern.is_empty() && !pattern.contains_operators() {
			let specifier = pattern.to_specifier();
			let output = self
				.try_resolve_with_selector(
					session,
					&tg::Selector::Specifier(specifier.clone()),
					options.location.as_ref(),
					cached,
					time_to_live,
				)
				.await?;
			let Some(output) = output else {
				return Ok(None);
			};
			let tg::resolve::Edge::Id(id) = output.referent.node else {
				unreachable!();
			};
			if !matches!(
				id.kind(),
				tg::id::Kind::Group
					| tg::id::Kind::Organization
					| tg::id::Kind::Tag
					| tg::id::Kind::User
			) {
				return Ok(None);
			}
			let location = output.referent.options.location;

			let target = if id.kind() == tg::id::Kind::Tag {
				let id = tg::tag::Id::try_from(id.clone())?;
				let output = match location.clone() {
					Some(tg::Location::Local(_)) => {
						session
							.server
							.components
							.tag
							.try_get_tag_local(session, &id)
							.await?
					},
					Some(tg::Location::Remote(remote)) => {
						let arg = tg::tag::get::Arg {
							cached,
							location: options.location.clone(),
							time_to_live,
						};
						session
							.server
							.components
							.tag
							.try_get_tag_remote(session, &id, arg, remote)
							.await?
					},
					None => return Ok(None),
				};
				let Some(output) = output else {
					return Ok(None);
				};
				Some(match output.data.target {
					tg::tag::data::Target::Object(id) => tg::Either::Left(id),
					tg::tag::data::Target::Process(id) => tg::Either::Right(id),
				})
			} else {
				None
			};
			let node = NamedNode {
				id,
				location,
				specifier,
				target,
			};

			return Ok(Some(node));
		}
		let pattern_for_error = pattern.clone();
		let arg = tg::match_::Arg {
			cached,
			cursor: None,
			groups: true,
			limit: Some(1),
			location: options.location.clone(),
			organizations: true,
			pattern: pattern.clone(),
			reverse: true,
			secrets: true,
			tags: true,
			time_to_live,
			users: true,
		};
		let output = session.match_(arg).await.map_err(
			|error| tg::error!(!error, pattern = %pattern_for_error, "failed to match the items"),
		)?;
		let node = output.items.into_iter().next().map(named_node_from_item);

		Ok(node)
	}

	async fn try_get_named_node_target(
		&self,
		session: &Session,
		node: NamedNode,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let tag = if node.id.kind() == tg::id::Kind::Tag {
			node
		} else {
			let tag = self
				.try_get_top_tag(session, node, cached, time_to_live)
				.await?;
			let Some(tag) = tag else {
				return Ok(None);
			};
			tag
		};

		self.try_get_tag_target(session, tag, cached, time_to_live)
			.await
	}

	async fn try_get_top_tag(
		&self,
		session: &Session,
		node: NamedNode,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<NamedNode>> {
		let Some(location) = node.location.clone() else {
			return Ok(None);
		};
		let options = tg::referent::Options {
			location: Some(location.clone()),
			..tg::referent::Options::default()
		};
		let node = tg::Referent::new(node.id, options);
		let arg = tg::list::Arg {
			cached,
			cursor: None,
			groups: false,
			limit: Some(1),
			location: Some(location.clone().into()),
			node: Some(node),
			organizations: false,
			recursive: false,
			reverse: true,
			secrets: false,
			tags: true,
			time_to_live,
			users: false,
		};
		let items = session.list(arg).await?.items;
		let tag = items
			.into_iter()
			.next()
			.map(named_node_from_item)
			.map(|mut tag| {
				tag.location = Some(location.clone());
				Ok::<_, tg::Error>(tag)
			})
			.transpose()?;

		Ok(tag)
	}

	async fn try_get_tag_target(
		&self,
		session: &Session,
		tag: NamedNode,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let id = tg::tag::Id::try_from(tag.id)?;
		let target = tag
			.target
			.ok_or_else(|| tg::error!(%id, "the tag does not have a target"))?;
		let location = tag.location;
		let specifier = tag.specifier;

		match &location {
			Some(tg::Location::Local(tg::location::Local {
				region: Some(region),
			})) => {
				return self
					.try_get_region_tag_target(session, region, specifier, cached, time_to_live)
					.await;
			},
			Some(tg::Location::Remote(remote)) => {
				let arg = TryGetRemoteTagTargetArg {
					cached,
					remote: remote.clone(),
					specifier,
					target,
					time_to_live,
				};
				return self.try_get_remote_tag_target(session, arg).await;
			},
			None | Some(tg::Location::Local(_)) => (),
		}

		let node = list_target_to_id(target);
		self.cache_tag_target_permissions(session, &id, &node)
			.await?;

		let entry = tg::referent::Options {
			location,
			tag: Some(specifier),
			..tg::referent::Options::default()
		};
		let referent = tg::Referent::new(tg::resolve::Edge::Id(node), entry);
		let output = tg::resolve::Output { referent };

		Ok(Some(output))
	}

	async fn try_get_region_tag_target(
		&self,
		session: &Session,
		region: &str,
		specifier: tg::Specifier,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let source = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let options = tg::reference::Options {
			follow: true,
			location: Some(tg::Location::Local(tg::location::Local::default()).into()),
			..tg::reference::Options::default()
		};
		let reference = tg::Reference::with_node_and_options(
			tg::reference::Node::Specifier(specifier.into()),
			options.clone(),
		);
		let arg = tg::resolve::Arg {
			cached,
			options,
			time_to_live,
			..tg::resolve::Arg::default()
		};
		let client = session
			.get_region_session(region)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the region client"))?;
		let stream = client
			.try_resolve(&reference, arg)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the tag target"))?;
		let mut stream = pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		if let Some(output) = &mut output {
			output.referent.options.location = Some(source.clone());
		}

		Ok(output)
	}

	async fn try_get_remote_tag_target(
		&self,
		session: &Session,
		arg: TryGetRemoteTagTargetArg,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let TryGetRemoteTagTargetArg {
			cached,
			remote,
			specifier,
			target,
			time_to_live,
		} = arg;

		// Create the remote request.
		let options = tg::reference::Options {
			follow: true,
			location: Some(
				tg::Location::Local(tg::location::Local {
					region: remote.region.clone(),
				})
				.into(),
			),
			..tg::reference::Options::default()
		};
		let reference = tg::Reference::with_node_and_options(
			tg::reference::Node::Specifier(specifier.clone().into()),
			options.clone(),
		);
		let arg = tg::resolve::Arg {
			options,
			..tg::resolve::Arg::default()
		};
		let request = tangram_server_remote_core::cache::Request::Resolve(
			tangram_server_remote_core::cache::ResolveRequest {
				arg: arg.clone(),
				reference: reference.clone(),
			},
		);
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		// Get a cached response.
		if let Some(tangram_server_remote_core::cache::Response::Resolve(response)) = session
			.server
			.components
			.remote
			.try_get_cached_remote_response(session, &remote.name, &request, time_to_live)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the remote cache"))?
		{
			let mut output = response.output;

			if let Some(output) = &mut output {
				let location = tg::Location::Remote(remote.clone());
				output.referent.options.location = Some(location.clone());
			}
			let output = output.map(|output| tg::resolve::Output {
				referent: output.referent,
			});

			return Ok(output);
		}
		if cached {
			let entry = tg::referent::Options {
				location: Some(tg::Location::Remote(remote)),
				tag: Some(specifier),
				..tg::referent::Options::default()
			};
			let referent =
				tg::Referent::new(tg::resolve::Edge::Id(list_target_to_id(target)), entry);
			let output = tg::resolve::Output { referent };
			return Ok(Some(output));
		}

		// Resolve the tag on the remote.
		let stream = client.try_resolve(&reference, arg).await.map_err(
			|error| tg::error!(!error, remote = %remote.name, "failed to get the tag target"),
		)?;
		let mut stream = pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		let response = tangram_server_remote_core::cache::Response::Resolve(
			tangram_server_remote_core::cache::ResolveResponse {
				output: output.clone(),
			},
		);
		session
			.server
			.components
			.remote
			.put_cached_remote_response(session, &remote.name, &request, &response)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the remote cache"))?;
		let output = output
			.map(|mut output| {
				let location = tg::Location::Remote(remote);
				output.referent.options.location = Some(location.clone());
				Ok::<_, tg::Error>(output)
			})
			.transpose()?;

		Ok(output)
	}

	pub async fn cache_tag_target_permissions(
		&self,
		session: &Session,
		id: &tg::tag::Id,
		target: &tg::Id,
	) -> tg::Result<()> {
		// Require permission to read the tag before exposing its target permissions.
		let permission =
			tg::authorization::permission::Set::Tag(tg::authorization::permission::tag::Set::READ);
		let resource = tg::Referent::with_node(tg::Selector::<tg::Id>::Id(id.clone().into()));
		let authorization = session
			.verify(tangram_server_core::verify::Arg::new(resource).required(permission))
			.await?;
		if !authorization.permissions.contains(permission) {
			return Ok(());
		}

		// Match the indexed permissions to the current target version before searching.
		let Some((actual, version)) = self.try_get_tag_target_state(session, id).await? else {
			return Ok(());
		};
		if actual != *target {
			return Err(tg::error!(%id, "the tag target does not match"));
		}
		let mut indexed = session.server.index.try_get_tag(id).await?;
		let matches = |tag: &tangram_index::tag::Tag| {
			tag.version == version && list_target_to_id(tag.target.clone()) == *target
		};
		if !indexed.as_ref().is_some_and(matches) {
			session.wait_for_database_index_writes().await?;
			indexed = session.server.index.try_get_tag(id).await?;
		}
		if !indexed.as_ref().is_some_and(matches) {
			return Ok(());
		}

		// Search as the tag subject without using the caller's target permissions.
		let (requested, time_to_live) = if target.kind().is_object() {
			let mut permissions = tg::authorization::permission::object::Set::NODE;
			permissions.insert(tg::authorization::permission::object::Set::SUBTREE);
			(
				tg::authorization::permission::Set::Object(permissions),
				session.server.config.object.permission_time_to_live,
			)
		} else if target.kind() == tg::id::Kind::Process {
			let mut permissions = tg::authorization::permission::process::Set::all();
			permissions.remove(tg::authorization::permission::process::Set::PARENT);
			(
				tg::authorization::permission::Set::Process(permissions),
				session.server.config.process.permission_time_to_live,
			)
		} else {
			return Err(tg::error!("invalid tag target"));
		};
		let subject = tg::authorization::Subject::Tag(id.clone());
		let arg = tangram_server_core::verify::Arg::new(target.clone()).required(requested);
		let verified = session
			.server
			.verify(session.context.origin, subject, arg)
			.await?;
		if verified.permissions.is_empty() {
			return Ok(());
		}

		// Check that the tag still points to the verified target.
		if self.try_get_tag_target_state(session, id).await? != Some((target.clone(), version)) {
			return Ok(());
		}
		let expires_at = session
			.server
			.clock
			.unix_timestamp()
			.checked_add(
				i64::try_from(time_to_live.as_secs())
					.map_err(|error| tg::error!(!error, "invalid permission ttl"))?,
			)
			.ok_or_else(|| tg::error!("the permission expiration overflowed"))?;
		let expires_at = authorization
			.expires_at
			.into_iter()
			.chain(verified.expires_at)
			.fold(expires_at, i64::min);
		let permissions = verified.permissions.iter().collect::<Vec<_>>();
		session
			.cache_permissions(cache::Arg::new(target.clone(), permissions).expires_at(expires_at))
			.await;
		Ok(())
	}

	async fn try_get_tag_target_state(
		&self,
		session: &Session,
		id: &tg::tag::Id,
	) -> tg::Result<Option<(tg::Id, String)>> {
		// Read the state from the read connection.
		let options = db::ConnectionOptions::default();
		let state = Self::try_get_tag_target_state_with_options(session, id, options).await?;
		if state.is_some() {
			return Ok(state);
		}

		// Read the state from the write connection, because a new tag may not have reached the read connection.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let state = Self::try_get_tag_target_state_with_options(session, id, options).await?;

		Ok(state)
	}

	async fn try_get_tag_target_state_with_options(
		session: &Session,
		id: &tg::tag::Id,
		options: db::ConnectionOptions,
	) -> tg::Result<Option<(tg::Id, String)>> {
		session
			.server
			.database
			.run_with_options(options, |transaction| {
				let id = id.clone();
				async move {
					Self::try_get_tag_target_state_with_transaction(transaction, &id).await
				}
				.boxed()
			})
			.await
	}

	async fn try_get_tag_target_state_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::tag::Id,
	) -> tg::Result<ControlFlow<Option<(tg::Id, String)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			target: tg::Id,
			version: String,
		}
		let p = transaction.p();
		let statement = format!("select target, version from tags where id = {p}1;");
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row =
			tangram_server_core::database::retry!(result, "failed to get the tag target state");
		let state = row.map(|row| (row.target, row.version));

		Ok(ControlFlow::Break(state))
	}

	pub async fn match_tags_for_resolve(
		&self,
		session: &Session,
		pattern: &tg::specifier::Pattern,
		location: Option<&tg::location::Arg>,
		cached: bool,
		length: Option<u64>,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<tg::match_::Output> {
		let mut pattern = pattern.clone();
		if !pattern.is_empty() && !pattern.contains_operators() {
			let specifier = pattern.to_specifier();
			let output = self
				.try_resolve_with_selector(
					session,
					&tg::Selector::Specifier(specifier.clone()),
					location,
					cached,
					time_to_live,
				)
				.await?;
			if let Some(output) = output {
				let tg::Referent { node, options } = output.referent;
				let tg::resolve::Edge::Id(id) = node else {
					unreachable!();
				};
				match id.kind() {
					tg::id::Kind::Group | tg::id::Kind::Organization | tg::id::Kind::User => {
						pattern = tg::specifier::Pattern::any_in_parent(Some(specifier));
					},
					tg::id::Kind::Tag => {
						let id = tg::tag::Id::try_from(id)?;
						let arg = tg::tag::get::Arg {
							cached,
							location: options.location.map(Into::into),
							time_to_live,
						};
						let Some(output) =
							session.try_get_tag(&tg::tag::Selector::Id(id), arg).await?
						else {
							return Ok(tg::match_::Output {
								cursor: None,
								items: Vec::new(),
							});
						};
						let tg::tag::get::Output { data, location } = output;
						let target = match data.target {
							tg::tag::data::Target::Object(id) => tg::Either::Left(id),
							tg::tag::data::Target::Process(id) => tg::Either::Right(id),
						};
						let entry = tg::referent::Options {
							location: location.clone(),
							..Default::default()
						};
						let target = tg::Referent::new(target, entry);
						let options = tg::referent::Options {
							location,
							..Default::default()
						};
						let node = tg::Referent::new(data.id.into(), options);
						let item = tg::list::Item {
							node,
							parent: data.parent,
							specifier: data.specifier,
							target: Some(target),
						};
						return Ok(tg::match_::Output {
							cursor: None,
							items: vec![item],
						});
					},
					_ => {
						return Ok(tg::match_::Output {
							cursor: None,
							items: Vec::new(),
						});
					},
				}
			}
		}
		let pattern_for_error = pattern.clone();
		let arg = tg::match_::Arg {
			cached,
			cursor: None,
			groups: false,
			limit: None,
			location: location.cloned(),
			organizations: false,
			pattern,
			reverse: true,
			secrets: false,
			tags: true,
			time_to_live,
			users: false,
		};
		let mut output = session.match_all(arg).await.map_err(
			|error| tg::error!(!error, pattern = %pattern_for_error, "failed to match the items"),
		)?;

		if let Some(length) = length {
			output
				.items
				.truncate(usize::try_from(length).unwrap_or(usize::MAX));
		}

		Ok(output)
	}
}

fn list_target_to_id(target: tg::Either<tg::object::Id, tg::process::Id>) -> tg::Id {
	match target {
		tg::Either::Left(id) => id.into(),
		tg::Either::Right(id) => id.into(),
	}
}

fn named_node_from_item(item: tg::list::Item) -> NamedNode {
	let tg::list::Item {
		node,
		parent: _,
		specifier,
		target,
	} = item;
	NamedNode {
		id: node.node,
		location: node.options.location,
		specifier,
		target: target.map(|target| target.node),
	}
}
