use {
	crate::Component,
	futures::{StreamExt as _, future, stream, stream::BoxStream},
	std::pin::pin,
	tangram_client::prelude::*,
	tangram_server_core::Session,
};

struct NamedNode {
	id: tg::Id,
	location: Option<tg::Location>,
	specifier: tg::Specifier,
	target: Option<tg::Either<tg::object::Id, tg::process::Id>>,
}

struct TryGetRemoteTagTargetArg {
	cached: bool,
	id: tg::tag::Id,
	remote: tg::location::Remote,
	specifier: tg::Specifier,
	target: tg::Either<tg::object::Id, tg::process::Id>,
	time_to_live: tg::response::TimeToLive,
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
			.try_resolve_with_selector_inner(
				session,
				&tg::node::Arg::new(tg::Selector::Id(id.clone()), options.ancestors.clone()),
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
		let request = tangram_server_response_core::Request::Resolve(
			tangram_server_response_core::ResolveRequest {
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

		if let Some(tangram_server_response_core::Response::Resolve(response)) = session
			.server
			.components
			.response
			.try_get_response(
				session,
				tg::Location::with_remote(&remote.name),
				&request,
				arg.time_to_live,
			)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the response"))?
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
		let response = tangram_server_response_core::Response::Resolve(
			tangram_server_response_core::ResolveResponse {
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
			let referent = tg::Referent::new(tg::referent::Node::Id(node.id), options);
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
		time_to_live: tg::response::TimeToLive,
	) -> tg::Result<Option<NamedNode>> {
		if !pattern.is_empty() && !pattern.contains_operators() {
			let specifier = pattern.to_specifier();
			let output = self
				.try_resolve_with_selector_inner(
					session,
					&tg::node::Arg::new(
						tg::Selector::Specifier(specifier.clone()),
						options.ancestors.clone(),
					),
					options.location.as_ref(),
					cached,
					time_to_live,
				)
				.await?;
			let Some(output) = output else {
				return Ok(None);
			};
			let tg::referent::Node::Id(id) = output.referent.node else {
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
		time_to_live: tg::response::TimeToLive,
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
		time_to_live: tg::response::TimeToLive,
	) -> tg::Result<Option<NamedNode>> {
		let Some(location) = node.location.clone() else {
			return Ok(None);
		};
		let arg = tg::list::Arg {
			cached,
			cursor: None,
			groups: false,
			limit: Some(1),
			location: Some(location.clone().into()),
			node: Some(node.id),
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
		time_to_live: tg::response::TimeToLive,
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
					id,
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

		let entry = tg::referent::Options {
			ancestors: vec![id.into()],
			location,
			tag: Some(specifier),
			..tg::referent::Options::default()
		};
		let referent = tg::Referent::new(tg::referent::Node::Id(node), entry);
		let output = tg::resolve::Output { referent };

		Ok(Some(output))
	}

	async fn try_get_region_tag_target(
		&self,
		session: &Session,
		region: &str,
		specifier: tg::Specifier,
		cached: bool,
		time_to_live: tg::response::TimeToLive,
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
			id,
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
		let request = tangram_server_response_core::Request::Resolve(
			tangram_server_response_core::ResolveRequest {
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
		if let Some(tangram_server_response_core::Response::Resolve(response)) = session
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
				ancestors: vec![id.into()],
				location: Some(tg::Location::Remote(remote)),
				tag: Some(specifier),
				..tg::referent::Options::default()
			};
			let referent =
				tg::Referent::new(tg::referent::Node::Id(list_target_to_id(target)), entry);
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
		let response = tangram_server_response_core::Response::Resolve(
			tangram_server_response_core::ResolveResponse {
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
		let output = output
			.map(|mut output| {
				let location = tg::Location::Remote(remote);
				output.referent.options.location = Some(location.clone());
				Ok::<_, tg::Error>(output)
			})
			.transpose()?;

		Ok(output)
	}

	pub async fn match_tags_for_resolve(
		&self,
		session: &Session,
		pattern: &tg::specifier::Pattern,
		location: Option<&tg::location::Arg>,
		cached: bool,
		length: Option<u64>,
		time_to_live: tg::response::TimeToLive,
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
				let tg::referent::Node::Id(id) = node else {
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
						let item = tg::list::Item {
							id: data.id.into(),
							location,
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
	NamedNode {
		id: item.id,
		location: item.location,
		specifier: item.specifier,
		target: item.target,
	}
}
