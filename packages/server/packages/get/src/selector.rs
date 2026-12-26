use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		location::{
			Remote, await_first_found_of_local_regions_remotes_futures,
			await_local_future_over_regions_remotes_futures,
		},
	},
};

impl Component {
	pub async fn try_resolve_with_selector(
		&self,
		session: &Session,
		selector: &tg::Selector<tg::Id>,
		location: Option<&tg::location::Arg>,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let selector = tg::node::Arg::with_node(selector.clone());
		let output = self
			.try_resolve_with_selector_inner(session, &selector, location, cached, time_to_live)
			.await?;
		Ok(output)
	}

	pub(crate) async fn try_resolve_with_selector_inner(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
		location: Option<&tg::location::Arg>,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let locations = session
			.locations(location)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Find the node and authorize it without awaiting indexing or searching.
		let node = if current {
			self.try_resolve_with_selector_id_local(session, selector)
				.await?
		} else {
			None
		};
		if node.is_some()
			&& let Some(output) = self
				.try_resolve_with_selector_local(session, selector, node.clone(), false)
				.await?
		{
			return Ok(Some(output));
		}

		// Await indexing and search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			self.try_resolve_with_selector_local(session, selector, node, true)
				.await
		};
		let regions = match &locations.local {
			// Every region has the same names, so a local read of a specifier covers the regions.
			Some(_) if current && matches!(selector.node, tg::Selector::Specifier(_)) => Vec::new(),
			Some(local) => local.regions.clone(),
			None => Vec::new(),
		};
		let remotes = locations.remotes;
		let regions_and_remotes_future = async {
			for region in regions {
				if let Some(output) = self
					.try_resolve_with_selector_region(session, selector, &region)
					.await?
				{
					return Ok(Some(output));
				}
			}
			self.try_resolve_with_selector_remotes(session, selector, remotes, cached, time_to_live)
				.await
		};

		// Return the first result for an immutable ID, and prefer the local result for a specifier.
		let output = match &selector.node {
			tg::Selector::Id(_) => {
				await_first_found_of_local_regions_remotes_futures(
					local_future,
					regions_and_remotes_future,
				)
				.boxed()
				.await?
			},
			tg::Selector::Specifier(_) => {
				await_local_future_over_regions_remotes_futures(
					local_future,
					regions_and_remotes_future,
				)
				.boxed()
				.await?
			},
		};

		Ok(output)
	}

	async fn try_resolve_with_selector_id_local(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
	) -> tg::Result<Option<tg::Id>> {
		match &selector.node {
			tg::Selector::Id(id) => {
				let mut contains = session
					.server
					.components
					.node
					.contains_ids_from_index(session, std::slice::from_ref(id))
					.await?;
				Ok(contains.pop().unwrap().then(|| id.clone()))
			},
			tg::Selector::Specifier(specifier) => {
				let mut ids = session
					.server
					.components
					.node
					.try_get_ids_for_specifiers_from_index(session, std::slice::from_ref(specifier))
					.await?;
				Ok(ids.pop().unwrap())
			},
		}
	}

	async fn try_resolve_with_selector_local(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
		node: Option<tg::Id>,
		exhaustive: bool,
	) -> tg::Result<Option<tg::resolve::Output>> {
		// Find the node if it was not provided, awaiting indexing for a specifier because a forced push can redirect it.
		let mut id = node;
		if id.is_none() && exhaustive {
			if matches!(selector.node, tg::Selector::Specifier(_)) {
				session.wait_for_database_index_writes().await?;
			}
			id = self
				.try_resolve_with_selector_id_local(session, selector)
				.await?;
		}
		let Some(id) = id else {
			return Ok(None);
		};

		// Authorize the node.
		let permission = tangram_server_grant_common::read_permission_for_resource(&id)?;
		let resource = tg::Selector::Id(id.clone());
		let output = session
			.verify(
				tangram_server_core::verify::Arg::new(resource)
					.ancestors(selector.ancestors.clone())
					.required(permission)
					.search(exhaustive)
					.syncs(exhaustive),
			)
			.await?;
		let authorized = output.permissions.contains(permission);

		// Once the search has finished, resolve a named node that the principal may not read if it is visible to the principal, which reveals only the node's ID.
		let named = matches!(
			id.kind(),
			tg::id::Kind::Group
				| tg::id::Kind::Organization
				| tg::id::Kind::Secret
				| tg::id::Kind::Tag
				| tg::id::Kind::User
		);
		let visible = !authorized
			&& exhaustive
			&& named
			&& session
				.server
				.index
				.visible(std::slice::from_ref(&id), &session.context.principal)
				.await?
				.pop()
				.unwrap();
		if !authorized && !visible {
			return Ok(None);
		}

		let options = tg::referent::Options {
			ancestors: selector.ancestors.clone(),
			location: Some(tg::Location::Local(tg::location::Local::default())),
			..tg::referent::Options::default()
		};
		let referent = tg::Referent::new(tg::referent::Node::Id(id), options);
		let output = tg::resolve::Output { referent };

		Ok(Some(output))
	}

	async fn try_resolve_with_selector_remotes(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
		remotes: Vec<Remote>,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let results = remotes
			.into_iter()
			.map(|remote| async move {
				let name = remote.name.clone();
				let result = self
					.try_resolve_with_selector_remote(
						session,
						selector,
						remote,
						cached,
						time_to_live,
					)
					.await;
				(name, result)
			})
			.collect::<futures::stream::FuturesUnordered<_>>()
			.collect::<Vec<_>>()
			.await;
		let mut results = results;
		results.sort_by(|a, b| a.0.cmp(&b.0));
		let mut output = None;
		for (name, result) in results {
			let result = result
				.map_err(|error| tg::error!(!error, remote = %name, "failed to get the node"))?;
			if output.is_none() {
				output = result;
			}
		}

		Ok(output)
	}

	async fn try_resolve_with_selector_region(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
		region: &str,
	) -> tg::Result<Option<tg::resolve::Output>> {
		// Create the region request.
		let source = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let options = tg::reference::Options {
			ancestors: selector.ancestors.clone(),
			location: Some(source.clone().into()),
			..tg::reference::Options::default()
		};
		let node = match &selector.node {
			tg::Selector::Id(id) => tg::reference::Node::Id(id.clone()),
			tg::Selector::Specifier(specifier) => {
				tg::reference::Node::Specifier(specifier.clone().into())
			},
		};
		let reference = tg::Reference::with_node_and_options(node, options.clone());
		let arg = tg::resolve::Arg {
			options,
			..tg::resolve::Arg::default()
		};

		// Get the node from the region.
		let client = session
			.get_region_session_for_process(region)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the region client"))?;
		let stream = client
			.try_resolve(&reference, arg)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the node"))?;
		let mut stream = std::pin::pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		if let Some(output) = &mut output {
			output.referent.options.location = Some(source.clone());
		}
		if let Some(output) = &output
			&& !matches!(output.referent.node, tg::referent::Node::Id(_))
		{
			return Err(tg::error!(%region, "expected an ID"));
		}

		Ok(output)
	}

	async fn try_resolve_with_selector_remote(
		&self,
		session: &Session,
		selector: &tg::node::Arg<tg::Selector<tg::Id>>,
		remote: Remote,
		cached: bool,
		time_to_live: tg::remote::cache::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let location = tg::location::Arg(vec![tg::location::arg::Component::Local(
			tg::location::arg::LocalComponent {
				regions: remote.regions.clone(),
			},
		)]);
		let cache_options = tg::reference::Options {
			location: Some(location.clone()),
			..tg::reference::Options::default()
		};
		let node = match &selector.node {
			tg::Selector::Id(id) => tg::reference::Node::Id(id.clone()),
			tg::Selector::Specifier(specifier) => {
				tg::reference::Node::Specifier(specifier.clone().into())
			},
		};
		let cache_reference = tg::Reference::with_node_and_options(node, cache_options.clone());
		let cache_arg = tg::resolve::Arg {
			options: cache_options,
			..tg::resolve::Arg::default()
		};
		let request = tangram_server_remote_core::cache::Request::Resolve(
			tangram_server_remote_core::cache::ResolveRequest {
				arg: cache_arg,
				reference: cache_reference,
			},
		);

		// Get a cached response, except one that did not find the node for a caller that supplies ancestors, which can prove a permission that the cached request did not.
		if let Some(tangram_server_remote_core::cache::Response::Resolve(response)) = session
			.server
			.components
			.remote
			.try_get_cached_remote_response(session, &remote.name, &request, time_to_live)
			.await
			.map_err(|error| tg::error!(!error, "failed to get the remote cache"))?
			&& (cached || response.output.is_some() || selector.ancestors.is_empty())
		{
			let mut output = response.output;
			if let Some(output) = &mut output {
				output
					.referent
					.options
					.ancestors
					.clone_from(&selector.ancestors);
				let region = match output.referent.options.location.as_ref() {
					Some(tg::Location::Local(local)) => local.region.clone(),
					_ => None,
				};
				let location = tg::Location::Remote(tg::location::Remote {
					name: remote.name.clone(),
					region,
				});
				output.referent.options.location = Some(location.clone());
			}
			if let Some(output) = &output
				&& !matches!(output.referent.node, tg::referent::Node::Id(_))
			{
				return Err(tg::error!("expected an ID"));
			}

			return Ok(output);
		}
		if cached {
			return Ok(None);
		}

		// Get the node from the remote.
		let options = tg::reference::Options {
			ancestors: selector.ancestors.clone(),
			location: Some(location),
			..tg::reference::Options::default()
		};
		let node = match &selector.node {
			tg::Selector::Id(id) => tg::reference::Node::Id(id.clone()),
			tg::Selector::Specifier(specifier) => {
				tg::reference::Node::Specifier(specifier.clone().into())
			},
		};
		let reference = tg::Reference::with_node_and_options(node, options.clone());
		let arg = tg::resolve::Arg {
			options,
			..tg::resolve::Arg::default()
		};
		let stream = client
			.try_resolve(&reference, arg)
			.await
			.map_err(|error| tg::error!(!error, remote = %remote.name, "failed to get the node"))?;
		let mut stream = std::pin::pin!(stream);
		let mut output = None;
		while let Some(event) = stream.next().await {
			if let tg::progress::Event::Output(event_output) = event? {
				output = event_output;
			}
		}
		// Keep caller-supplied paths out of the shared resolution cache.
		let mut cached_output = output.clone();
		if let Some(output) = &mut cached_output {
			output.referent.options.ancestors.clear();
		}
		let response = tangram_server_remote_core::cache::Response::Resolve(
			tangram_server_remote_core::cache::ResolveResponse {
				output: cached_output,
			},
		);
		session
			.server
			.components
			.remote
			.put_cached_remote_response(session, &remote.name, &request, &response)
			.await
			.map_err(|error| tg::error!(!error, "failed to put the remote cache"))?;
		if let Some(output) = &mut output {
			let region = match output.referent.options.location.as_ref() {
				Some(tg::Location::Local(local)) => local.region.clone(),
				_ => None,
			};
			let location = tg::Location::Remote(tg::location::Remote {
				name: remote.name.clone(),
				region,
			});
			output.referent.options.location = Some(location.clone());
		}
		if let Some(output) = &output
			&& !matches!(output.referent.node, tg::referent::Node::Id(_))
		{
			return Err(tg::error!("expected an ID"));
		}

		Ok(output)
	}
}
