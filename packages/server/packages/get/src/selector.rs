use {
	crate::Component,
	futures::{FutureExt as _, StreamExt as _, stream::FuturesOrdered},
	tangram_client::prelude::*,
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		config::VerificationPermissions,
		location::{
			Remote, await_first_found_of_local_regions_remotes_futures,
			await_first_found_or_failed_in_order, combine_results,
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
		time_to_live: tg::response::TimeToLive,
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
		time_to_live: tg::response::TimeToLive,
	) -> tg::Result<Option<tg::resolve::Output>> {
		let locations = session
			.locations(location)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let current = locations.local.as_ref().is_some_and(|local| local.current);

		// Find the node and authorize it without awaiting indexing or searching.
		let node = if current {
			self.try_resolve_with_selector_id_local(session, selector)
				.await
		} else {
			Ok(None)
		};
		let (node, local) = match node {
			Ok(Some(node)) => {
				let local = self
					.try_resolve_with_selector_local(session, selector, Some(node.clone()), false)
					.await;
				(Some(node), local)
			},
			Ok(None) => (None, Ok(None)),
			Err(error) => (None, Err(error)),
		};

		// Return the local result if the node was found, or if finding a specifier failed.
		match (&selector.node, &local) {
			(_, Ok(Some(_))) | (tg::Selector::Specifier(_), Err(_)) => return local,
			_ => (),
		}

		// Await indexing and search locally while trying the regions and then the remotes.
		let local_future = async {
			if !current {
				return Ok(None);
			}
			// Return the error of the pass without a search, because the search would only repeat it.
			local?;
			self.try_resolve_with_selector_local(session, selector, node, true)
				.await
		};
		let named = match &selector.node {
			tg::Selector::Id(id) => is_named(id.kind()),
			tg::Selector::Specifier(_) => true,
		};
		let regions = match locations.local {
			// Every region has the same named nodes, so a local read of one covers the regions.
			Some(_) if current && named => Vec::new(),
			Some(local) => local.regions,
			None => Vec::new(),
		};
		let mut remotes = locations.remotes;
		remotes.sort_by(|a, b| a.name.cmp(&b.name));
		let region_futures = regions
			.iter()
			.map(|region| self.try_resolve_with_selector_region(session, selector, region));
		let remote_futures = remotes.into_iter().map(|remote| async move {
			let name = remote.name.clone();
			self.try_resolve_with_selector_remote(session, selector, remote, cached, time_to_live)
				.await
				.map_err(|error| tg::error!(!error, remote = %name, "failed to get the node"))
		});

		// Return the first result for an immutable ID, and the result of the first location that has the node or fails for a specifier.
		let output = match &selector.node {
			tg::Selector::Id(_) => {
				let regions_future = async {
					let mut result = Ok(None);
					for future in region_futures {
						result = combine_results(result, future.await);
						if matches!(result, Ok(Some(_))) {
							break;
						}
					}
					result
				};
				let remotes_future = async {
					remote_futures
						.collect::<FuturesOrdered<_>>()
						.collect::<Vec<_>>()
						.await
						.into_iter()
						.fold(Ok(None), combine_results)
				};
				await_first_found_of_local_regions_remotes_futures(
					local_future,
					regions_future,
					remotes_future,
				)
				.boxed()
				.await?
			},
			tg::Selector::Specifier(_) => {
				let regions_and_remotes_future = async {
					for future in region_futures {
						let result = future.await;
						if !matches!(result, Ok(None)) {
							return result;
						}
					}
					await_first_found_or_failed_in_order(remote_futures).await
				};
				let futures = [local_future.boxed(), regions_and_remotes_future.boxed()];
				await_first_found_or_failed_in_order(futures).await?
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
					.resolve_syncs(exhaustive),
			)
			.await?;
		let authorized = output.permissions.contains(permission);

		// Once the search has finished, resolve a named node that the principal may not read if it is visible to the principal, which reveals only the node's ID.
		let visible = !authorized
			&& exhaustive
			&& is_named(id.kind())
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
		time_to_live: tg::response::TimeToLive,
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
		let request = tangram_server_response_core::Request::Resolve(
			tangram_server_response_core::ResolveRequest {
				arg: cache_arg,
				reference: cache_reference,
			},
		);

		// Get a cached response, except one that did not find the node for a caller that supplies ancestors, which can prove a permission that the cached request did not.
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
		let response = tangram_server_response_core::Response::Resolve(
			tangram_server_response_core::ResolveResponse {
				output: cached_output,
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

fn is_named(kind: tg::id::Kind) -> bool {
	tg::authorization::ResourceKind::from_id_kind(kind)
		.is_some_and(|kind| !VerificationPermissions::is_unnamed(kind))
}
