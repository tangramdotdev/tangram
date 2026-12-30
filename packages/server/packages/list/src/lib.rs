use {
	futures::{FutureExt as _, TryStreamExt as _, future::BoxFuture, stream::FuturesOrdered},
	std::{collections::BTreeMap, ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _},
	tangram_index::prelude::*,
	tangram_server_core::{
		Session,
		authorization::cache,
		list::{Cursor, Kinds, Page, PageArg, Scope},
	},
};

mod local;
#[cfg(test)]
mod tests;

pub mod remote;

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	remote_tasks: self::remote::Tasks,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		let remote_tasks = self::remote::Tasks::default();
		let state = State { remote_tasks };

		Self(Arc::new(state))
	}

	#[tracing::instrument(level = "trace", name = "list", skip_all)]
	pub(crate) async fn list(
		&self,
		session: &Session,
		arg: tg::list::Arg,
	) -> tg::Result<tg::list::Output> {
		session.verify_request_with_network_access()?;

		// Parse the pagination arguments.
		let limit = session.parse_page_limit(arg.limit)?;
		let limit = usize::try_from(limit).unwrap();
		let after = arg
			.cursor
			.as_deref()
			.map(tangram_server_core::cursor::deserialize::<Cursor>)
			.transpose()?
			.map(|cursor| match cursor {
				Cursor::V0 { after } => after,
			});

		// Resolve the scope, which is the node's children, or its descendants when the list is recursive.
		let scope = match (&arg.node, arg.recursive) {
			(None, false) => Scope::Children(None),
			(None, true) => Scope::All,
			(Some(node), false) => Scope::Children(Some(tg::Selector::Id(node.clone()))),
			(Some(node), true) => Scope::Descendants(node.clone()),
		};

		// List the page.
		let kinds = Kinds {
			groups: arg.groups,
			organizations: arg.organizations,
			secrets: arg.secrets,
			tags: arg.tags,
			users: arg.users,
		};

		let page_arg = PageArg {
			after,
			cached: arg.cached,
			key_range: None,
			kinds,
			limit,
			location: arg.location.as_ref(),
			query: tangram_server_core::list::remote::Query::List(arg.clone()),
			reverse: arg.reverse,
			scope,
			time_to_live: arg.time_to_live,
		};
		let page = self.list_page(session, page_arg).await?;

		// Create the output.
		let cursor = page
			.next
			.map(|after| Cursor::V0 { after })
			.as_ref()
			.map(tangram_server_core::cursor::serialize)
			.transpose()?;
		let output = tg::list::Output {
			cursor,
			items: page.items,
		};

		Ok(output)
	}

	pub async fn list_page(&self, session: &Session, arg: PageArg<'_>) -> tg::Result<Page> {
		let locations = session
			.locations(arg.location)
			.await
			.map_err(|error| tg::error!(!error, "failed to resolve the locations"))?;

		let query = query_with_page(arg.query.clone(), arg.after.clone(), arg.limit)?;

		// Read the shared named nodes once, in a selected region.
		let mut versions = BTreeMap::new();
		let local = async {
			let Some(local) = &locations.local else {
				return Ok(None);
			};
			if !local.current {
				let Some(region) = local.regions.first() else {
					return Ok(None);
				};
				let page = self.list_region(session, region, query.clone()).await?;
				return Ok(Some(page));
			}
			let page = self
				.list_local_page(session, &arg, &mut versions)
				.await
				.map_err(|error| tg::error!(!error, "failed to list the local items"))?;
			Ok(Some(page))
		};

		// List a page of each remote's items, in the order of the remotes' names.
		let mut remotes = locations.remotes;
		remotes.sort_by(|a, b| a.name.cmp(&b.name));
		let remote_pages = remotes
			.into_iter()
			.map(|remote| {
				let query = query.clone();
				async move {
					let name = remote.name.clone();
					self.list_remote(session, remote, arg.cached, arg.time_to_live, query)
						.await
						.map_err(
							|error| tg::error!(!error, remote = %name, "failed to query the remote items"),
						)
				}
			})
			.collect::<FuturesOrdered<_>>()
			.try_collect::<Vec<_>>();
		let (local, remote_pages) = futures::try_join!(local, remote_pages)?;

		// Keep an ordered local page intact when there are no remote pages to merge.
		let mut page = match local {
			Some(page) if remote_pages.is_empty() => page,
			local => {
				let pages = local.into_iter().chain(remote_pages).collect();
				merge_pages(pages, arg.limit, arg.reverse)
			},
		};

		// Cache the target permissions for the local tags on the returned page.
		let mut entries = Vec::new();
		let mut targets = Vec::new();
		for item in &mut page.items {
			if !matches!(
				item.location,
				Some(tg::Location::Local(ref local)) if local.region == session.server.config.region
			) {
				continue;
			}
			let Some(value) = item.target.take() else {
				continue;
			};
			let version = versions
				.remove(&item.id)
				.ok_or_else(|| tg::error!(id = %item.id, "expected a tag version"))?;
			let id = tg::tag::Id::try_from(item.id.clone())?;
			let target = tangram_server_core::tag::Target { id, value, version };
			targets.push(target);
			entries.push(item);
		}
		session
			.server
			.components
			.tag
			.read_indexed_tag_targets(session, &mut targets)
			.await?;
		for (entry, target) in std::iter::zip(entries, targets) {
			entry.target = Some(target.value);
		}

		Ok(page)
	}

	pub(crate) async fn list_local_items(
		&self,
		session: &Session,
	) -> tg::Result<Vec<tg::list::Item>> {
		self.list_local_items_inner(session).await
	}

	async fn list_local_items_inner(&self, session: &Session) -> tg::Result<Vec<tg::list::Item>> {
		// List the items.
		// Read from the write connection, because these items decide what a delete removes.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let items = session
			.server
			.database
			.run_with_options(options, |transaction| {
				async move { Self::list_local_items_with_transaction(transaction).await }.boxed()
			})
			.await?;

		// Filter the visible items.
		let ids = items.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>();
		let visible = session
			.server
			.index
			.visible(&ids, &session.context.principal)
			.await?;
		let items = items
			.into_iter()
			.zip(visible)
			.map(|((id, item), visible)| (id, item, Some(visible)))
			.collect();
		let items = self
			.filter_visible_items(session, items)
			.await?
			.into_iter()
			.map(|(item, _)| item)
			.collect();

		Ok(items)
	}

	async fn list_local_items_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		let mut items = Vec::new();
		let groups = match Self::list_local_groups(transaction).await? {
			ControlFlow::Break(groups) => groups,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		items.extend(groups);
		let organizations = match Self::list_local_organizations(transaction).await? {
			ControlFlow::Break(organizations) => organizations,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		items.extend(organizations);
		let secrets = match Self::list_local_secrets(transaction).await? {
			ControlFlow::Break(secrets) => secrets,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		items.extend(secrets);
		let tags = match Self::list_local_tags(transaction).await? {
			ControlFlow::Break(tags) => tags,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		items.extend(tags);
		let users = match Self::list_local_users(transaction).await? {
			ControlFlow::Break(users) => users,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		items.extend(users);

		Ok(ControlFlow::Break(items))
	}

	async fn filter_visible_items<T>(
		&self,
		session: &Session,
		items: Vec<(tg::Id, T, Option<bool>)>,
	) -> tg::Result<Vec<(T, bool)>> {
		if items.is_empty() || matches!(session.context.principal, tg::Principal::Root) {
			return Ok(items.into_iter().map(|(_, item, _)| (item, true)).collect());
		}

		// A visible tag has a grant on the tag itself. Check the remaining items together across all parents.
		let mut args = Vec::new();
		for (id, _, visible) in &items {
			if *visible == Some(true) && id.kind() == tg::id::Kind::Tag {
				continue;
			}
			let permission = tangram_server_grant_common::read_permission_for_resource(id)?;
			args.push(tangram_server_core::verify::Arg::new(id.clone()).required(permission));
		}
		let mut authorizations = session.verify_batch(args).await?.into_iter();

		// A visible group can lead to a grant without being readable. Save the decision for traversal.
		let mut checked = Vec::with_capacity(items.len());
		let mut missing = Vec::new();
		for (id, item, visible) in items {
			let readable = if visible == Some(true) && id.kind() == tg::id::Kind::Tag {
				false
			} else {
				let authorization = authorizations
					.next()
					.ok_or_else(|| tg::error!("expected an authorization"))?;
				authorization.outcome == tangram_server_core::authorization::Outcome::Satisfied
			};
			if !readable && visible.is_none() {
				missing.push(id.clone());
			}
			checked.push((id, item, readable, visible));
		}

		// Check visibility only for unreadable items from unrestricted ranges.
		let mut fallback = if missing.is_empty() {
			Vec::new()
		} else {
			session
				.server
				.index
				.visible(&missing, &session.context.principal)
				.await?
		}
		.into_iter();
		let mut output = Vec::new();
		for (id, item, readable, visible) in checked {
			if readable {
				output.push((item, true));
				continue;
			}
			if !visible.unwrap_or_else(|| fallback.next().unwrap()) {
				continue;
			}
			let tag = id.kind() == tg::id::Kind::Tag;
			if tag {
				let permission = tangram_server_grant_common::read_permission_for_resource(&id)?;
				session
					.cache_permissions(cache::Arg::new(id, [permission]))
					.await;
			}
			output.push((item, tag));
		}

		Ok(output)
	}

	async fn list_local_groups(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::group::Id,
			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,
			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
		}
		let statement = "
			select groups.id, groups.parent, specifiers.specifier
			from groups
			join specifiers on specifiers.id = groups.id
			order by specifiers.specifier;
		";
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![])
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let items = rows
			.into_iter()
			.map(|row| {
				let id: tg::Id = row.id.clone().into();
				let location = tg::Location::Local(tg::location::Local::default());
				let item = tg::list::Item {
					id: id.clone(),
					location: Some(location),
					parent: row.parent,
					specifier: row.specifier,
					target: None,
				};
				(id, item)
			})
			.collect();

		Ok(ControlFlow::Break(items))
	}

	async fn list_local_organizations(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::organization::Id,
			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
		}
		let result = transaction
			.query_all_into::<Row>(
				"
					select organizations.id, specifiers.specifier
					from organizations
					join specifiers on specifiers.id = organizations.id
					order by specifiers.specifier;
				"
				.into(),
				db::params![],
			)
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let items = rows
			.into_iter()
			.map(|row| {
				let id: tg::Id = row.id.clone().into();
				let location = tg::Location::Local(tg::location::Local::default());
				let item = tg::list::Item {
					id: id.clone(),
					location: Some(location),
					parent: None,
					specifier: row.specifier,
					target: None,
				};
				(id, item)
			})
			.collect();

		Ok(ControlFlow::Break(items))
	}

	async fn list_local_secrets(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::secret::Id,

			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,

			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
		}
		let statement = "
			select secrets.id, secrets.parent, specifiers.specifier
			from secrets
			join specifiers on specifiers.id = secrets.id
			order by specifiers.specifier;
		";
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![])
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let items = rows
			.into_iter()
			.map(|row| {
				let id: tg::Id = row.id.clone().into();
				let location = tg::Location::Local(tg::location::Local::default());
				let item = tg::list::Item {
					id: id.clone(),
					location: Some(location),
					parent: row.parent,
					specifier: row.specifier,
					target: None,
				};
				(id, item)
			})
			.collect();

		Ok(ControlFlow::Break(items))
	}

	async fn list_local_tags(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::tag::Id,
			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,
			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
			target: String,
		}
		let statement = "
			select tags.id, tags.parent, specifiers.specifier, tags.target
			from tags
			join specifiers on specifiers.id = tags.id
			order by specifiers.specifier;
		";
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![])
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let mut items = Vec::new();
		for row in rows {
			let target = tangram_server_tag_common::parse_tag_target(&row.target)?;
			let location = tg::Location::Local(tg::location::Local::default());
			let id: tg::Id = row.id.clone().into();
			let target = Some(Self::tag_target(target));
			let item = tg::list::Item {
				id: id.clone(),
				location: Some(location),
				parent: row.parent,
				specifier: row.specifier,
				target,
			};
			items.push((id, item));
		}

		Ok(ControlFlow::Break(items))
	}

	#[must_use]
	fn tag_target(target: tg::tag::data::Target) -> tg::Either<tg::object::Id, tg::process::Id> {
		match target {
			tg::tag::data::Target::Object(id) => tg::Either::Left(id),
			tg::tag::data::Target::Process(id) => tg::Either::Right(id),
		}
	}

	async fn list_local_users(
		transaction: &tangram_server_core::database::Transaction<'_>,
	) -> tg::Result<ControlFlow<Vec<(tg::Id, tg::list::Item)>, tangram_server_core::database::Error>>
	{
		#[derive(db::row::Deserialize)]
		struct Row {
			#[tangram_database(as = "db::value::FromStr")]
			id: tg::user::Id,
			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,
		}
		let result = transaction
			.query_all_into::<Row>(
				"
					select users.id, specifiers.specifier
					from users
					join specifiers on specifiers.id = users.id
					order by specifiers.specifier;
				"
				.into(),
				db::params![],
			)
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");
		let items = rows
			.into_iter()
			.map(|row| {
				let id: tg::Id = row.id.clone().into();
				let location = tg::Location::Local(tg::location::Local::default());
				let item = tg::list::Item {
					id: id.clone(),
					location: Some(location),
					parent: None,
					specifier: row.specifier,
					target: None,
				};
				(id, item)
			})
			.collect();

		Ok(ControlFlow::Break(items))
	}

	pub(crate) async fn list_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
		path: &[&str],
	) -> tg::Result<http::Response<BoxBody>> {
		let accept = request
			.parse_header::<mime::Mime, _>(http::header::ACCEPT)
			.transpose()
			.map_err(|error| tg::error!(argument, !error, "failed to parse the accept header"))?;
		let (arg, _) = request
			.arg::<tg::list::Arg>()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let mut arg = arg.unwrap_or_default();
		if !path.is_empty() {
			let id = path
				.join("/")
				.parse()
				.map_err(|error| tg::error!(argument, !error, "failed to parse the list node"))?;
			arg.node = Some(id);
		}
		let output = self.list(session, arg).await?;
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

	pub(crate) async fn request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let method = request.method().clone();
		let path = request.uri().path().to_owned();
		let path_components = path.split('/').skip(1).collect::<Vec<_>>();
		match (method, path_components.as_slice()) {
			(http::Method::GET, ["list", path @ ..]) => {
				self.list_request(session, request, path).await
			},
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl Default for Component {
	fn default() -> Self {
		Self::new()
	}
}

impl std::ops::Deref for Component {
	type Target = State;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl tangram_server_core::Component for Component {
	fn stop<'a>(&'a self, _server: &'a tangram_server_core::Server) -> BoxFuture<'a, ()> {
		async move {
			// Abort the remote tasks.
			self.remote_tasks.abort_all();
			let results = self.remote_tasks.wait().await;
			for result in results {
				if let Err(error) = result
					&& !error.is_cancelled()
				{
					tracing::error!(?error, "a remote list task panicked");
				}
			}
			tracing::trace!("remote list tasks");
		}
		.boxed()
	}

	fn abort(&self) {
		self.remote_tasks.abort_all();
	}
}

impl tangram_server_core::list::Component for Component {
	fn list_page<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: PageArg<'a>,
	) -> BoxFuture<'a, tg::Result<Page>> {
		self.list_page(session, arg).boxed()
	}

	fn list<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		arg: tg::list::Arg,
	) -> BoxFuture<'a, tg::Result<tg::list::Output>> {
		self.list(session, arg).boxed()
	}

	fn list_local_items<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
	) -> BoxFuture<'a, tg::Result<Vec<tg::list::Item>>> {
		self.list_local_items(session).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a tangram_server_core::Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}
}

fn query_with_page(
	query: tangram_server_core::list::remote::Query,
	after: Option<Vec<u8>>,
	limit: usize,
) -> tg::Result<tangram_server_core::list::remote::Query> {
	let cursor = after
		.map(|after| Cursor::V0 { after })
		.as_ref()
		.map(tangram_server_core::cursor::serialize)
		.transpose()?;
	let limit = Some(u64::try_from(limit).unwrap());
	let query = match query {
		tangram_server_core::list::remote::Query::List(arg) => {
			tangram_server_core::list::remote::Query::List(tg::list::Arg {
				cursor,
				limit,
				..arg
			})
		},
		tangram_server_core::list::remote::Query::Match(arg) => {
			tangram_server_core::list::remote::Query::Match(tg::match_::Arg {
				cursor,
				limit,
				..arg
			})
		},
	};
	Ok(query)
}

/// Merge the pages, which are in order of precedence, into a page of at most `limit` items, keeping the first of the items that share a specifier.
fn merge_pages(pages: Vec<Page>, limit: usize, reverse: bool) -> Page {
	// Sort the items by key, keeping the order of the pages among the items with equal keys, and keep the first item with each specifier.
	let more = pages.iter().any(|page| page.next.is_some());
	let mut entries = pages
		.into_iter()
		.flat_map(|page| page.items)
		.map(|item| (item.specifier().key(), item))
		.collect::<Vec<_>>();
	if reverse {
		entries.sort_by(|a, b| b.0.cmp(&a.0));
	} else {
		entries.sort_by(|a, b| a.0.cmp(&b.0));
	}
	entries.dedup_by(|a, b| a.0 == b.0);

	// Select the page, which continues after its last item when any page has more items or items remain.
	let more = more || entries.len() > limit;
	entries.truncate(limit);
	let next = more
		.then(|| entries.last().map(|(key, _)| key.clone()))
		.flatten();
	let items = entries.into_iter().map(|(_, item)| item).collect();

	Page { items, next }
}
