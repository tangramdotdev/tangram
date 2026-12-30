use {
	crate::Component,
	tangram_client::prelude::*,
	tangram_server_core::{
		Session,
		list::{Cursor, Page, remote::Query},
		location::Remote,
	},
};

pub(crate) type Tasks =
	tangram_futures::task::Map<Key, tg::Result<tg::list::Output>, tg::Session, fnv::FnvBuildHasher>;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct Key {
	principal: tg::Principal,
	query: Query,
	remote: String,
}

impl Component {
	pub(super) async fn list_region(
		&self,
		session: &Session,
		region: &str,
		query: Query,
	) -> tg::Result<Page> {
		let client = session
			.get_region_session(region)
			.await
			.map_err(|error| tg::error!(!error, %region, "failed to get the region client"))?;
		let location = tg::Location::Local(tg::location::Local {
			region: Some(region.to_owned()),
		});
		let query = query_with_location(query, location.clone().into());
		let output = match query {
			Query::List(arg) => client.list(arg).await,
			Query::Match(arg) => client.match_(arg).await,
		}
		.map_err(|error| tg::error!(!error, %region, "failed to list the items"))?;
		let next = next_key(output.cursor.as_deref())?;
		let mut items = output.items;
		for item in &mut items {
			item.location = Some(location.clone());
		}
		Ok(Page { items, next })
	}

	pub(super) async fn list_remote(
		&self,
		session: &Session,
		remote: Remote,
		cached: bool,
		time_to_live: tg::response::TimeToLive,
		query: Query,
	) -> tg::Result<Page> {
		self.list_remote_inner(session, remote, cached, time_to_live, query)
			.await
	}

	async fn list_remote_inner(
		&self,
		session: &Session,
		remote: Remote,
		cached: bool,
		time_to_live: tg::response::TimeToLive,
		query: Query,
	) -> tg::Result<Page> {
		let client = session
			.server
			.components
			.remote
			.get_remote_session(session, &remote.name)
			.await
			.map_err(
				|error| tg::error!(!error, remote = %remote.name, "failed to get the remote client"),
			)?;

		let location = remote.local_arg();
		let query = query_with_location(query, location);
		let request = match &query {
			Query::List(arg) => {
				let arg = arg.clone();
				tangram_server_response_core::Request::List(
					tangram_server_response_core::ListRequest { arg },
				)
			},
			Query::Match(arg) => {
				let arg = arg.clone();
				tangram_server_response_core::Request::Match(
					tangram_server_response_core::MatchRequest { arg },
				)
			},
		};
		let key = Key {
			principal: session.context.principal.clone(),
			query: query.clone(),
			remote: remote.name.clone(),
		};
		if let Some(response) = session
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
			let output = match response {
				tangram_server_response_core::Response::List(response) => response.output,
				tangram_server_response_core::Response::Match(response) => response.output,
				_ => unreachable!(),
			};
			let next = next_key(output.cursor.as_deref())?;
			let mut items = output.items;

			for item in &mut items {
				item.location = Some(remote.location(item.location()));
			}
			let page = Page { items, next };

			return Ok(page);
		}
		if cached {
			let page = Page {
				items: Vec::new(),
				next: None,
			};
			return Ok(page);
		}
		let task = self.remote_tasks.get_or_spawn_detached_with_context(
			key.clone(),
			|| client,
			move |client, _stop| async move { Self::list_remote_task(key, client).await },
		);

		let output = task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the remote list task panicked"))??;
		let response = match &request {
			tangram_server_response_core::Request::List(_) => {
				let output = output.clone();
				let response = tangram_server_response_core::ListResponse { output };
				tangram_server_response_core::Response::List(response)
			},
			tangram_server_response_core::Request::Match(_) => {
				let output = output.clone();
				let response = tangram_server_response_core::MatchResponse { output };
				tangram_server_response_core::Response::Match(response)
			},
			_ => unreachable!(),
		};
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
		let next = next_key(output.cursor.as_deref())?;
		let items = output
			.items
			.into_iter()
			.map(|mut item| {
				item.location = Some(remote.location(item.location()));
				item
			})
			.collect();
		let page = Page { items, next };

		Ok(page)
	}

	async fn list_remote_task(key: Key, client: tg::Session) -> tg::Result<tg::list::Output> {
		let Key {
			principal: _,
			query,
			remote,
		} = key;
		let output = match query {
			Query::List(arg) => client
				.list(arg)
				.await
				.map_err(|error| tg::error!(!error, %remote, "failed to list the items"))?,
			Query::Match(arg) => client
				.match_(arg)
				.await
				.map_err(|error| tg::error!(!error, %remote, "failed to match the items"))?,
		};

		Ok(output)
	}
}

#[must_use]
fn query_with_location(mut query: Query, location: tg::location::Arg) -> Query {
	let (cached, query_location, time_to_live) = match &mut query {
		Query::List(arg) => (&mut arg.cached, &mut arg.location, &mut arg.time_to_live),
		Query::Match(arg) => (&mut arg.cached, &mut arg.location, &mut arg.time_to_live),
	};
	*cached = false;
	*query_location = Some(location);
	*time_to_live = tg::response::TimeToLive::default();

	query
}

fn next_key(cursor: Option<&str>) -> tg::Result<Option<Vec<u8>>> {
	let next = cursor
		.map(tangram_server_core::cursor::deserialize::<Cursor>)
		.transpose()?
		.map(|cursor| match cursor {
			Cursor::V0 { after } => after,
		});
	Ok(next)
}
