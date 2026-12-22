use {
	crate::Component,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::{body::Boxed as BoxBody, request::Ext as _, response::Ext as _},
	tangram_server_core::Session,
};

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(tag = "version")]
enum Cursor {
	V0 { after: tg::token::Id },
}

#[derive(db::row::Deserialize)]
struct Row {
	created_at: i64,

	#[tangram_database(as = "db::value::FromStr")]
	id: tg::token::Id,
}

impl Component {
	pub(crate) async fn list_tokens(
		&self,
		session: &Session,
		mut arg: tg::token::list::Arg,
	) -> tg::Result<tg::token::list::Output> {
		let location = session.default_location(arg.location.as_ref()).await?;
		match location {
			tg::Location::Local(tg::location::Local {
				region: Some(region),
			}) if Some(region.as_str()) != session.server.config.region.as_deref() => {
				let client = session.get_region_session(&region).await?;
				arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
				client.list_tokens(arg).await
			},
			tg::Location::Local(_) => {
				arg.location = Some(tg::Location::Local(tg::location::Local::default()).into());
				self.list_tokens_local(session, arg).await
			},
			tg::Location::Remote(remote) => {
				let client = session
					.server
					.components
					.remote
					.get_remote_session(session, &remote.name)
					.await?;
				arg.location = Some(
					tg::Location::Local(tg::location::Local {
						region: remote.region.clone(),
					})
					.into(),
				);
				let mut output = client.list_tokens(arg).await?;
				let location = tg::Location::Remote(tg::location::Remote {
					name: remote.name.clone(),
					region: remote.region,
				});

				for item in &mut output.data {
					match item {
						tg::Either::Left(output) => {
							output.location = Some(location.clone());
						},
						tg::Either::Right(referent) => {
							referent.options.location = Some(location.clone());
						},
					}
				}
				Ok(output)
			},
		}
	}

	async fn list_tokens_local(
		&self,
		session: &Session,
		arg: tg::token::list::Arg,
	) -> tg::Result<tg::token::list::Output> {
		// Authenticate the principal and parse the arg.
		let principal = Self::token_principal(session, arg.principal).await?;
		let limit = session.parse_page_limit(arg.limit)?;
		let cursor = arg
			.cursor
			.as_deref()
			.map(tangram_server_core::cursor::deserialize::<Cursor>)
			.transpose()?;
		let after = cursor.map(|cursor| match cursor {
			Cursor::V0 { after } => after,
		});

		// Read an extra row to determine whether another page exists.
		let mut rows = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let after = after.clone();
				let principal = principal.clone();
				async move {
					Self::list_tokens_with_transaction(
						transaction,
						&principal,
						after.as_ref(),
						limit + 1,
					)
					.await
				}
				.boxed()
			})
			.await?;

		// Create the continuation cursor.
		let cursor = if u64::try_from(rows.len()).unwrap() > limit {
			rows.pop();
			let cursor = Cursor::V0 {
				after: rows.last().unwrap().id.clone(),
			};
			Some(tangram_server_core::cursor::serialize(&cursor)?)
		} else {
			None
		};

		// Create the output.
		let location = tg::Location::Local(tg::location::Local {
			region: session.server.config.region.clone(),
		});
		let data = rows
			.into_iter()
			.map(|row| {
				let data = tg::token::Data {
					created_at: row.created_at,
					id: row.id,
					principal: principal.clone(),
				};
				let output = tg::token::get::Output {
					data,
					location: Some(location.clone()),
				};
				item(output, arg.expand)
			})
			.collect();
		let output = tg::token::list::Output { cursor, data };

		Ok(output)
	}

	async fn list_tokens_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		principal: &tg::Principal,
		after: Option<&tg::token::Id>,
		limit: u64,
	) -> tg::Result<ControlFlow<Vec<Row>, tangram_server_core::database::Error>> {
		// The empty string sorts before every token ID for the first page.
		let after = after.map_or_default(ToString::to_string);
		let p = transaction.p();
		let statement = formatdoc!(
			r"
				select created_at, id
				from tokens
				where principal = {p}1
					and id > {p}2
				order by id
				limit {p}3;
			"
		);
		let result = transaction
			.query_all_into::<Row>(
				statement.into(),
				db::params![principal.to_string(), after, i64::try_from(limit).unwrap()],
			)
			.await;
		let rows = tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(rows))
	}

	pub(crate) async fn list_tokens_request(
		&self,
		session: &Session,
		request: http::Request<BoxBody>,
	) -> tg::Result<http::Response<BoxBody>> {
		let (arg, _) = request
			.arg()
			.await
			.map_err(|error| tg::error!(!error, "failed to deserialize the arg"))?;
		let arg = arg.unwrap_or_default();
		let output = self.list_tokens(session, arg).await?;
		let body = serde_json::to_vec(&output).unwrap();
		let response = http::Response::builder()
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.body(BoxBody::with_bytes(body))
			.unwrap()
			.boxed_body();

		Ok(response)
	}
}

fn item(output: tg::token::get::Output, expand: bool) -> tg::token::list::Item {
	if expand {
		return tg::Either::Left(output);
	}
	let options = tg::referent::Options {
		location: output.location,
		..Default::default()
	};
	let referent = tg::Referent::new(output.data.id, options);
	tg::Either::Right(referent)
}
