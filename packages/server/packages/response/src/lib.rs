use {
	futures::{FutureExt as _, future::BoxFuture},
	indoc::formatdoc,
	std::{ops::ControlFlow, time::Duration},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_server_core::Session,
	tangram_server_response_core::{Request, Response},
};

#[derive(Clone, Default)]
pub struct Component {}

struct Entry {
	response: Response,
	timestamp: i64,
}

#[derive(db::row::Deserialize)]
struct Row {
	response: String,
	timestamp: i64,
}

struct PutArg<'a> {
	location: &'a str,
	principal: &'a str,
	request: &'a str,
	response: &'a str,
	timestamp: i64,
}

impl Component {
	#[must_use]
	pub fn new() -> Self {
		Self::default()
	}

	async fn try_get_response(
		&self,
		session: &Session,
		location: tg::Location,
		request: &Request,
		time_to_live: tg::response::TimeToLive,
	) -> tg::Result<Option<Response>> {
		let time_to_live = match time_to_live {
			tg::response::TimeToLive::Default => Some(session.server.config.responses.time_to_live),
			tg::response::TimeToLive::Duration(duration) => Some(duration),
			tg::response::TimeToLive::Infinite => None,
		};
		if time_to_live == Some(Duration::ZERO) {
			return Ok(None);
		}
		let Some(entry) = Self::try_get_response_entry(session, location, request).await? else {
			return Ok(None);
		};
		let now = session.server.clock.unix_timestamp();
		let age = u64::try_from((now - entry.timestamp).max(0))
			.map(Duration::from_secs)
			.map_err(|error| tg::error!(!error, "invalid response age"))?;
		if time_to_live.is_some_and(|time_to_live| age >= time_to_live) {
			return Ok(None);
		}
		let response = entry.response;
		if !request.matches_response(&response) {
			return Ok(None);
		}

		Ok(Some(response))
	}

	async fn put_response(
		&self,
		session: &Session,
		location: tg::Location,
		request: &Request,
		response: &Response,
	) -> tg::Result<()> {
		let timestamp = session.server.clock.unix_timestamp();
		Self::put_response_entry(session, location, request, response, timestamp).await
	}

	async fn try_get_response_entry(
		session: &Session,
		location: tg::Location,
		request: &Request,
	) -> tg::Result<Option<Entry>> {
		let request = deser_json::to_string(request)
			.map_err(|error| tg::error!(!error, "failed to serialize the request"))?;
		let principal = session.context.principal.to_string();
		let location = location.without_region().to_string();
		let row = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let location = location.clone();
				let principal = principal.clone();
				let request = request.clone();
				async move {
					Self::try_get_response_entry_with_transaction(
						transaction,
						&location,
						&principal,
						&request,
					)
					.await
				}
				.boxed()
			})
			.await?;
		let Some(row) = row else {
			return Ok(None);
		};
		let Ok(response) = deser_json::from_str(&row.response) else {
			return Ok(None);
		};
		let entry = Entry {
			response,
			timestamp: row.timestamp,
		};

		Ok(Some(entry))
	}

	async fn try_get_response_entry_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		location: &str,
		principal: &str,
		request: &str,
	) -> tg::Result<ControlFlow<Option<Row>, tangram_server_core::database::Error>> {
		let p = transaction.p();
		let statement = formatdoc!(
			"
				select response, timestamp
				from responses
				where location = {p}1 and principal = {p}2 and request = {p}3;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![location, principal, request])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(row))
	}

	async fn put_response_entry(
		session: &Session,
		location: tg::Location,
		request: &Request,
		response: &Response,
		timestamp: i64,
	) -> tg::Result<()> {
		let request = deser_json::to_string(request)
			.map_err(|error| tg::error!(!error, "failed to serialize the request"))?;
		let response = deser_json::to_string(response)
			.map_err(|error| tg::error!(!error, "failed to serialize the response"))?;
		let principal = session.context.principal.to_string();
		let location = location.without_region().to_string();
		session
			.server
			.database
			.run(|transaction| {
				let location = location.clone();
				let principal = principal.clone();
				let request = request.clone();
				let response = response.clone();
				async move {
					let arg = PutArg {
						location: &location,
						principal: &principal,
						request: &request,
						response: &response,
						timestamp,
					};
					Self::put_response_entry_with_transaction(transaction, arg).await
				}
				.boxed()
			})
			.await?;

		Ok(())
	}

	async fn put_response_entry_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		arg: PutArg<'_>,
	) -> tg::Result<ControlFlow<(), tangram_server_core::database::Error>> {
		let PutArg {
			location,
			principal,
			request,
			response,
			timestamp,
		} = arg;
		let p = transaction.p();
		let statement = formatdoc!(
			"
				insert into responses (location, principal, request, response, timestamp)
				values ({p}1, {p}2, {p}3, {p}4, {p}5)
				on conflict (location, principal, request) do update
				set response = excluded.response, timestamp = excluded.timestamp;
			"
		);
		let result = transaction
			.execute(
				statement.into(),
				db::params![location, principal, request, response, timestamp],
			)
			.await;
		tangram_server_core::database::retry!(result, "failed to execute the statement");

		Ok(ControlFlow::Break(()))
	}

	async fn invalidate_responses(&self, session: &Session, location: tg::Location) {
		if let Err(error) = self.delete_responses(session, Some(location.clone())).await {
			tracing::warn!(error = %error.trace(), %location, "failed to invalidate the responses");
		}
	}

	async fn delete_responses(
		&self,
		session: &Session,
		location: Option<tg::Location>,
	) -> tg::Result<u64> {
		let count = session
			.server
			.database
			.run(|transaction| {
				let location = location.clone();
				async move {
					tangram_server_response_core::delete_responses_with_transaction(
						transaction,
						location,
					)
					.await
				}
				.boxed()
			})
			.await?;
		Ok(count)
	}
}

impl tangram_server_core::Component for Component {}

impl tangram_server_core::response::Component for Component {
	fn try_get_response<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		request: &'a Request,
		time_to_live: tg::response::TimeToLive,
	) -> BoxFuture<'a, tg::Result<Option<Response>>> {
		self.try_get_response(session, location, request, time_to_live)
			.boxed()
	}

	fn put_response<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
		request: &'a Request,
		response: &'a Response,
	) -> BoxFuture<'a, tg::Result<()>> {
		self.put_response(session, location, request, response)
			.boxed()
	}

	fn invalidate_responses<'a>(
		&'a self,
		session: &'a Session,
		location: tg::Location,
	) -> BoxFuture<'a, ()> {
		self.invalidate_responses(session, location).boxed()
	}

	fn delete_responses<'a>(
		&'a self,
		session: &'a Session,
		location: Option<tg::Location>,
	) -> BoxFuture<'a, tg::Result<u64>> {
		self.delete_responses(session, location).boxed()
	}
}
