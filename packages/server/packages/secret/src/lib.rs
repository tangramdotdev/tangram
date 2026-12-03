use {
	self::cipher::Cipher,
	futures::{FutureExt as _, future::BoxFuture},
	indoc::formatdoc,
	std::{ops::ControlFlow, sync::Arc},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
	tangram_http::body::Boxed as BoxBody,
	tangram_server_core::Session,
};

mod cipher;
mod create;
mod delete;
mod get;
mod read;
mod write;

/// The component.
#[derive(Clone)]
pub struct Component(Arc<State>);

pub struct State {
	cipher: Cipher,
}

/// A secret's stored data and sealed value.
struct Record {
	data: tg::secret::Data,
	sealed: cipher::Sealed,
}

impl Component {
	pub fn new(arg: &tangram_server_core::component::Arg<'_>) -> tg::Result<Self> {
		let cipher = Cipher::new(&arg.config.secrets)?;
		let state = State { cipher };
		Ok(Self(Arc::new(state)))
	}

	/// Resolve a selector to the secret's ID and location, as a named node is resolved, which authorizes the session's principal to read it.
	async fn try_resolve_secret(
		session: &Session,
		secret: &tg::secret::Selector,
		location: Option<&tg::location::Arg>,
		tokens: &tg::authorization::Tokens,
	) -> tg::Result<Option<(tg::secret::Id, tg::Location, tg::authorization::Tokens)>> {
		let selector = match secret {
			tg::Selector::Id(id) => tg::Selector::Id(id.clone().into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier.clone()),
		};
		let Some(output) = session
			.server
			.components
			.get
			.try_get_with_selector(
				session,
				&selector,
				location,
				tokens,
				false,
				tg::remote::cache::TimeToLive::default(),
			)
			.await?
		else {
			return Ok(None);
		};
		let tg::get::Node::Id(id) = output.referent.node else {
			return Err(tg::error!("expected an ID"));
		};
		let Ok(id) = tg::secret::Id::try_from(id) else {
			return Ok(None);
		};
		let location = output
			.referent
			.options
			.location
			.ok_or_else(|| tg::error!("expected a location"))?;
		let tokens = output.referent.options.tokens;
		let output = (id, location, tokens);
		Ok(Some(output))
	}

	/// Resolve a selector to the secret's ID and specifier in this server's database.
	async fn try_resolve_secret_local(
		session: &Session,
		secret: &tg::secret::Selector,
	) -> tg::Result<Option<(tg::secret::Id, tg::Specifier)>> {
		let selector = match secret {
			tg::Selector::Id(id) => tg::Selector::Id(id.clone().into()),
			tg::Selector::Specifier(specifier) => tg::Selector::Specifier(specifier.clone()),
		};
		let Some((id, specifier)) = session
			.server
			.components
			.node
			.try_resolve_named_node(session, &selector)
			.await?
		else {
			return Ok(None);
		};
		let Ok(id) = tg::secret::Id::try_from(id) else {
			return Ok(None);
		};
		let output = (id, specifier);
		Ok(Some(output))
	}

	/// Get the remote that is the home of the session's process, at which the process reads its secrets.
	async fn try_get_process_remote(session: &Session) -> tg::Result<Option<String>> {
		let tg::Principal::Process(id) = &session.context.principal else {
			return Ok(None);
		};
		let process = session
			.server
			.components
			.authentication
			.try_get_authenticated_process(session, id)
			.await?;
		let Some(tg::Location::Remote(remote)) = process.and_then(|process| process.location)
		else {
			return Ok(None);
		};
		let remote = remote.name;
		Ok(Some(remote))
	}

	/// Create a session for the principal that reads a secret, which is the owner for a process or a sandbox, as remote gets and lists resolve it.
	async fn reader_session(session: &Session) -> tg::Result<Session> {
		let principal = session
			.server
			.components
			.remote
			.try_resolve_remote_context_principal(session, &session.context.principal)
			.await?
			.ok_or_else(|| tg::error!("failed to resolve the owner of the process"))?;
		let context = tangram_server_core::context::Context {
			origin: tangram_server_core::context::Origin::Host,
			principal,
			process: None,
			sandbox: None,
			token: None,
			..session.context.clone()
		};
		let session = session.server.session(&context);
		Ok(session)
	}

	pub(crate) fn open_secret(
		&self,
		id: &tg::secret::Id,
		key: Option<String>,
		value: String,
	) -> tg::Result<String> {
		let sealed = cipher::Sealed { key, value };
		self.0.cipher.open(id, sealed)
	}

	pub(crate) fn seal_secret(
		&self,
		id: &tg::secret::Id,
		value: &str,
	) -> tg::Result<(Option<String>, String)> {
		let sealed = self.0.cipher.seal(id, value)?;
		Ok((sealed.key, sealed.value))
	}

	pub(crate) async fn try_get_secret_with_transaction(
		&self,
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::secret::Id,
	) -> tg::Result<
		ControlFlow<Option<(tg::secret::Data, String)>, tangram_server_core::database::Error>,
	> {
		let record = match Self::try_get_secret_record_with_transaction(transaction, id).await? {
			ControlFlow::Break(record) => record,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let output = record
			.map(|record| {
				let value = self.0.cipher.open(id, record.sealed)?;
				Ok::<_, tg::Error>((record.data, value))
			})
			.transpose()?;

		Ok(ControlFlow::Break(output))
	}

	async fn try_get_secret_record(
		session: &Session,
		id: &tg::secret::Id,
	) -> tg::Result<Option<Record>> {
		let id = id.clone();
		let record = session
			.server
			.database
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let id = id.clone();
				async move { Self::try_get_secret_record_with_transaction(transaction, &id).await }
					.boxed()
			})
			.await?;
		Ok(record)
	}

	async fn try_get_secret_record_with_transaction(
		transaction: &tangram_server_core::database::Transaction<'_>,
		id: &tg::secret::Id,
	) -> tg::Result<ControlFlow<Option<Record>, tangram_server_core::database::Error>> {
		#[derive(db::row::Deserialize)]
		struct Row {
			key: Option<String>,

			name: String,

			#[tangram_database(as = "Option<db::value::FromStr>")]
			parent: Option<tg::Id>,

			#[tangram_database(as = "db::value::FromStr")]
			specifier: tg::Specifier,

			value: String,
		}

		let p = transaction.p();
		let statement = formatdoc!(
			"
				select secrets.key, secrets.name, secrets.parent, specifiers.specifier, secrets.value
				from secrets
				join specifiers on specifiers.id = secrets.id
				where secrets.id = {p}1;
			"
		);
		let result = transaction
			.query_optional_into::<Row>(statement.into(), db::params![id.to_string()])
			.await;
		let row = tangram_server_core::database::retry!(result, "failed to get the secret");
		let record = row.map(|row| {
			let data = tg::secret::Data {
				id: id.clone(),
				name: row.name,
				parent: row.parent,
				specifier: row.specifier,
			};
			let sealed = cipher::Sealed {
				key: row.key,
				value: row.value,
			};
			Record { data, sealed }
		});

		Ok(ControlFlow::Break(record))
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
			(http::Method::POST, ["secrets"]) => self.create_secret_request(session, request).await,
			(http::Method::GET, ["secrets", secret]) => {
				self.try_get_secret_request(session, request, secret).await
			},
			(http::Method::DELETE, ["secrets", secret]) => {
				self.try_delete_secret_request(session, request, secret)
					.await
			},
			(http::Method::POST, ["secrets", secret, "read"]) => {
				self.try_read_secret_request(session, request, secret).await
			},
			(http::Method::POST, ["secrets", secret, "write"]) => {
				self.try_write_secret_request(session, request, secret)
					.await
			},
			(_, _) => Ok(tangram_server_core::http::not_found()),
		}
	}
}

impl tangram_server_core::component::Lifecycle for Component {}

impl tangram_server_core::secret::Component for Component {
	fn create_secret<'a>(
		&'a self,
		session: &'a Session,
		arg: tg::secret::create::Arg,
	) -> BoxFuture<'a, tg::Result<tg::secret::create::Output>> {
		self.create_secret(session, arg).boxed()
	}

	fn try_get_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::get::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::get::Output>>> {
		self.try_get_secret(session, secret, arg).boxed()
	}

	fn try_read_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::read::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::read::Output>>> {
		self.try_read_secret(session, secret, arg).boxed()
	}

	fn try_write_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::write::Arg,
	) -> BoxFuture<'a, tg::Result<Option<tg::secret::write::Output>>> {
		self.try_write_secret(session, secret, arg).boxed()
	}

	fn try_delete_secret<'a>(
		&'a self,
		session: &'a Session,
		secret: &'a tg::secret::Selector,
		arg: tg::secret::delete::Arg,
	) -> BoxFuture<'a, tg::Result<Option<()>>> {
		self.try_delete_secret(session, secret, arg).boxed()
	}

	fn request<'a>(
		&'a self,
		session: &'a Session,
		request: http::Request<BoxBody>,
	) -> BoxFuture<'a, tg::Result<http::Response<BoxBody>>> {
		self.request(session, request).boxed()
	}

	fn open_secret(
		&self,
		id: &tg::secret::Id,
		key: Option<String>,
		value: String,
	) -> tg::Result<String> {
		self.open_secret(id, key, value)
	}

	fn seal_secret(
		&self,
		id: &tg::secret::Id,
		value: &str,
	) -> tg::Result<(Option<String>, String)> {
		self.seal_secret(id, value)
	}

	fn try_get_secret_with_transaction<'a>(
		&'a self,
		transaction: &'a tangram_server_core::database::Transaction<'_>,
		id: &'a tg::secret::Id,
	) -> BoxFuture<
		'a,
		tg::Result<
			ControlFlow<Option<(tg::secret::Data, String)>, tangram_server_core::database::Error>,
		>,
	> {
		self.try_get_secret_with_transaction(transaction, id)
			.boxed()
	}
}

/// Compute the checksum of a secret's value with an algorithm.
fn checksum(value: &str, algorithm: tg::checksum::Algorithm) -> tg::Checksum {
	let mut writer = tg::checksum::Writer::new(algorithm);
	writer.update(value.as_bytes());
	writer.finalize()
}

/// Verify that a secret's value has the expected checksum, without revealing the actual checksum.
fn verify_checksum(id: &tg::secret::Id, value: &str, expected: &tg::Checksum) -> tg::Result<()> {
	if expected.is_any() {
		return Err(tg::error!(secret = %id, "a secret's checksum must not be any"));
	}
	let actual = checksum(value, expected.algorithm());
	if !actual.constant_time_eq(expected) {
		return Err(tg::error!(secret = %id, %expected, "the secret's checksum does not match"));
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn verify_checksum_matches_and_rejects_mismatches() {
		let id = tg::secret::Id::new();
		let expected = checksum("super-secret", tg::checksum::Algorithm::Blake3);
		verify_checksum(&id, "super-secret", &expected).unwrap();

		let error = verify_checksum(&id, "wrong-secret", &expected).unwrap_err();
		assert_eq!(error.to_string(), "the secret's checksum does not match");

		let any: tg::Checksum = "blake3:any".parse().unwrap();
		let error = verify_checksum(&id, "super-secret", &any).unwrap_err();
		assert_eq!(error.to_string(), "a secret's checksum must not be any");

		let none: tg::Checksum = "blake3:none".parse().unwrap();
		let error = verify_checksum(&id, "super-secret", &none).unwrap_err();
		assert_eq!(error.to_string(), "the secret's checksum does not match");
	}
}
