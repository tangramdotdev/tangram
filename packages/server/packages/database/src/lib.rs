use {
	futures::{Stream, StreamExt as _, future::BoxFuture},
	num::ToPrimitive as _,
	std::{borrow::Cow, ops::ControlFlow},
	tangram_client as tg,
	tangram_database::{self as db, Database as _, Error as _, Transaction as _},
};

mod retry;

pub use retry::retry;

pub mod index;
#[cfg(feature = "sqlite")]
pub mod sqlite;
#[cfg(feature = "turso")]
pub mod turso;

#[derive(
	Debug,
	derive_more::Display,
	derive_more::Error,
	derive_more::From,
	derive_more::IsVariant,
	derive_more::TryUnwrap,
	derive_more::Unwrap,
)]
#[unwrap(ref)]
pub enum Error {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::Error),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::Error),

	#[cfg(feature = "turso")]
	Turso(tangram_database_turso::Error),

	Other(Box<dyn std::error::Error + Send + Sync>),
}

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Database {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::Database),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::Database),

	#[cfg(feature = "turso")]
	Turso(tangram_database_turso::Database),
}

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum DatabaseOptions {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::DatabaseOptions),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::DatabaseOptions),

	#[cfg(feature = "turso")]
	Turso(tangram_database_turso::DatabaseOptions),
}

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Connection {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::Guard),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::Guard),

	#[cfg(feature = "turso")]
	Turso(tangram_database_turso::Guard),
}

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum ConnectionOptions {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::ConnectionOptions),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::ConnectionOptions),
}

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Transaction<'a> {
	#[cfg(feature = "postgres")]
	Postgres(tangram_database_postgres::Transaction<'a>),

	#[cfg(feature = "sqlite")]
	Sqlite(tangram_database_sqlite::Transaction<'a>),

	#[cfg(feature = "turso")]
	Turso(tangram_database_turso::Transaction<'a>),
}

impl Error {
	/// Preserve unavailability as a cause so only the caller can authorize replay.
	#[doc(hidden)]
	#[must_use]
	pub fn into_source(self) -> tg::Error {
		#[cfg(feature = "postgres")]
		if let Self::Postgres(tangram_database_postgres::Error::Postgres(error)) = &self
			&& tangram_database_postgres::util::error_is_unavailable(error)
		{
			let error = self;
			return tg::error!(unavailable, !error, "postgres is unavailable");
		}
		tg::Error::from(Box::new(self) as Box<dyn std::error::Error + Send + Sync>)
	}
}

impl Database {
	pub async fn run<F, T, E>(&self, f: F) -> tg::Result<T>
	where
		for<'a, 'b> F: Fn(&'a Transaction<'b>) -> BoxFuture<'a, std::result::Result<ControlFlow<T, Error>, E>>
			+ Sync,
		T: Send + 'static,
		E: Into<Error> + Send + 'static,
	{
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		self.run_with_options(options, f).await
	}

	pub async fn run_with_options<F, T, E>(
		&self,
		connection_options: db::ConnectionOptions,
		f: F,
	) -> tg::Result<T>
	where
		for<'a, 'b> F: Fn(&'a Transaction<'b>) -> BoxFuture<'a, std::result::Result<ControlFlow<T, Error>, E>>
			+ Sync,
		T: Send + 'static,
		E: Into<Error> + Send + 'static,
	{
		let options = match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(database) => database.retry(),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(database) => database.retry(),
			#[cfg(feature = "turso")]
			Self::Turso(database) => database.retry(),
		};
		tangram_futures::retry::retry(&options, || async {
			let connection_options = connection_options.clone();
			match self {
				#[cfg(feature = "postgres")]
				Self::Postgres(database) => {
					let result =
						db::Database::connection_with_options(database, connection_options.clone())
							.await
							.map_err(Error::Postgres);
					let mut connection = match result {
						Ok(connection) => connection,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let result = db::Connection::transaction(&mut connection)
						.await
						.map_err(Error::Postgres);
					let inner = match result {
						Ok(transaction) => transaction,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let transaction = Transaction::Postgres(inner);
					let value = match f(&transaction).await {
						Ok(ControlFlow::Break(value)) => value,
						Ok(ControlFlow::Continue(error)) => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error.into()),
					};
					let result = transaction.commit().await;
					match result {
						Ok(()) => Ok(ControlFlow::Break(value)),
						Err(error) if error.is_retry() => Ok(ControlFlow::Continue(error)),
						Err(error) => Err(error),
					}
				},
				#[cfg(feature = "sqlite")]
				Self::Sqlite(database) => {
					let result =
						db::Database::connection_with_options(database, connection_options.clone())
							.await
							.map_err(Error::Sqlite);
					let mut connection = match result {
						Ok(connection) => connection,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let result = db::Connection::transaction(&mut connection)
						.await
						.map_err(Error::Sqlite);
					let inner = match result {
						Ok(transaction) => transaction,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let transaction = Transaction::Sqlite(inner);
					let value = match f(&transaction).await {
						Ok(ControlFlow::Break(value)) => value,
						Ok(ControlFlow::Continue(error)) => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error.into()),
					};
					let result = transaction.commit().await;
					match result {
						Ok(()) => Ok(ControlFlow::Break(value)),
						Err(error) if error.is_retry() => Ok(ControlFlow::Continue(error)),
						Err(error) => Err(error),
					}
				},
				#[cfg(feature = "turso")]
				Self::Turso(database) => {
					let result =
						db::Database::connection_with_options(database, connection_options)
							.await
							.map_err(Error::Turso);
					let mut connection = match result {
						Ok(connection) => connection,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let result = db::Connection::transaction(&mut connection)
						.await
						.map_err(Error::Turso);
					let inner = match result {
						Ok(transaction) => transaction,
						Err(error) if error.is_retry() => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error),
					};
					let transaction = Transaction::Turso(inner);
					let value = match f(&transaction).await {
						Ok(ControlFlow::Break(value)) => value,
						Ok(ControlFlow::Continue(error)) => {
							return Ok(ControlFlow::Continue(error));
						},
						Err(error) => return Err(error.into()),
					};
					let result = transaction.commit().await;
					match result {
						Ok(()) => Ok(ControlFlow::Break(value)),
						Err(error) if error.is_retry() => Ok(ControlFlow::Continue(error)),
						Err(error) => Err(error),
					}
				},
			}
		})
		.await
		.map_err(Error::into_source)
		.map_err(|error| tg::error!(!error, "database error"))
	}

	#[must_use]
	pub fn health(&self) -> tg::health::Database {
		let (available_connections, read_available_connections, write_available_connections) =
			match self {
				#[cfg(feature = "postgres")]
				Self::Postgres(database) => {
					let read = database.read_pool().available().to_u64().unwrap();
					let write = database.write_pool().available().to_u64().unwrap();
					(read + write, Some(read), Some(write))
				},
				#[cfg(feature = "sqlite")]
				Self::Sqlite(database) => {
					let read = database.read_pool().available().to_u64().unwrap();
					let write = database.write_pool().available().to_u64().unwrap();
					(read + write, Some(read), Some(write))
				},
				#[cfg(feature = "turso")]
				Self::Turso(database) => (database.pool().available().to_u64().unwrap(), None, None),
			};

		tg::health::Database {
			available_connections,
			read_available_connections,
			write_available_connections,
		}
	}
}

impl db::Error for Error {
	fn is_retry(&self) -> bool {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(e) => e.is_retry(),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(e) => e.is_retry(),
			#[cfg(feature = "turso")]
			Self::Turso(e) => e.is_retry(),
			Self::Other(_) => false,
		}
	}

	fn other(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
		Self::Other(error.into())
	}
}

impl From<tg::Error> for Error {
	fn from(error: tg::Error) -> Self {
		Self::Other(Box::new(error))
	}
}

impl db::Database for Database {
	type Error = Error;

	type Connection = Connection;

	async fn connection_with_options(
		&self,
		options: db::ConnectionOptions,
	) -> std::result::Result<Self::Connection, Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => {
				let connection = s
					.connection_with_options(options)
					.await
					.map_err(Error::Postgres)?;
				Ok(Connection::Postgres(connection))
			},
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => {
				let connection = s
					.connection_with_options(options)
					.await
					.map_err(Error::Sqlite)?;
				Ok(Connection::Sqlite(connection))
			},
			#[cfg(feature = "turso")]
			Self::Turso(s) => {
				let connection = s
					.connection_with_options(options)
					.await
					.map_err(Error::Turso)?;
				Ok(Connection::Turso(connection))
			},
		}
	}

	async fn sync(&self) -> std::result::Result<(), Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.sync().await.map_err(Error::Postgres),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.sync().await.map_err(Error::Sqlite),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.sync().await.map_err(Error::Turso),
		}
	}

	fn retry(&self) -> tangram_futures::retry::Options {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.retry(),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.retry(),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.retry(),
		}
	}
}

impl db::Connection for Connection {
	type Error = Error;

	type Transaction<'a> = Transaction<'a>;

	async fn transaction(&mut self) -> std::result::Result<Self::Transaction<'_>, Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => {
				let transaction = s.transaction().await.map_err(Error::Postgres)?;
				Ok(Transaction::Postgres(transaction))
			},
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => {
				let transaction = s.transaction().await.map_err(Error::Sqlite)?;
				Ok(Transaction::Sqlite(transaction))
			},
			#[cfg(feature = "turso")]
			Self::Turso(s) => {
				let transaction = s.transaction().await.map_err(Error::Turso)?;
				Ok(Transaction::Turso(transaction))
			},
		}
	}
}

impl db::Transaction for Transaction<'_> {
	type Error = Error;

	async fn rollback(self) -> std::result::Result<(), Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.rollback().await.map_err(Error::Postgres),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.rollback().await.map_err(Error::Sqlite),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.rollback().await.map_err(Error::Turso),
		}
	}

	async fn commit(self) -> std::result::Result<(), Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.commit().await.map_err(Error::Postgres),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.commit().await.map_err(Error::Sqlite),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.commit().await.map_err(Error::Turso),
		}
	}
}

impl db::Query for Connection {
	type Error = Error;

	fn p(&self) -> &'static str {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.p(),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.p(),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.p(),
		}
	}

	async fn execute(
		&self,
		statement: Cow<'static, str>,
		params: Vec<db::Value>,
	) -> std::result::Result<u64, Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.execute(statement, params).await.map_err(Error::Postgres),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.execute(statement, params).await.map_err(Error::Sqlite),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.execute(statement, params).await.map_err(Error::Turso),
		}
	}

	async fn query(
		&self,
		statement: Cow<'static, str>,
		params: Vec<db::Value>,
	) -> std::result::Result<impl Stream<Item = std::result::Result<db::Row, Error>> + Send, Error>
	{
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Postgres)?;
				Ok(stream.map(|result| result.map_err(Error::Postgres)).boxed())
			},
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Sqlite)?;
				Ok(stream.map(|result| result.map_err(Error::Sqlite)).boxed())
			},
			#[cfg(feature = "turso")]
			Self::Turso(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Turso)?;
				Ok(stream.map(|result| result.map_err(Error::Turso)).boxed())
			},
		}
	}
}

impl db::Query for Transaction<'_> {
	type Error = Error;

	fn p(&self) -> &'static str {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.p(),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.p(),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.p(),
		}
	}

	async fn execute(
		&self,
		statement: Cow<'static, str>,
		params: Vec<db::Value>,
	) -> std::result::Result<u64, Error> {
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => s.execute(statement, params).await.map_err(Error::Postgres),
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => s.execute(statement, params).await.map_err(Error::Sqlite),
			#[cfg(feature = "turso")]
			Self::Turso(s) => s.execute(statement, params).await.map_err(Error::Turso),
		}
	}

	async fn query(
		&self,
		statement: Cow<'static, str>,
		params: Vec<db::Value>,
	) -> std::result::Result<impl Stream<Item = std::result::Result<db::Row, Error>> + Send, Error>
	{
		match self {
			#[cfg(feature = "postgres")]
			Self::Postgres(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Postgres)?;
				Ok(stream.map(|result| result.map_err(Error::Postgres)).boxed())
			},
			#[cfg(feature = "sqlite")]
			Self::Sqlite(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Sqlite)?;
				Ok(stream.map(|result| result.map_err(Error::Sqlite)).boxed())
			},
			#[cfg(feature = "turso")]
			Self::Turso(s) => {
				let stream = s.query(statement, params).await.map_err(Error::Turso)?;
				Ok(stream.map(|result| result.map_err(Error::Turso)).boxed())
			},
		}
	}
}
