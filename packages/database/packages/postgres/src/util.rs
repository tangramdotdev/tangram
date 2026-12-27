use tokio_postgres as postgres;

#[must_use]
pub fn error_is_retryable(e: &postgres::Error) -> bool {
	matches!(
		e.code(),
		Some(
			&postgres::error::SqlState::T_R_DEADLOCK_DETECTED
				| &postgres::error::SqlState::T_R_SERIALIZATION_FAILURE
		)
	)
}

/// Classify a connection failure without deciding whether the transaction may be repeated.
#[must_use]
pub fn error_is_unavailable(error: &postgres::Error) -> bool {
	use {
		postgres::error::SqlState,
		std::{error::Error as _, io::ErrorKind},
	};

	if error.is_closed()
		|| matches!(
			error.code(),
			Some(
				&SqlState::ADMIN_SHUTDOWN
					| &SqlState::CANNOT_CONNECT_NOW
					| &SqlState::CRASH_SHUTDOWN
					| &SqlState::TOO_MANY_CONNECTIONS
			)
		) {
		return true;
	}

	let Some(source) = error
		.source()
		.and_then(|source| source.downcast_ref::<std::io::Error>())
	else {
		return false;
	};
	matches!(
		source.kind(),
		ErrorKind::BrokenPipe
			| ErrorKind::ConnectionAborted
			| ErrorKind::ConnectionRefused
			| ErrorKind::ConnectionReset
			| ErrorKind::HostUnreachable
			| ErrorKind::NetworkDown
			| ErrorKind::NetworkUnreachable
			| ErrorKind::NotConnected
			| ErrorKind::TimedOut
			| ErrorKind::UnexpectedEof
	)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_refused_connection_is_unavailable_but_does_not_retry_a_transaction() {
		let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		let address = listener.local_addr().unwrap();
		drop(listener);
		let mut config = postgres::Config::new();
		config.host("127.0.0.1").port(address.port()).user("test");
		let Err(error) = config.connect(postgres::NoTls).await else {
			panic!("expected the connection to be refused");
		};
		assert!(error_is_unavailable(&error));
		assert!(!error_is_retryable(&error));
	}

	#[test]
	fn invalid_configuration_is_permanent() {
		let error = "invalid".parse::<postgres::Config>().unwrap_err();
		assert!(!error_is_unavailable(&error));
	}
}
