use {
	scylla::errors::{
		ConnectionError, ConnectionPoolError, DbError, ExecutionError, NextPageError, NextRowError,
		PagerExecutionError, RequestAttemptError,
	},
	tangram_client::prelude::*,
};

pub(super) fn execution(error: ExecutionError) -> tg::Error {
	let unavailable = is_unavailable(&error);
	source(error, unavailable)
}

pub(super) fn pager(error: PagerExecutionError) -> tg::Error {
	let unavailable =
		matches!(&error, PagerExecutionError::NextPageError(page) if page_is_unavailable(page));
	source(error, unavailable)
}

pub(super) fn row(error: NextRowError) -> tg::Error {
	let unavailable =
		matches!(&error, NextRowError::NextPageError(page) if page_is_unavailable(page));
	source(error, unavailable)
}

fn page_is_unavailable(error: &NextPageError) -> bool {
	matches!(error, NextPageError::RequestFailure(request) if is_unavailable(&request.clone().into_execution_error()))
}

fn is_unavailable(error: &ExecutionError) -> bool {
	match error {
		ExecutionError::ConnectionPoolError(ConnectionPoolError::Broken {
			last_connection_error,
		}) => match last_connection_error {
			ConnectionError::BrokenConnection(_) | ConnectionError::ConnectTimeout => true,
			ConnectionError::IoError(error) => matches!(
				error.kind(),
				std::io::ErrorKind::ConnectionRefused
					| std::io::ErrorKind::ConnectionReset
					| std::io::ErrorKind::TimedOut
					| std::io::ErrorKind::NetworkUnreachable
					| std::io::ErrorKind::HostUnreachable
			),
			_ => false,
		},
		ExecutionError::ConnectionPoolError(ConnectionPoolError::Initializing)
		| ExecutionError::LastAttemptError(
			RequestAttemptError::BrokenConnectionError(_)
			| RequestAttemptError::DbError(
				DbError::IsBootstrapping | DbError::Overloaded | DbError::Unavailable { .. },
				_,
			),
		) => true,
		_ => false,
	}
}

fn source(error: impl std::error::Error + Send + Sync + 'static, unavailable: bool) -> tg::Error {
	if unavailable {
		return tg::error!(unavailable, !error, "scylla is unavailable");
	}
	tg::Error::from(Box::new(error) as Box<dyn std::error::Error + Send + Sync>)
}

#[cfg(test)]
mod tests {
	use {super::*, scylla::errors::RequestError};

	#[test]
	fn classify_query_and_page_failures() {
		let error = RequestAttemptError::DbError(DbError::Overloaded, String::new());
		assert!(is_unavailable(&ExecutionError::LastAttemptError(
			error.clone()
		)));
		let page = NextPageError::RequestFailure(RequestError::LastAttemptError(error));
		assert_eq!(
			pager(PagerExecutionError::NextPageError(page.clone())).kind(),
			Some(tg::error::Kind::Unavailable)
		);
		assert_eq!(
			row(NextRowError::NextPageError(page)).kind(),
			Some(tg::error::Kind::Unavailable)
		);
		assert!(!is_unavailable(&ExecutionError::EmptyPlan));
		assert!(!is_unavailable(&ExecutionError::LastAttemptError(
			RequestAttemptError::DbError(DbError::Invalid, String::new())
		)));
	}
}
