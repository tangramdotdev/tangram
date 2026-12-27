#[cfg(test)]
mod tests;

/// The failure to read a body whose connection closed unexpectedly, which is a transport error.
#[derive(Debug, derive_more::Display, derive_more::Error)]
#[display("the connection closed unexpectedly")]
pub struct ConnectionClosed(#[error(source)] std::io::Error);

impl ConnectionClosed {
	#[must_use]
	pub fn new(error: std::io::Error) -> Self {
		Self(error)
	}
}

/// Determine whether an error proves that the server did not process the request, so that the request can be sent again even if it is not idempotent.
#[must_use]
pub fn is_unprocessed(error: &(dyn std::error::Error + 'static)) -> bool {
	let mut current = Some(error);
	while let Some(error) = current {
		if let Some(error) = error.downcast_ref::<h2::Error>()
			&& error.is_remote()
			&& ((error.is_go_away() && error.reason() == Some(h2::Reason::NO_ERROR))
				|| (error.is_reset() && error.reason() == Some(h2::Reason::REFUSED_STREAM)))
		{
			return true;
		}
		if let Some(error) = error.downcast_ref::<hyper::Error>()
			&& (error.is_closed() || error.is_canceled())
		{
			return true;
		}
		current = error.source();
	}
	false
}
