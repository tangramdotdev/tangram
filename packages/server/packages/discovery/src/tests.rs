use super::Response;
use tangram_client::prelude::*;
#[test]
fn responses_carry_outputs_and_errors() {
	let response = Response::new("1".to_owned(), Ok(2u64));
	assert_eq!(response.output, Some(2));
	assert!(response.error.is_none());
	let source = tg::error!("inner");
	let error = tg::error!(!source, "outer");
	let response = Response::<u64>::new("1".to_owned(), Err(error));
	assert!(response.output.is_none());
	let Some(tg::Either::Left(data)) = response.error else {
		panic!("expected the error data");
	};
	assert_eq!(data.message.as_deref(), Some("outer"));
	assert!(data.source.is_some());
}

#[tokio::test]
async fn retry_keeps_the_operation_id_only_after_owner_loss() {
	use super::Delivery;
	let mut retries = tangram_futures::retry::Retries::new(tangram_futures::retry::Options {
		max_retries: 1,
		backoff: std::time::Duration::ZERO,
		jitter: std::time::Duration::ZERO,
		..Default::default()
	});
	let first = std::sync::OnceLock::new();
	let second = super::retry_to(&mut retries, |id| {
		std::future::ready(Ok(match first.set(id) {
			Ok(()) => Delivery::OwnerLost,
			Err(id) => Delivery::Answered(id),
		}))
	})
	.await
	.unwrap();
	assert_eq!(first.get().unwrap(), &second);
}

#[tokio::test]
async fn silence_does_not_restart_the_operation() {
	let mut retries =
		tangram_futures::retry::Retries::new(tangram_futures::retry::Options::default());
	let calls = std::sync::OnceLock::new();
	let result = super::retry_to::<(), _, _>(&mut retries, |id| {
		calls.set(id).unwrap();
		std::future::ready(Err(tg::error!("unavailable")))
	})
	.await;
	assert!(result.is_err());
}
