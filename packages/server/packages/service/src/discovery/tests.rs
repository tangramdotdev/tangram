use super::{Response, Target};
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
	let (_, second) = super::retry(
		&mut retries,
		Target::One(1),
		|_| std::future::ready(Ok(vec![])),
		|_, id| {
			std::future::ready(Ok(match first.set(id) {
				Ok(()) => Delivery::OwnerLost,
				Err(id) => Delivery::Answered(id),
			}))
		},
	)
	.await
	.unwrap();
	assert_eq!(first.get().unwrap(), &second);
}

#[tokio::test]
async fn silence_does_not_restart_the_operation() {
	let mut retries =
		tangram_futures::retry::Retries::new(tangram_futures::retry::Options::default());
	let calls = std::sync::OnceLock::new();
	let result = super::retry(
		&mut retries,
		Target::Any(0),
		|_| std::future::ready(Ok(vec![1, 2])),
		|_, id| {
			calls.set(id).unwrap();
			std::future::ready(Err::<super::Delivery<()>, _>(tg::error!("unavailable")))
		},
	)
	.await;
	assert!(result.is_err());
}

fn options() -> tangram_futures::retry::Options {
	tangram_futures::retry::Options {
		max_retries: 2,
		backoff: std::time::Duration::ZERO,
		jitter: std::time::Duration::ZERO,
		..Default::default()
	}
}

#[tokio::test]
async fn only_explicit_unavailability_changes_servers() {
	use super::Delivery;
	let calls = std::cell::RefCell::new(Vec::new());
	let result = super::retry(
		&mut tangram_futures::retry::Retries::new(options()),
		Target::Any(1),
		|_| std::future::ready(Ok(vec![1, 2, 3])),
		|server, id| {
			let mut calls = calls.borrow_mut();
			calls.push((server, id));
			std::future::ready(Ok(match calls.len() {
				1 => Delivery::Unavailable,
				2 => Delivery::OwnerLost,
				_ => Delivery::Answered(()),
			}))
		},
	)
	.await
	.unwrap();
	assert_eq!(result, (3, ()));
	let calls = calls.into_inner();
	assert_eq!(calls[0].0, 2);
	assert_eq!(calls[1].0, 3);
	assert_eq!(calls[1], calls[2]);
}

#[tokio::test]
async fn an_empty_or_unavailable_pool_exhausts_the_retry_budget() {
	for servers in [vec![], vec![1, 2]] {
		let calls = std::cell::Cell::new(0);
		let refreshes = std::cell::Cell::new(0);
		let result = super::retry(
			&mut tangram_futures::retry::Retries::new(options()),
			Target::Any(0),
			|refresh| {
				if refresh {
					refreshes.set(refreshes.get() + 1);
				}
				std::future::ready(Ok(servers.clone()))
			},
			|_, _| {
				calls.set(calls.get() + 1);
				std::future::ready(Ok(super::Delivery::<()>::Unavailable))
			},
		)
		.await;
		assert!(result.is_err());
		assert_eq!(calls.get(), if servers.is_empty() { 0 } else { 3 });
		assert_eq!(refreshes.get(), if servers.is_empty() { 2 } else { 1 });
	}
}

#[tokio::test]
async fn a_candidate_can_decline_only_before_accepting() {
	use super::Delivery;
	for accepted in [false, true] {
		let mut retries = tangram_futures::retry::Retries::new(options());
		let calls = std::cell::Cell::new(0);
		let (_, answer) = super::retry(
			&mut retries,
			Target::Candidate(1, || false),
			|_| std::future::ready(Ok(vec![])),
			|_, _| {
				let n = calls.get();
				calls.set(n + 1);
				std::future::ready(Ok(match (accepted, n) {
					(true, 0) => Delivery::OwnerLost,
					(true, 2) => Delivery::Answered(true),
					_ => Delivery::Unavailable,
				}))
			},
		)
		.await
		.unwrap();
		assert_eq!(answer, accepted);
		assert_eq!(calls.get(), if accepted { 3 } else { 1 });
	}
}
