use {
	super::is_repeatable,
	crate::prelude::*,
	std::{
		sync::{
			Arc,
			atomic::{AtomicUsize, Ordering},
		},
		time::Duration,
	},
	tangram_http::response::{Ext as _, builder::Ext as _},
	tower::util::BoxCloneSyncService,
};

mod frame;

#[test]
fn only_reads_are_repeated_after_a_failure_before_the_response() {
	assert!(is_repeatable(&http::Method::GET));
	assert!(is_repeatable(&http::Method::HEAD));
	assert!(!is_repeatable(&http::Method::POST));
	assert!(!is_repeatable(&http::Method::PUT));
	assert!(!is_repeatable(&http::Method::PATCH));
	assert!(!is_repeatable(&http::Method::DELETE));
}

#[test]
fn compatibility_date_preserves_the_header_value() {
	assert_eq!(
		crate::Client::compatibility_date().to_string(),
		"2026-01-01T00:00:00Z"
	);
}

#[tokio::test]
async fn wait_retries_requests_independently_of_stream_interruptions() -> tg::Result<()> {
	// Allow one request retry per open and two stream interruptions.
	let options = tangram_futures::retry::Options {
		backoff: Duration::ZERO,
		jitter: Duration::ZERO,
		max_retries: 1,
		..Default::default()
	};
	let arg = tg::Arg {
		request_retry: options.clone(),
		stream_retry: tangram_futures::retry::Options {
			max_retries: 2,
			..options
		},
		url: Some("http://localhost".parse().unwrap()),
		..Default::default()
	};
	let mut client = tg::Client::new(arg)?;
	let attempts = Arc::new(AtomicUsize::new(0));
	let calls = attempts.clone();
	let service = tower::service_fn(move |_| {
		let attempt = calls.fetch_add(1, Ordering::Relaxed);
		async move {
			// Lose the first request, open a stream that ends early, and fail both requests to reopen it.
			if attempt != 1 {
				return Err(super::Error::Timeout(tg::error!("the request timed out")));
			}
			let response = http::Response::builder()
				.header(http::header::CONTENT_TYPE, "text/event-stream")
				.empty()
				.unwrap()
				.boxed_body();
			Ok(response)
		}
	});
	Arc::get_mut(&mut client.0).unwrap().service = BoxCloneSyncService::new(service);

	let session = client.session(&client.context);
	let process = tg::Either::Right(tg::process::Id::new());
	let wait = session
		.try_wait_process_future(&process, tg::process::wait::Arg::default())
		.await?
		.unwrap();
	assert_eq!(attempts.load(Ordering::Relaxed), 2);
	assert!(wait.await.is_err());
	assert_eq!(attempts.load(Ordering::Relaxed), 4);

	Ok(())
}

#[tokio::test]
async fn zero_stream_retries_stops_after_the_first_interruption() -> tg::Result<()> {
	let mut arg = tg::Arg {
		url: Some("http://localhost".parse().unwrap()),
		..Default::default()
	};
	arg.stream_retry.max_retries = 0;
	let mut client = tg::Client::new(arg)?;
	let attempts = Arc::new(AtomicUsize::new(0));
	let calls = attempts.clone();
	let service = tower::service_fn(move |_| {
		calls.fetch_add(1, Ordering::Relaxed);
		async move {
			let response = http::Response::builder()
				.header(http::header::CONTENT_TYPE, "text/event-stream")
				.empty()
				.unwrap()
				.boxed_body();
			Ok(response)
		}
	});
	Arc::get_mut(&mut client.0).unwrap().service = BoxCloneSyncService::new(service);

	let session = client.session(&client.context);
	let id = tg::sandbox::Id::new();
	let wait = session
		.try_wait_sandbox_future(&id, tg::sandbox::wait::Arg::default())
		.await?
		.unwrap();
	assert!(wait.await.is_err());
	assert_eq!(attempts.load(Ordering::Relaxed), 1);

	Ok(())
}
