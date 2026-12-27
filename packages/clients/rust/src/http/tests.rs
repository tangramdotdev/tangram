use {
	crate::prelude::*,
	futures::TryStreamExt as _,
	std::{
		sync::{
			Arc, Mutex,
			atomic::{AtomicUsize, Ordering},
		},
		time::Duration,
	},
	tangram_http::{
		request::builder::Ext as _,
		response::{Ext as _, builder::Ext as _},
	},
	tower::util::BoxCloneSyncService,
};

mod frame;

#[tokio::test]
async fn a_request_that_the_server_may_have_processed_is_repeated_only_if_idempotent()
-> tg::Result<()> {
	for (method, idempotent, expected) in [
		(http::Method::DELETE, false, 1),
		(http::Method::GET, false, 3),
		(http::Method::HEAD, false, 3),
		(http::Method::POST, false, 1),
		(http::Method::POST, true, 3),
		(http::Method::PUT, false, 3),
	] {
		let (client, attempts) = client_with_response(|| {
			Err(super::Error::Timeout(tg::error!("the request timed out")))
		})?;
		let session = client.session(&client.context);
		let request = http::Request::builder().method(method).empty().unwrap();
		let result = if idempotent {
			session.send_idempotent(request).await
		} else {
			session.send(request).await
		};
		assert!(result.is_err());
		assert_eq!(attempts.load(Ordering::Relaxed), expected);
	}

	Ok(())
}

#[tokio::test]
async fn an_unavailable_server_is_retried_and_other_errors_are_not() -> tg::Result<()> {
	for (status, expected) in [
		(http::StatusCode::INTERNAL_SERVER_ERROR, 1),
		(http::StatusCode::SERVICE_UNAVAILABLE, 3),
	] {
		let (client, attempts) = client_with_response(move || {
			let response = http::Response::builder()
				.status(status)
				.empty()
				.unwrap()
				.boxed_body();
			Ok(response)
		})?;
		let session = client.session(&client.context);
		let request = http::Request::builder()
			.method(http::Method::POST)
			.empty()
			.unwrap();
		session.send(request).await.ok();
		assert_eq!(attempts.load(Ordering::Relaxed), expected);
	}

	Ok(())
}

#[tokio::test]
async fn a_failure_to_connect_is_retried_for_any_request() -> tg::Result<()> {
	let (client, attempts) = client_with_response(|| {
		Err(super::Error::Connection(tg::error!(
			unavailable,
			"failed to connect"
		)))
	})?;
	let session = client.session(&client.context);
	let request = http::Request::builder()
		.method(http::Method::POST)
		.empty()
		.unwrap();
	assert!(session.send(request).await.is_err());
	assert_eq!(attempts.load(Ordering::Relaxed), 3);

	Ok(())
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

#[tokio::test]
async fn a_blob_read_resumes_after_its_connection_closes() -> tg::Result<()> {
	// Close the connection of the first read after three bytes, and answer the second read with the rest.
	let mut arg = tg::Arg {
		url: Some("http://localhost".parse().unwrap()),
		..Default::default()
	};
	arg.stream_retry.max_retries = 1;
	let mut client = tg::Client::new(arg)?;
	let requests = Arc::new(Mutex::new(Vec::new()));
	let service = tower::service_fn({
		let requests = requests.clone();
		move |request: http::Request<tangram_http::body::Boxed>| {
			let mut requests = requests.lock().unwrap();
			requests.push(request.uri().to_string());
			let first = requests.len() == 1;
			async move {
				let (bytes, position) = if first { ("abc", 0) } else { ("def", 3) };
				let data = hyper::body::Frame::data(bytes::Bytes::from(bytes));
				let last = if first {
					Err(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
				} else {
					let event = tangram_http::sse::Event::new(Some("end"), String::new());
					Ok(hyper::body::Frame::trailers(event.into_trailers().unwrap()))
				};
				let stream = futures::stream::iter([Ok(data), last]);
				let response = http::Response::builder()
					.header("x-tg-position", position)
					.body(tangram_http::body::Boxed::with_stream(stream))
					.unwrap();
				Ok(response)
			}
		}
	});
	Arc::get_mut(&mut client.0).unwrap().service = BoxCloneSyncService::new(service);

	let bytes = bytes::Bytes::from("abcdef");
	let blob = tg::blob::Id::new(&bytes);
	let arg = tg::read::Arg {
		blob: tg::node::Arg::with_node(blob),
		options: tg::read::Options::default(),
	};
	let chunks = client.read(arg).await?.try_collect::<Vec<_>>().await?;
	let output = chunks
		.iter()
		.flat_map(|chunk| chunk.bytes.iter().copied())
		.collect::<Vec<_>>();
	assert_eq!(output, b"abcdef");

	// The second read starts where the first stopped.
	let requests = requests.lock().unwrap();
	assert_eq!(requests.len(), 2);
	assert_ne!(requests[0], requests[1]);
	assert!(requests[1].contains("position"));

	Ok(())
}

/// Create a client that allows two retries at each level and gets each response from the function, and get the number of attempts.
fn client_with_response<F>(response: F) -> tg::Result<(tg::Client, Arc<AtomicUsize>)>
where
	F: Fn() -> Result<http::Response<tangram_http::body::Boxed>, super::Error>
		+ Clone
		+ Send
		+ Sync
		+ 'static,
{
	let options = tangram_futures::retry::Options {
		backoff: Duration::ZERO,
		jitter: Duration::ZERO,
		max_retries: 2,
		..Default::default()
	};
	let arg = tg::Arg {
		request_retry: options.clone(),
		stream_retry: options,
		url: Some("http://localhost".parse().unwrap()),
		..Default::default()
	};
	let mut client = tg::Client::new(arg)?;
	let attempts = Arc::new(AtomicUsize::new(0));
	let calls = attempts.clone();
	let service = tower::service_fn(move |_| {
		calls.fetch_add(1, Ordering::Relaxed);
		let response = response();
		async move { response }
	});
	Arc::get_mut(&mut client.0).unwrap().service = BoxCloneSyncService::new(service);

	Ok((client, attempts))
}
