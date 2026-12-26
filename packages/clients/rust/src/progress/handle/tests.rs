use {
	super::Handle,
	crate::prelude::*,
	futures::{FutureExt as _, Stream, StreamExt as _, future},
	std::{pin::pin, time::Duration},
};

const INTERVAL: Duration = Duration::from_secs(60);

#[tokio::test]
async fn an_error_ends_the_stream() {
	let handle = Handle::<u64>::new();
	let stream = handle.stream(INTERVAL);
	handle.log(None, "0".to_owned());
	handle.forward::<()>(Err(tg::error!("failed")));
	handle.log(None, "1".to_owned());
	handle.output(0);
	assert_eq!(collect(stream).await, ["0", "error"]);
	assert_eq!(collect(handle.stream(INTERVAL)).await, ["0", "error"]);
}

#[tokio::test]
async fn a_late_stream_receives_every_event() {
	let handle = Handle::<u64>::new();
	handle.log(None, "0".to_owned());
	handle.log(None, "1".to_owned());
	let mut stream = pin!(handle.stream(INTERVAL));
	assert_eq!(describe(stream.next().await.unwrap()), "0");
	assert_eq!(describe(stream.next().await.unwrap()), "1");
	assert!(stream.next().now_or_never().is_none());
	handle.log(None, "2".to_owned());
	handle.output(3);
	assert_eq!(collect(stream).await, ["2", "output 3"]);
}

#[tokio::test]
async fn a_slow_stream_receives_every_event() {
	let handle = Handle::<u64>::new();
	let stream = handle.stream(INTERVAL);
	let mut expected = Vec::new();
	for index in 0..5000 {
		handle.log(None, index.to_string());
		expected.push(index.to_string());
	}
	handle.output(0);
	expected.push("output 0".to_owned());
	assert_eq!(collect(stream).await, expected);
}

#[tokio::test]
async fn a_stream_created_after_the_output_receives_every_event() {
	let handle = Handle::<u64>::new();
	handle.log(None, "0".to_owned());
	handle.output(1);
	handle.log(None, "2".to_owned());
	let stream = handle.stream(INTERVAL);
	drop(handle);
	assert_eq!(collect(stream).await, ["0", "output 1"]);
}

#[tokio::test]
async fn each_stream_receives_every_event() {
	let handle = Handle::<u64>::new();
	let first = tokio::spawn(collect(handle.stream(INTERVAL)));
	let second = tokio::spawn(collect(handle.stream(INTERVAL)));
	for index in 0..100 {
		handle.log(None, index.to_string());
		tokio::task::yield_now().await;
	}
	handle.output(0);
	let expected = (0..100)
		.map(|index| index.to_string())
		.chain(["output 0".to_owned()])
		.collect::<Vec<_>>();
	let (first, second) = future::try_join(first, second).await.unwrap();
	assert_eq!(first, expected);
	assert_eq!(second, expected);
}

async fn collect(stream: impl Stream<Item = tg::Result<tg::progress::Event<u64>>>) -> Vec<String> {
	stream.map(describe).collect().await
}

fn describe(event: tg::Result<tg::progress::Event<u64>>) -> String {
	match event {
		Ok(tg::progress::Event::Log(log)) => log.message,
		Ok(tg::progress::Event::Output(output)) => format!("output {output}"),
		Ok(event) => panic!("unexpected event: {event:?}"),
		Err(_) => "error".to_owned(),
	}
}
