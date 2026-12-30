use {super::start, tangram_client::prelude::*};

#[tokio::test]
async fn publication_is_immutable_and_does_not_imply_success() {
	let (mut producer, process) = start();
	let wait = process.wait_for_output("metadata");
	tokio::pin!(wait);
	assert!(futures::poll!(&mut wait).is_pending());
	let metadata = tg::Artifact::from(tg::File::from("metadata"));
	producer.publish("metadata", metadata.clone()).unwrap();
	producer.publish("metadata", metadata.clone()).unwrap();
	let replacement = tg::File::from("replacement");
	assert!(producer.publish("metadata", replacement.into()).is_err());

	// Read the published file before the producer fails.
	let file = wait.await.unwrap().unwrap();
	assert_eq!(file.id(), metadata.id());
	producer.finish(outcome(17));
	assert_eq!(process.wait().await.unwrap().exit, 17);
	assert!(process.wait().await.unwrap().into_output().is_err());
}

#[tokio::test]
async fn completion_releases_waiters_for_unpublished_outputs() {
	let (producer, process) = start();
	let wait = process.wait_for_output("metadata");
	tokio::pin!(wait);
	assert!(futures::poll!(&mut wait).is_pending());
	producer.finish(outcome(0));
	assert!(wait.await.unwrap().is_none());
	assert!(process.wait().await.unwrap().into_output().is_ok());
}

#[tokio::test]
async fn a_late_subscriber_can_read_a_published_output() {
	let (mut producer, process) = start();
	let file = tg::Artifact::from(tg::File::from("metadata"));
	producer.publish("metadata", file.clone()).unwrap();
	producer.finish(outcome(0));
	let result = process.wait_for_output("metadata").await.unwrap().unwrap();
	assert_eq!(result.id(), file.id());
	assert!(process.wait_for_output("other").await.unwrap().is_none());
}

#[tokio::test]
async fn disconnect_does_not_look_like_completion() {
	let (producer, process) = start();
	drop(producer);
	assert!(process.wait_for_output("metadata").await.is_err());
	assert!(process.wait().await.is_err());
}

fn outcome(exit: u8) -> tg::process::Outcome {
	tg::process::Outcome {
		checksum: None,
		error: None,
		exit,
		output: None,
	}
}
