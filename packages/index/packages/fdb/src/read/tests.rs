use {super::Index, tangram_index::read::Request};

#[tokio::test]
async fn requests_are_taken_up_to_the_batch_size_until_they_end() {
	let (sender, receiver) = super::channel(5);
	for _ in 0..5 {
		let (response, _) = tokio::sync::oneshot::channel();
		sender
			.send((Request::GetTransactionId, response))
			.await
			.unwrap();
	}
	drop(sender);
	let mut sizes = Vec::new();
	while let Some(requests) = Index::take_read_requests(&receiver, 2).await {
		sizes.push(requests.len());
	}
	assert_eq!(sizes, [2, 2, 1]);
}

#[tokio::test]
async fn a_paused_sender_does_not_block_unrelated_reads() {
	let (sender, receiver) = super::channel(1);
	let request = || (Request::GetIndexers, tokio::sync::oneshot::channel().0);
	sender.try_send(request()).unwrap();

	// Leave a second caller suspended while the worker drains the queue.
	let paused = sender.send(request());
	tokio::pin!(paused);
	assert!(futures::poll!(&mut paused).is_pending());
	assert_eq!(
		Index::take_read_requests(&receiver, 1).await.unwrap().len(),
		1
	);

	// An unrelated caller must be able to use the empty queue.
	assert!(sender.try_send(request()).is_ok());
	assert_eq!(
		Index::take_read_requests(&receiver, 1).await.unwrap().len(),
		1
	);
	paused.await.unwrap();
}
