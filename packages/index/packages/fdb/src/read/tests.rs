use {super::Index, tangram_index::read::Request};

#[tokio::test]
async fn requests_are_taken_up_to_the_batch_size_until_they_end() {
	let (sender, receiver) = tokio::sync::mpsc::channel(5);
	for _ in 0..5 {
		let (response, _) = tokio::sync::oneshot::channel();
		sender
			.send((Request::GetTransactionId, response))
			.await
			.unwrap();
	}
	drop(sender);
	let receiver = tokio::sync::Mutex::new(receiver);
	let mut sizes = Vec::new();
	while let Some(requests) = Index::take_read_requests(&receiver, 2).await {
		sizes.push(requests.len());
	}
	assert_eq!(sizes, [2, 2, 1]);
}
