use tangram_client::prelude::*;

#[tokio::test]
async fn lifecycle() {
	let (_directory, index) = super::new_index();
	let id = tg::indexer::Id::new();
	let indexer = tangram_index::indexer::Indexer::new(id.clone());
	let arg = tangram_index::indexer::put::Arg { indexer };
	index.put_indexer(arg).await.unwrap();

	let values = [
		tangram_index::indexer::update::Value::ArchiveReadSequence(1),
		tangram_index::indexer::update::Value::ArchiveWriteSequence(2),
		tangram_index::indexer::update::Value::IndexReadSequence(3),
		tangram_index::indexer::update::Value::PriorityReadSequence(5),
		tangram_index::indexer::update::Value::IndexWriteSequence(4),
		tangram_index::indexer::update::Value::PriorityWriteSequence(6),
	];
	for value in values {
		let arg = tangram_index::indexer::update::Arg {
			id: id.clone(),
			value,
		};
		index.update_indexer(arg).await.unwrap();
	}

	let arg = tangram_index::indexer::get::Arg { id: id.clone() };
	let indexer = index.try_get_indexer(arg).await.unwrap().unwrap();
	assert_eq!(indexer.archive_read_sequence, 1);
	assert_eq!(indexer.archive_write_sequence, 2);
	assert_eq!(indexer.index_read_sequence, 3);
	assert_eq!(indexer.priority_read_sequence, 5);
	assert_eq!(indexer.index_write_sequence, 4);
	assert_eq!(indexer.priority_write_sequence, 6);
	assert_eq!(index.get_indexers().await.unwrap(), vec![indexer]);
}
