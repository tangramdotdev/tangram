use {crate::Cache, bytes::Bytes, tangram_cache::index, tangram_client::prelude::*};

#[test]
fn index() {
	let cache = Cache::new();
	let queue = index::queue::Id {
		indexer: tg::indexer::Id::new(),
		priority: false,
	};
	let item = index::queue::Item {
		queue: queue.clone(),
		payload: Bytes::from_static(b"payload"),
		sequence: 42,
	};
	let arg = index::queue::put::Arg { item: item.clone() };
	cache.put_index_queue_item(arg);
	let arg = index::queue::get::Arg {
		queue: queue.clone(),
		sequence: 42,
	};
	assert_eq!(cache.try_get_index_queue_item(arg), Some(item.clone()));
	let arg = index::queue::get::batch::Arg {
		queue: queue.clone(),
		sequence_end: 43,
		sequence_start: 42,
	};
	assert_eq!(cache.get_index_queue_items(arg), vec![item]);
	let arg = index::queue::delete::batch::Arg {
		queue: queue.clone(),
		sequences: vec![42],
	};
	cache.delete_index_queue_item_batch(arg);
	let arg = index::queue::get::Arg {
		queue,
		sequence: 42,
	};
	assert!(cache.try_get_index_queue_item(arg).is_none());
}

#[test]
fn deletes_a_range_of_items() {
	let cache = Cache::new();
	let queue = index::queue::Id {
		indexer: tg::indexer::Id::new(),
		priority: false,
	};
	for sequence in 0..5 {
		let item = index::queue::Item {
			queue: queue.clone(),
			payload: Bytes::from_static(b"payload"),
			sequence,
		};
		let arg = index::queue::put::Arg { item };
		cache.put_index_queue_item(arg);
	}
	let arg = index::queue::delete::range::Arg {
		queue: queue.clone(),
		sequence_end: 4,
		sequence_start: 1,
	};
	cache.delete_index_queue_item_range(arg);
	let arg = index::queue::get::batch::Arg {
		queue,
		sequence_end: 5,
		sequence_start: 0,
	};
	let sequences = cache
		.get_index_queue_items(arg)
		.into_iter()
		.map(|item| item.sequence)
		.collect::<Vec<_>>();
	assert_eq!(sequences, vec![0, 4]);
}
