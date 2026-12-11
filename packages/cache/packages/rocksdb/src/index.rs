use {
	crate::{Cache, Key},
	foundationdb_tuple::{self as fdbt, TuplePack as _},
	std::ops::Bound,
	tangram_cache::index,
	tangram_client::prelude::*,
};

impl Cache {
	pub async fn delete_index_queue_item_batch(
		&self,
		arg: index::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		let args = arg
			.sequences
			.into_iter()
			.map(|sequence| index::queue::delete::Arg {
				indexer: arg.indexer.clone(),
				sequence,
			})
			.collect();
		let request = crate::request::Request::DeleteIndexQueueItemBatch(args);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub async fn delete_index_queue_item_range(
		&self,
		arg: index::queue::delete::range::Arg,
	) -> tg::Result<()> {
		let request = crate::request::Request::DeleteIndexQueueItemRange(arg);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub async fn get_index_queue_items(
		&self,
		arg: index::queue::get::batch::Arg,
	) -> tg::Result<Vec<index::queue::Item>> {
		let request = crate::read::Request::GetIndexQueueItems(arg);
		let response = self.send_read_request(request).await?;
		let crate::read::Response::GetIndexQueueItems(output) = response else {
			return Err(tg::error!("received an unexpected read response"));
		};
		Ok(output)
	}

	pub async fn put_index_queue_item(&self, arg: index::queue::put::Arg) -> tg::Result<()> {
		let request = crate::request::Request::PutIndexQueueItem(arg);
		self.send_write_request(request).await?;
		Ok(())
	}

	pub async fn try_get_index_queue_item(
		&self,
		arg: index::queue::get::Arg,
	) -> tg::Result<Option<index::queue::Item>> {
		let request = crate::read::Request::TryGetIndexQueueItem(arg);
		let response = self.send_read_request(request).await?;
		let crate::read::Response::TryGetIndexQueueItem(output) = response else {
			return Err(tg::error!("received an unexpected read response"));
		};
		Ok(output)
	}

	pub(super) fn delete_index_queue_item_with_transaction(
		transaction: &mut crate::transaction::Transaction<'_>,
		arg: &index::queue::delete::Arg,
	) -> tg::Result<()> {
		let key = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence,
		}
		.pack_to_vec();
		transaction
			.delete(&key)
			.map_err(|error| tg::error!(!error, "failed to delete an index queue item"))?;

		Ok(())
	}

	pub(super) fn get_index_queue_items_with_transaction(
		transaction: &crate::transaction::Transaction<'_>,
		arg: &index::queue::get::batch::Arg,
	) -> tg::Result<Vec<index::queue::Item>> {
		let sequence_start = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence_start,
		}
		.pack_to_vec();
		let sequence_end = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence_end,
		}
		.pack_to_vec();
		let range = (
			Bound::Included(sequence_start.as_slice()),
			Bound::Excluded(sequence_end.as_slice()),
		);
		let entries = transaction.range(&range);
		entries
			.map(|entry| {
				let (key, value) = entry
					.map_err(|error| tg::error!(!error, "failed to get an index queue item"))?;
				let (_, _, sequence): (i32, Vec<u8>, u64) = fdbt::unpack(&key)
					.map_err(|error| tg::error!(!error, "failed to unpack an index queue key"))?;
				let item = decode_index_queue_item(arg.indexer.clone(), sequence, &value);

				Ok(item)
			})
			.collect()
	}

	pub(super) fn delete_index_queue_item_range_with_transaction(
		transaction: &mut crate::transaction::Transaction<'_>,
		arg: &index::queue::delete::range::Arg,
	) -> tg::Result<()> {
		// Delete the keys from the start through the key before the end, because the range deletion includes its end.
		if arg.sequence_start >= arg.sequence_end {
			return Ok(());
		}
		let start = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence_start,
		}
		.pack_to_vec();
		let end = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence_end - 1,
		}
		.pack_to_vec();
		Self::delete_key_range_with_transaction(transaction, &start, &end)?;

		Ok(())
	}

	pub(super) fn put_index_queue_item_with_transaction(
		transaction: &mut crate::transaction::Transaction<'_>,
		arg: index::queue::put::Arg,
	) -> tg::Result<()> {
		let item = arg.item;
		let key = Key::IndexQueue {
			indexer: &item.indexer,
			sequence: item.sequence,
		}
		.pack_to_vec();
		let value = item.payload.as_ref();
		transaction
			.put(&key, value)
			.map_err(|error| tg::error!(!error, "failed to put an index queue item"))?;

		Ok(())
	}

	pub(super) fn try_get_index_queue_item_with_transaction(
		transaction: &crate::transaction::Transaction<'_>,
		arg: &index::queue::get::Arg,
	) -> tg::Result<Option<index::queue::Item>> {
		let key = Key::IndexQueue {
			indexer: &arg.indexer,
			sequence: arg.sequence,
		}
		.pack_to_vec();
		let Some(value) = transaction
			.get(&key)
			.map_err(|error| tg::error!(!error, "failed to get an index queue item"))?
		else {
			return Ok(None);
		};
		let item = decode_index_queue_item(arg.indexer.clone(), arg.sequence, &value);

		Ok(Some(item))
	}
}

impl tangram_cache::index::Cache for Cache {
	async fn delete_index_queue_item_batch(
		&self,
		arg: tangram_cache::index::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		self.delete_index_queue_item_batch(arg).await
	}

	async fn delete_index_queue_item_range(
		&self,
		arg: tangram_cache::index::queue::delete::range::Arg,
	) -> tg::Result<()> {
		self.delete_index_queue_item_range(arg).await
	}

	async fn get_index_queue_items(
		&self,
		arg: tangram_cache::index::queue::get::batch::Arg,
	) -> tg::Result<Vec<tangram_cache::index::queue::Item>> {
		self.get_index_queue_items(arg).await
	}

	async fn put_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::put::Arg,
	) -> tg::Result<()> {
		self.put_index_queue_item(arg).await?;
		Ok(())
	}

	async fn try_get_index_queue_item(
		&self,
		arg: tangram_cache::index::queue::get::Arg,
	) -> tg::Result<Option<tangram_cache::index::queue::Item>> {
		self.try_get_index_queue_item(arg).await
	}
}

fn decode_index_queue_item(
	indexer: tg::indexer::Id,
	sequence: u64,
	value: &[u8],
) -> index::queue::Item {
	let payload = bytes::Bytes::copy_from_slice(value);
	index::queue::Item {
		indexer,
		payload,
		sequence,
	}
}
