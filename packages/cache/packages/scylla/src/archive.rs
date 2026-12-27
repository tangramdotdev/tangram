use {
	crate::{
		Cache,
		queue::{prepare, sequence, value},
	},
	futures::{TryStreamExt as _, future},
	indoc::indoc,
	tangram_cache::archive,
	tangram_client::prelude::*,
};

pub(super) struct Statements {
	delete: scylla::statement::prepared::PreparedStatement,
	delete_range: scylla::statement::prepared::PreparedStatement,
	get: scylla::statement::prepared::PreparedStatement,
	get_batch: scylla::statement::prepared::PreparedStatement,
	put: scylla::statement::prepared::PreparedStatement,
}

impl Cache {
	pub async fn delete_archive_queue_item_batch(
		&self,
		arg: archive::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		// Delete the items concurrently, because the rows share a partition but have no batch statement.
		let indexer = arg.indexer.to_bytes();
		let sequences = arg
			.sequences
			.into_iter()
			.map(sequence)
			.collect::<tg::Result<Vec<_>>>()?;
		future::try_join_all(sequences.into_iter().map(|sequence| {
			let indexer = indexer.clone();
			async move {
				self.session
					.execute_unpaged(
						&self.statements.archive.delete,
						(indexer.as_ref(), sequence),
					)
					.await
					.map_err(crate::error::execution)
					.map_err(|error| {
						tg::error!(!error, "failed to delete an archive queue item")
					})?;
				Ok::<_, tg::Error>(())
			}
		}))
		.await?;

		Ok(())
	}

	pub async fn delete_archive_queue_item_range(
		&self,
		arg: archive::queue::delete::range::Arg,
	) -> tg::Result<()> {
		let indexer = arg.indexer.to_bytes();
		let sequence_end = sequence(arg.sequence_end)?;
		let sequence_start = sequence(arg.sequence_start)?;
		self.session
			.execute_unpaged(
				&self.statements.archive.delete_range,
				(indexer.as_ref(), sequence_start, sequence_end),
			)
			.await
			.map_err(crate::error::execution)
			.map_err(|error| {
				tg::error!(!error, "failed to delete a range of archive queue items")
			})?;

		Ok(())
	}

	pub async fn get_archive_queue_items(
		&self,
		arg: archive::queue::get::batch::Arg,
	) -> tg::Result<Vec<archive::queue::Item>> {
		// Page the rows, because a range of items can exceed ScyllaDB's memory limit for unpaged queries.
		let indexer = arg.indexer.to_bytes();
		let sequence_end = sequence(arg.sequence_end)?;
		let sequence_start = sequence(arg.sequence_start)?;
		let pager = self
			.session
			.execute_iter(
				self.statements.archive.get_batch.clone(),
				(indexer.as_ref(), sequence_start, sequence_end),
			)
			.await
			.map_err(crate::error::pager)
			.map_err(|error| tg::error!(!error, "failed to get archive queue items"))?;
		let mut rows = pager
			.rows_stream::<(i64, Vec<u8>)>()
			.map_err(|error| tg::error!(!error, "failed to get the archive queue rows"))?;

		// Read the items.
		let mut output = Vec::new();
		while let Some((sequence, payload)) = rows
			.try_next()
			.await
			.map_err(crate::error::row)
			.map_err(|error| tg::error!(!error, "failed to read an archive queue row"))?
		{
			let item = archive::queue::Item {
				indexer: arg.indexer.clone(),
				payload: payload.into(),
				sequence: value(sequence)?,
			};
			output.push(item);
		}

		Ok(output)
	}

	pub async fn put_archive_queue_item(&self, arg: archive::queue::put::Arg) -> tg::Result<()> {
		let item = arg.item;
		let indexer = item.indexer.to_bytes();
		let sequence = sequence(item.sequence)?;
		let params = (indexer.as_ref(), item.payload, sequence);
		self.session
			.execute_unpaged(&self.statements.archive.put, params)
			.await
			.map_err(crate::error::execution)
			.map_err(|error| tg::error!(!error, "failed to put an archive queue item"))?;

		Ok(())
	}

	pub async fn try_get_archive_queue_item(
		&self,
		arg: archive::queue::get::Arg,
	) -> tg::Result<Option<archive::queue::Item>> {
		let indexer = arg.indexer.to_bytes();
		let sequence = sequence(arg.sequence)?;
		let result = self
			.session
			.execute_unpaged(&self.statements.archive.get, (indexer.as_ref(), sequence))
			.await
			.map_err(crate::error::execution)
			.map_err(|error| tg::error!(!error, "failed to get an archive queue item"))?
			.into_rows_result()
			.map_err(|error| tg::error!(!error, "failed to get the archive queue row"))?;
		let item = result
			.maybe_first_row::<(Vec<u8>,)>()
			.map_err(|error| tg::error!(!error, "failed to deserialize the archive queue row"))?
			.map(|(payload,)| archive::queue::Item {
				indexer: arg.indexer.clone(),
				payload: payload.into(),
				sequence: arg.sequence,
			});

		Ok(item)
	}
}

impl Statements {
	pub(super) async fn new(
		session: &scylla::client::session::Session,
		execution_profile: Option<&scylla::client::execution_profile::ExecutionProfileHandle>,
	) -> tg::Result<Self> {
		let delete = prepare(
			session,
			"delete from archive_queue where indexer = ? and sequence = ?;",
		)
		.await?;
		let delete_range = prepare(
			session,
			"delete from archive_queue where indexer = ? and sequence >= ? and sequence < ?;",
		)
		.await?;
		let get = prepare(
			session,
			indoc!(
				r"
					select payload
					from archive_queue
					where indexer = ? and sequence = ?;
				"
			),
		)
		.await?;
		let get_batch = prepare(
			session,
			indoc!(
				r"
					select sequence, payload
					from archive_queue
					where indexer = ? and sequence >= ? and sequence < ?;
				"
			),
		)
		.await?;
		let put = prepare(
			session,
			indoc!(
				r"
					insert into archive_queue (
						indexer, payload, sequence
					) values (?, ?, ?);
				"
			),
		)
		.await?;
		let mut statements = Self {
			delete,
			delete_range,
			get,
			get_batch,
			put,
		};
		if let Some(handle) = execution_profile {
			for statement in [
				&mut statements.delete,
				&mut statements.delete_range,
				&mut statements.get,
				&mut statements.get_batch,
				&mut statements.put,
			] {
				statement.set_execution_profile_handle(Some(handle.clone()));
			}
		}

		Ok(statements)
	}
}

impl tangram_cache::archive::Cache for Cache {
	async fn delete_archive_queue_item_batch(
		&self,
		arg: tangram_cache::archive::queue::delete::batch::Arg,
	) -> tg::Result<()> {
		self.delete_archive_queue_item_batch(arg).await
	}

	async fn delete_archive_queue_item_range(
		&self,
		arg: tangram_cache::archive::queue::delete::range::Arg,
	) -> tg::Result<()> {
		self.delete_archive_queue_item_range(arg).await
	}

	async fn get_archive_queue_items(
		&self,
		arg: tangram_cache::archive::queue::get::batch::Arg,
	) -> tg::Result<Vec<tangram_cache::archive::queue::Item>> {
		self.get_archive_queue_items(arg).await
	}

	async fn put_archive_queue_item(
		&self,
		arg: tangram_cache::archive::queue::put::Arg,
	) -> tg::Result<()> {
		self.put_archive_queue_item(arg).await
	}

	async fn try_get_archive_queue_item(
		&self,
		arg: tangram_cache::archive::queue::get::Arg,
	) -> tg::Result<Option<tangram_cache::archive::queue::Item>> {
		self.try_get_archive_queue_item(arg).await
	}
}
