use {
	super::super::{Database, Transaction},
	bytes::Bytes,
	futures::FutureExt as _,
	indoc::formatdoc,
	std::{collections::BTreeSet, ops::ControlFlow},
	tangram_client::prelude::*,
	tangram_database::{self as db, prelude::*},
};

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct BatchId(u64);

#[derive(Clone, Debug)]
pub struct Item {
	pub batch: BatchId,
	pub payload: Bytes,
}

#[derive(Clone, Debug)]
pub struct DeleteArg {
	pub batch: BatchId,
	pub region: String,
}

#[derive(Clone, Debug)]
pub struct DequeueArg {
	pub after: Option<BatchId>,
	pub batch_size: usize,
	pub region: String,
}

#[derive(Clone, Debug)]
pub struct EnqueueArg {
	pub batch: BatchId,
	pub items: Vec<EnqueueItem>,
	pub payload: Bytes,
}

#[derive(Clone, Debug)]
pub struct EnqueueItem {
	pub region: String,
}

#[derive(Clone, Debug)]
pub struct TryGetBatchArg {
	pub batch: Option<BatchId>,
	pub region: String,
}

#[derive(db::row::Deserialize)]
struct Row {
	batch: u64,
	payload: Bytes,
}

pub async fn enqueue_database_index_queue_with_transaction(
	config: &tangram_server_config::Config,
	transaction: &Transaction<'_>,
	arg: &tangram_index::write::Arg,
) -> tg::Result<ControlFlow<(), crate::Error>> {
	if arg.is_empty() {
		return Ok(ControlFlow::Break(()));
	}
	let items = database_index_queue_regions(config)
		.into_iter()
		.map(|region| EnqueueItem { region })
		.collect::<Vec<_>>();
	let payload = arg.serialize()?.into();
	let result = transaction
		.query_one_value_into::<u64>(
			"update index_queue_batch set next = next + 1 returning next;".into(),
			db::params![],
		)
		.await;
	let batch = crate::retry!(result, "failed to allocate a database index queue batch");
	let batch = BatchId::new(batch);
	let arg = EnqueueArg {
		batch,
		items,
		payload,
	};
	let p = transaction.p();
	let mut params = Vec::with_capacity(arg.items.len() * 3);
	let mut values = Vec::with_capacity(arg.items.len());
	for (index, item) in arg.items.into_iter().enumerate() {
		let offset = index * 3;
		values.push(format!(
			"({p}{}, {p}{}, {p}{})",
			offset + 1,
			offset + 2,
			offset + 3,
		));
		params.extend(db::params![
			item.region,
			arg.batch.value(),
			arg.payload.clone()
		]);
	}
	let statement = format!(
		"insert into index_queue (region, batch, payload) values {};",
		values.join(", ")
	);
	let result = transaction.execute(statement.into(), params).await;
	crate::retry!(result, "failed to enqueue the database index queue items");

	Ok(ControlFlow::Break(()))
}

#[must_use]
pub fn database_index_queue_regions(config: &tangram_server_config::Config) -> BTreeSet<String> {
	let mut regions = config
		.regions
		.entries
		.as_ref()
		.into_iter()
		.flatten()
		.map(|region| region.name.clone())
		.collect::<BTreeSet<_>>();
	if let Some(region) = &config.region {
		regions.insert(region.clone());
	}
	if regions.is_empty() {
		regions.insert(String::new());
	}
	regions
}

impl BatchId {
	#[must_use]
	pub fn new(value: u64) -> Self {
		Self(value)
	}

	#[must_use]
	pub fn value(self) -> u64 {
		self.0
	}
}

impl Database {
	pub async fn delete_index_queue(&self, arg: DeleteArg) -> tg::Result<()> {
		self.run(|transaction| {
			let arg = arg.clone();
			async move { Self::delete_index_queue_with_transaction(transaction, arg).await }.boxed()
		})
		.await
	}

	async fn delete_index_queue_with_transaction(
		transaction: &Transaction<'_>,
		arg: DeleteArg,
	) -> tg::Result<ControlFlow<(), crate::Error>> {
		let p = transaction.p();
		let statement = format!("delete from index_queue where region = {p}1 and batch <= {p}2;");
		let params = db::params![arg.region, arg.batch.value()];
		let result = transaction.execute(statement.into(), params).await;
		crate::retry!(result, "failed to delete the database index queue items");

		Ok(ControlFlow::Break(()))
	}

	pub async fn dequeue_index_queue(&self, arg: DequeueArg) -> tg::Result<Vec<Item>> {
		let batch_size = i64::try_from(arg.batch_size)
			.map_err(|_| tg::error!("the database index queue batch size exceeded an i64"))?;
		let after = arg.after.map_or(Ok(0), |after| {
			i64::try_from(after.value())
				.map_err(|_| tg::error!("the database index queue batch exceeded an i64"))
		})?;

		// Read from the read connection so that an entry is visible only after the data that its transaction wrote, which keeps the index from getting ahead of this region's database.
		let rows = self
			.run_with_options(db::ConnectionOptions::default(), |transaction| {
				let region = arg.region.clone();
				async move {
					Self::dequeue_index_queue_with_transaction(
						transaction,
						&region,
						after,
						batch_size,
					)
					.await
				}
				.boxed()
			})
			.await?;
		let items = rows.into_iter().map(Item::from).collect();

		Ok(items)
	}

	async fn dequeue_index_queue_with_transaction(
		transaction: &Transaction<'_>,
		region: &str,
		after: i64,
		batch_size: i64,
	) -> tg::Result<ControlFlow<Vec<Row>, crate::Error>> {
		let p = transaction.p();
		let statement = formatdoc!(
			r"
				select batch, payload
				from index_queue
				where region = {p}1 and batch > {p}2
				order by batch
				limit {p}3;
			"
		);
		let result = transaction
			.query_all_into::<Row>(statement.into(), db::params![region, after, batch_size])
			.await;
		let rows = crate::retry!(result, "failed to dequeue the database index queue");

		Ok(ControlFlow::Break(rows))
	}

	pub async fn try_get_index_queue_batch_at_or_before(
		&self,
		arg: TryGetBatchArg,
	) -> tg::Result<Option<BatchId>> {
		// Read from the write connection, because a follower can be missing entries and report that the queue is empty.
		let options = db::ConnectionOptions {
			kind: db::ConnectionKind::Write,
			..Default::default()
		};
		let batch = self
			.run_with_options(options, |transaction| {
				let arg = arg.clone();
				async move {
					Self::try_get_index_queue_batch_at_or_before_with_transaction(transaction, arg)
						.await
				}
				.boxed()
			})
			.await?;
		let batch = batch.map(BatchId::new);

		Ok(batch)
	}

	async fn try_get_index_queue_batch_at_or_before_with_transaction(
		transaction: &Transaction<'_>,
		arg: TryGetBatchArg,
	) -> tg::Result<ControlFlow<Option<u64>, crate::Error>> {
		let p = transaction.p();
		let (statement, params) = if let Some(batch) = arg.batch {
			let statement = formatdoc!(
				r"
					select batch
					from index_queue
					where region = {p}1 and batch <= {p}2
					order by batch desc
					limit 1;
				"
			);
			let params = db::params![arg.region, batch.value()];
			(statement, params)
		} else {
			let statement = formatdoc!(
				r"
					select batch
					from index_queue
					where region = {p}1
					order by batch desc
					limit 1;
				"
			);
			let params = db::params![arg.region];
			(statement, params)
		};
		let result = transaction
			.query_optional_value_into::<u64>(statement.into(), params)
			.await;
		let batch = crate::retry!(result, "failed to get the database index queue batch");

		Ok(ControlFlow::Break(batch))
	}
}

impl From<Row> for Item {
	fn from(row: Row) -> Self {
		Self {
			batch: BatchId::new(row.batch),
			payload: row.payload,
		}
	}
}
