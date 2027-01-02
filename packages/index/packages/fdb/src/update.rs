mod key;
#[cfg(test)]
mod tests;

pub(super) use key::{Key, Kind, StorageAndMetadataSource};
pub(super) use tangram_index::update::UsageKind;

use {
	super::{Index, Kind as KeyKind},
	foundationdb as fdb,
	foundationdb_tuple::{self as fdbt, Subspace},
	futures::{StreamExt as _, TryStreamExt as _, future},
	num_traits::ToPrimitive as _,
	std::{
		collections::{BTreeMap, BTreeSet},
		ops::ControlFlow,
	},
	tangram_client::prelude::*,
};

type QueuedUpdate = (
	u64,
	fdbt::Versionstamp,
	tg::Either<tg::object::Id, tg::process::Id>,
	Kind,
);
type UpdateRound = Vec<Vec<QueuedUpdate>>;
type PendingUpdate = (
	tg::Either<tg::object::Id, tg::process::Id>,
	Kind,
	fdbt::Versionstamp,
);

type Delegations = BTreeMap<tg::authorization::Subject, Vec<tangram_index::delegation::put::Arg>>;

const PERMISSION_SUBJECT_CONCURRENCY: usize = 16;
const PERMISSION_CHILD_LIMIT: usize = 16;
const PERMISSION_ENTRIES_READ_CHUNK_SIZE: usize = 64;
const STORAGE_RELATIONS_PER_BATCH_ENTRY: usize = 8;

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub(super) struct PermissionUpdate {
	#[tangram_serialize(id = 0)]
	pub source: Source,
}

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub(super) struct UsageUpdate {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub cursor: Option<UsageCursor>,

	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub version: Option<[u8; 12]>,
}

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub(super) enum UsageCursor {
	#[tangram_serialize(id = 0)]
	Object(tg::object::Id),

	#[tangram_serialize(id = 3)]
	ObjectAccount(tangram_index::usage::Account),

	#[tangram_serialize(id = 1)]
	ProcessChild(i64),

	#[tangram_serialize(id = 2)]
	ProcessObject(Option<ProcessObjectCursor>),

	#[tangram_serialize(id = 4)]
	ProcessAccount(tangram_index::usage::Account),
}

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub(super) struct ProcessObjectCursor {
	#[tangram_serialize(id = 0)]
	pub kind: tangram_index::process::object::Kind,

	#[tangram_serialize(id = 1)]
	pub object: tg::object::Id,
}

#[derive(
	Clone, Copy, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub(super) enum Source {
	#[tangram_serialize(id = 0)]
	Put,

	#[tangram_serialize(id = 1)]
	Propagate,
}

struct ProcessPermissionInputs<'a> {
	child_covers: &'a BTreeMap<tg::authorization::Permission, Option<i64>>,
	entries: &'a [crate::permission::PermissionEntry],
	object_covers: &'a BTreeMap<tg::authorization::Permission, Option<i64>>,
	resource: &'a tg::Id,
	subject: &'a tg::authorization::Subject,
	time_to_touch: std::time::Duration,
}

struct ProcessOutput {
	changed: bool,
	depth_exceeded: bool,
}

enum UsageRelationship {
	Object(tg::object::Id, Option<tangram_index::process::object::Kind>),
	Process(tg::process::Id),
}

#[derive(Clone, Copy)]
struct PermissionCover {
	expires_at: Option<i64>,
}

#[derive(Clone, Copy)]
enum Relation<'a> {
	ObjectParents(&'a tg::object::Id),
	ObjectProcesses(&'a tg::object::Id),
	ProcessParents(&'a tg::process::Id),
}

impl PermissionUpdate {
	pub fn new(source: Source) -> Self {
		Self { source }
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the update"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the update"))
	}
}

impl UsageUpdate {
	pub fn new() -> Self {
		Self {
			cursor: None,
			version: None,
		}
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the usage update"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the usage update"))
	}
}

impl Index {
	pub(super) fn enqueue_update(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		source: StorageAndMetadataSource,
		partition_total: u64,
	) {
		let partition = Self::partition_for_node(id, partition_total);
		let version = fdbt::Versionstamp::incomplete(0);
		let key = crate::Key::Update(Key::StorageAndMetadataUpdate {
			id: id.clone(),
			partition,
			source,
			version,
		});
		let key = Self::pack_with_versionstamp(subspace, &key);
		txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
			.unwrap();
		txn.atomic_op(&key, &[], fdb::options::MutationType::SetVersionstampedKey);
	}

	pub(super) fn enqueue_update_with_kind(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		source: Source,
		partition_total: u64,
	) {
		Self::enqueue_update_with_kind_at_version(
			txn,
			subspace,
			id,
			kind,
			source,
			partition_total,
			None,
		);
	}

	pub(super) fn enqueue_update_with_kind_at_version(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		source: Source,
		partition_total: u64,
		version: Option<&fdbt::Versionstamp>,
	) {
		let value = serialize_update(kind, source).unwrap();
		Self::enqueue_update_value(txn, subspace, id, kind, &value, partition_total, version);
	}

	fn enqueue_update_value(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		value: &[u8],
		partition_total: u64,
		version: Option<&fdbt::Versionstamp>,
	) {
		let key = Self::pack(
			subspace,
			&crate::Key::Update(crate::update::Key::Update {
				id: id.clone(),
				kind: kind.clone(),
			}),
		);
		txn.set(&key, value);

		let partition = Self::partition_for_node(id, partition_total);
		if let Some(version) = version {
			let key = Self::pack(
				subspace,
				&crate::Key::Update(crate::update::Key::UpdateVersion {
					id: id.clone(),
					kind: kind.clone(),
					partition,
					version: version.clone(),
				}),
			);
			txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
				.unwrap();
			txn.set(&key, &[]);
		} else {
			let version = fdbt::Versionstamp::incomplete(0);
			let key = Self::pack_with_versionstamp(
				subspace,
				&crate::Key::Update(crate::update::Key::UpdateVersion {
					id: id.clone(),
					kind: kind.clone(),
					partition,
					version,
				}),
			);
			txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
				.unwrap();
			txn.atomic_op(&key, &[], fdb::options::MutationType::SetVersionstampedKey);
		}
	}

	pub async fn try_get_oldest_update_transaction_id(
		&self,
		kind: tangram_index::update::Kind,
		now: jiff::Timestamp,
	) -> tg::Result<Option<u64>> {
		let request = tangram_index::read::Request::TryGetOldestUpdateTransactionId { kind, now };
		let response = self.send_read_request(request).await?;
		let tangram_index::read::Response::TryGetOldestUpdateTransactionId(output) = response
		else {
			return Err(tg::error!("unexpected read response"));
		};

		Ok(output)
	}

	pub(crate) async fn try_get_oldest_update_transaction_id_with_transaction(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		kind: tangram_index::update::Kind,
		partition_total: u64,
	) -> tg::Result<ControlFlow<Option<u64>, fdb::FdbError>> {
		let key_kind = update_version_key_kind(kind).to_i32().unwrap();
		let futures = (0..partition_total).map(|partition| {
			let begin = Self::pack(subspace, &(key_kind, partition));
			let end = Self::pack(subspace, &(key_kind, partition.saturating_add(1)));
			let range = fdb::RangeOption {
				begin: fdb::KeySelector::first_greater_or_equal(begin),
				end: fdb::KeySelector::first_greater_or_equal(end),
				limit: Some(1),
				mode: fdb::options::StreamingMode::WantAll,
				..Default::default()
			};
			async move {
				// A snapshot is sufficient because processing an update atomically preserves its version in downstream work.
				let result = txn.get_range(&range, 1, true).await;
				let entries = crate::retry!(result);
				let Some(entry) = entries.first() else {
					return Ok(ControlFlow::Break(None));
				};
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Update(
					crate::update::Key::StorageAndMetadataUpdate { version, .. }
					| crate::update::Key::UpdateVersion { version, .. },
				) = key
				else {
					return Err(tg::error!("unexpected update key"));
				};
				let transaction_id =
					u64::from_be_bytes(version.as_bytes()[..8].try_into().unwrap());
				Ok(ControlFlow::Break(Some(transaction_id)))
			}
		});
		let transaction_id = {
			let result = future::try_join_all(futures).await;
			let results = result?;
			let mut values = Vec::with_capacity(results.len());
			for result in results {
				let value = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				values.push(value);
			}
			values
		}
		.into_iter()
		.flatten()
		.min();

		Ok(ControlFlow::Break(transaction_id))
	}

	pub async fn update(
		&self,
		arg: tangram_index::update::Arg,
	) -> tg::Result<tangram_index::update::Output> {
		let tangram_index::update::Arg {
			batch_size,
			delta_time_to_live,
			kind,
			now,
			partition_end,
			partition_start,
		} = arg;
		let options = crate::transaction::Options {
			batch_priority: true,
			metrics: &self.metrics,
		};
		let subspace = self.subspace.clone();
		let max_process_depth = self.max_process_depth;
		let object_permission_time_to_touch = self.object_permission_time_to_touch;
		let process_permission_time_to_touch = self.process_permission_time_to_touch;
		let partition_totals = self.partition_totals;
		let storage_relation_batch_size = self.storage_relation_batch_size;
		let operation = async move |txn: &fdb::Transaction, batch_size: usize| {
			if kind == tangram_index::update::Kind::UsageAggregation {
				let arg = tangram_index::update::Arg {
					batch_size,
					delta_time_to_live,
					kind,
					now,
					partition_end,
					partition_start,
				};
				return Self::aggregate_usage_with_transaction(txn, &subspace, &arg).await;
			}
			Self::update_with_transaction(
				txn,
				&subspace,
				batch_size,
				kind,
				partition_start,
				partition_end,
				max_process_depth,
				object_permission_time_to_touch,
				process_permission_time_to_touch,
				partition_totals,
				storage_relation_batch_size,
			)
			.await
		};
		let merge = |output: &mut tangram_index::update::Output, next| output.merge(next);
		let output = crate::transaction::run_with_batch_size(
			&self.database,
			options,
			batch_size,
			operation,
			merge,
		)
		.await?;

		Ok(output)
	}

	#[allow(clippy::too_many_arguments)]
	pub(super) async fn update_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		batch_size: usize,
		kind: tangram_index::update::Kind,
		partition_start: u64,
		partition_end: u64,
		max_process_depth: Option<u64>,
		object_permission_time_to_touch: std::time::Duration,
		process_permission_time_to_touch: std::time::Duration,
		partition_totals: crate::PartitionTotals,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<tangram_index::update::Output, fdb::FdbError>> {
		let partition_total = partition_totals.update(kind);

		// Update the storage and metadata, whose queue entries have no per-node update values.
		match kind {
			tangram_index::update::Kind::StorageAndMetadata => {
				let output = crate::propagate!(
					Self::update_storage_and_metadata_with_transaction(
						txn,
						subspace,
						batch_size,
						partition_start,
						partition_end,
						max_process_depth,
						partition_totals,
					)
					.await
				);
				return Ok(ControlFlow::Break(output));
			},
			tangram_index::update::Kind::UsageAggregation => {
				return Err(tg::error!("a usage aggregation has no update queue"));
			},
			tangram_index::update::Kind::Permission
			| tangram_index::update::Kind::UsagePropagation => (),
		}

		// Read the queue entries.
		let mut entries = Vec::new();

		let key_kind = update_version_key_kind(kind).to_i32().unwrap();
		for partition in partition_start..partition_end {
			let remaining = batch_size.saturating_sub(entries.len());
			if remaining == 0 {
				break;
			}
			let begin = Self::pack(subspace, &(key_kind, partition));
			let end = Self::pack(subspace, &(key_kind, partition + 1));
			let range = fdb::RangeOption {
				begin: fdb::KeySelector::first_greater_or_equal(begin),
				end: fdb::KeySelector::first_greater_or_equal(end),
				limit: Some(remaining),
				mode: fdb::options::StreamingMode::WantAll,
				..Default::default()
			};
			let result = txn.get_range(&range, 1, false).await;
			let partition_entries = crate::retry!(result);
			for entry in partition_entries {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Update(crate::update::Key::UpdateVersion {
					partition,
					version,
					id,
					kind,
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				entries.push((partition, version, id, kind));
			}
		}

		// Preserve the queue order when cleaning changes other nodes or a process can inherit permanent object access.
		let cleaning = entries.iter().any(|(_, _, _, kind)| {
			matches!(kind, Kind::Usage(UsageKind::Clean(_) | UsageKind::CleanAll))
		});
		let inheritance = entries.iter().any(|(_, _, id, kind)| {
			matches!(
				(id, kind),
				(
					tg::Either::Left(_),
					Kind::Permission(tg::authorization::Subject::Process(_))
				)
			)
		});
		let ordered = cleaning || inheritance;
		let count = entries.len();

		// Share the transaction's relationship budget among the entries that page, shrinking it when a transaction splits.
		let pages = entries
			.iter()
			.filter(|(_, _, _, kind)| {
				matches!(
					kind,
					Kind::Usage(
						UsageKind::Clean(_) | UsageKind::CleanAll | UsageKind::Propagate { .. }
					)
				)
			})
			.count();
		let budget = batch_size.saturating_mul(STORAGE_RELATIONS_PER_BATCH_ENTRY);
		let storage_relation_batch_size = storage_relation_batch_size.min(budget / pages.max(1));

		// Keep all versions, subjects, and accounts of a node together because cleaning a missing node clears all its versions.
		let rounds = if cleaning {
			vec![vec![entries]]
		} else if inheritance {
			crate::propagate!(Self::permission_rounds(txn, subspace, entries).await)
		} else {
			let mut groups = BTreeMap::new();
			for entry in entries {
				groups
					.entry(entry.2.clone())
					.or_insert_with(Vec::new)
					.push(entry);
			}
			vec![groups.into_values().collect()]
		};

		// Apply independent nodes together and finish each round before any dependent node starts.
		let mut pending = Vec::new();
		for groups in rounds {
			let futures = groups.into_iter().map(|entries| async move {
				let (groups, delegations) = if inheritance && entries.len() > 1 {
					crate::propagate!(Self::permission_subject_groups(txn, subspace, entries).await)
				} else {
					(vec![entries], None)
				};
				let updates = groups.into_iter().map(|group| {
					Self::update_group_with_transaction(
						txn,
						subspace,
						group,
						delegations.as_ref(),
						ordered,
						partition_total,
						partition_totals,
						object_permission_time_to_touch,
						process_permission_time_to_touch,
						storage_relation_batch_size,
					)
				});
				let mut pending = Vec::new();
				let mut updates = futures::stream::iter(updates.collect::<Vec<_>>())
					.buffered(PERMISSION_SUBJECT_CONCURRENCY);
				while let Some(result) = updates.try_next().await? {
					match result {
						ControlFlow::Break(entries) => pending.extend(entries),
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					}
				}
				Ok::<_, tg::Error>(ControlFlow::Break(pending))
			});
			for result in future::try_join_all(futures).await? {
				match result {
					ControlFlow::Break(entries) => pending.extend(entries),
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				}
			}
		}

		// Enqueue deferred updates after every group has cleared its consumed entries.
		let mut futures = Vec::new();
		for (id, kind, version) in &pending {
			match kind {
				Kind::Permission(_) => futures.push(Self::enqueue_parents(
					txn,
					subspace,
					id,
					kind,
					version,
					partition_total,
				)),
				Kind::Usage(_) => Self::enqueue_update_with_kind_at_version(
					txn,
					subspace,
					id,
					kind,
					Source::Put,
					partition_total,
					Some(version),
				),
			}
		}
		for result in future::try_join_all(futures).await? {
			if let ControlFlow::Continue(error) = result {
				return Ok(ControlFlow::Continue(error));
			}
		}
		let output = tangram_index::update::Output {
			count,
			processes_with_depth_exceeded: Vec::new(),
		};

		Ok(ControlFlow::Break(output))
	}

	async fn permission_rounds(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		entries: Vec<QueuedUpdate>,
	) -> tg::Result<ControlFlow<Vec<UpdateRound>, fdb::FdbError>> {
		// Bound the dependency reads per object and isolate processes and objects with incomplete child lists.
		let objects = entries
			.iter()
			.filter_map(|(_, _, id, _)| id.as_ref().left())
			.collect::<BTreeSet<_>>();
		if objects.len() < 2 {
			return Ok(ControlFlow::Break(vec![vec![entries]]));
		}

		let reads = objects.iter().map(|id| {
			Self::get_object_children_page_with_transaction(
				txn,
				subspace,
				id,
				None,
				PERMISSION_CHILD_LIMIT,
			)
		});
		let results = future::try_join_all(reads).await?;
		let mut children = BTreeMap::new();
		for (object, result) in objects.into_iter().zip(results) {
			let (ids, cursor) = match result {
				ControlFlow::Break(page) => page,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			if cursor.is_none() {
				children.insert(object.clone(), ids);
			}
		}

		// A child reads permanent permissions from parents and a parent reads subtree coverage from children.
		let mut rounds = Vec::new();
		let mut groups = BTreeMap::new();
		let mut dependencies = BTreeSet::new();
		for entry in entries {
			let Some((id, ids)) = entry
				.2
				.as_ref()
				.left()
				.and_then(|id| children.get_key_value(id))
			else {
				if !groups.is_empty() {
					rounds.push(std::mem::take(&mut groups).into_values().collect());
					dependencies.clear();
				}
				rounds.push(vec![vec![entry]]);
				continue;
			};
			if dependencies.contains(id) || ids.iter().any(|child| groups.contains_key(child)) {
				rounds.push(std::mem::take(&mut groups).into_values().collect());
				dependencies.clear();
			}
			dependencies.extend(ids.iter().cloned());
			groups
				.entry(id.clone())
				.or_insert_with(Vec::new)
				.push(entry);
		}
		if !groups.is_empty() {
			rounds.push(groups.into_values().collect());
		}

		Ok(ControlFlow::Break(rounds))
	}

	async fn object_delegations(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		subject: &tg::authorization::Subject,
	) -> tg::Result<ControlFlow<Vec<tangram_index::delegation::put::Arg>, fdb::FdbError>> {
		let prefix = Self::pack(
			subspace,
			&(
				crate::Kind::Delegation.to_i32().unwrap(),
				id.to_bytes().as_ref(),
				subject.to_string(),
			),
		);
		Self::get_delegations_with_prefix(txn, subspace, &prefix, usize::MAX).await
	}

	/// A delegation reads its source's permissions, and updating the source can enqueue
	/// the destination. Keep queue order in either direction, including across versions.
	async fn permission_subject_groups(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		entries: Vec<QueuedUpdate>,
	) -> tg::Result<ControlFlow<(UpdateRound, Option<Delegations>), fdb::FdbError>> {
		let tg::Either::Left(id) = &entries[0].2 else {
			return Ok(ControlFlow::Break((vec![entries], None)));
		};
		let mut subjects = BTreeSet::new();
		for (_, _, resource, kind) in &entries {
			let Kind::Permission(subject) = kind else {
				return Ok(ControlFlow::Break((vec![entries], None)));
			};
			if resource != &entries[0].2 {
				return Ok(ControlFlow::Break((vec![entries], None)));
			}
			subjects.insert(subject.clone());
		}
		// Cleaning a missing object clears the propagated versions of every subject.
		if subjects.len() < 2
			|| crate::propagate!(
				Self::try_get_object_record_with_transaction(txn, subspace, id).await
			)
			.is_none()
		{
			return Ok(ControlFlow::Break((vec![entries], None)));
		}
		// Reuse the delegations, but read the source permissions only when applying the update.
		let reads = subjects.iter().map(|subject: &tg::authorization::Subject| {
			Self::object_delegations(txn, subspace, id, subject)
		});
		let results = futures::stream::iter(reads.collect::<Vec<_>>())
			.buffered(PERMISSION_SUBJECT_CONCURRENCY)
			.try_collect::<Vec<_>>()
			.await?;
		let mut delegations = Delegations::new();
		for (subject, result) in subjects.into_iter().zip(results) {
			let values = match result {
				ControlFlow::Break(values) => values,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			delegations.insert(subject, values);
		}
		if delegations
			.values()
			.flatten()
			.any(|d| delegations.contains_key(&d.source))
		{
			return Ok(ControlFlow::Break((vec![entries], Some(delegations))));
		}
		let mut groups = BTreeMap::new();
		for entry in entries {
			let Kind::Permission(subject) = &entry.3 else {
				unreachable!()
			};
			groups
				.entry(subject.clone())
				.or_insert_with(Vec::new)
				.push(entry);
		}
		Ok(ControlFlow::Break((
			groups.into_values().collect(),
			Some(delegations),
		)))
	}

	#[allow(clippy::too_many_arguments)]
	async fn update_group_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		entries: Vec<QueuedUpdate>,
		delegations: Option<&Delegations>,
		ordered: bool,
		partition_total: u64,
		partition_totals: crate::PartitionTotals,
		object_permission_time_to_touch: std::time::Duration,
		process_permission_time_to_touch: std::time::Duration,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<Vec<PendingUpdate>, fdb::FdbError>> {
		let cleaning_partition_total = partition_totals.cleaning;
		let mut pending = Vec::new();
		let mut subjects = BTreeSet::new();
		for (partition, queued_version, id, kind) in entries {
			// The oldest marker consumes the subject's shared payload, and no new payload can arrive until the deferred enqueues.
			if !ordered
				&& let Kind::Permission(subject) = &kind
				&& !subjects.insert(subject.clone())
			{
				Self::clear_update_version(txn, subspace, &id, &kind, partition, &queued_version);
				continue;
			}

			let mut version = queued_version.clone();
			let key = Self::pack(
				subspace,
				&crate::Key::Update(crate::update::Key::Update {
					id: id.clone(),
					kind: kind.clone(),
				}),
			);

			// Read the update and the propagated version.
			let (value, propagated_version) = futures::join!(txn.get(&key, false), async {
				match &kind {
					Kind::Permission(_) => {
						Self::try_get_update_propagated_version(txn, subspace, &id, &kind).await
					},
					Kind::Usage(_) => Ok(ControlFlow::Break(None)),
				}
			});
			let value = crate::retry!(value);
			let propagated_version = crate::propagate!(propagated_version);

			// A consumed payload does not imply that every queued version has propagated.
			let value = if let Some(value) = value {
				value.to_vec()
			} else {
				let key = match &kind {
					Kind::Permission(_)
					| Kind::Usage(UsageKind::Clean(_) | UsageKind::CleanAll) => None,
					Kind::Usage(UsageKind::Propagate { account, .. }) => {
						Some(Key::UsageUpdatePropagatedVersion {
							account: account.clone(),
							id: id.clone(),
						})
					},
					Kind::Usage(UsageKind::Put { account, .. }) => {
						Some(Key::UsageUpdatePutVersion {
							account: account.clone(),
							id: id.clone(),
						})
					},
				};
				let propagated_version = if let Some(key) = key {
					crate::propagate!(Self::try_get_propagation_version(txn, subspace, &key).await)
				} else {
					propagated_version.clone()
				};
				if propagated_version.is_none_or(|propagated_version| version >= propagated_version)
				{
					Self::clear_update_version(
						txn,
						subspace,
						&id,
						&kind,
						partition,
						&queued_version,
					);
					continue;
				}
				serialize_update(&kind, Source::Propagate)?
			};

			let (cursor, source) = match &kind {
				Kind::Permission(_) => (None, Some(deserialize_source_update(&kind, &value)?)),
				Kind::Usage(_) => {
					let update = UsageUpdate::deserialize(&value)?;
					let previous = update.version.map(fdbt::Versionstamp::from);
					// Revisit earlier pages when an older obligation joins the traversal.
					let cursor = if previous
						.as_ref()
						.is_some_and(|previous| version < *previous)
					{
						None
					} else {
						if let Some(previous) = previous {
							version = version.min(previous);
						}
						update.cursor
					};
					(cursor, None)
				},
			};
			let mut next_cursor = None;

			let changed = match &kind {
				Kind::Permission(subject) => match &id {
					tg::Either::Left(id) => {
						crate::propagate!(
							Self::update_object_permissions_for_subject(
								txn,
								subspace,
								id,
								subject,
								delegations.map(|map| map[subject].as_slice()),
								object_permission_time_to_touch,
								cleaning_partition_total,
							)
							.await
						)
					},
					tg::Either::Right(id) => {
						crate::propagate!(
							Self::update_process_permissions_for_subject(
								txn,
								subspace,
								id,
								subject,
								process_permission_time_to_touch,
								cleaning_partition_total,
							)
							.await
						)
					},
				},
				Kind::Usage(UsageKind::Clean(account)) => {
					next_cursor = crate::propagate!(
						Self::propagate_storage_clean(
							txn,
							subspace,
							&id,
							account,
							cursor.as_ref(),
							cleaning_partition_total,
							storage_relation_batch_size,
						)
						.await
					);
					false
				},
				Kind::Usage(UsageKind::CleanAll) => {
					next_cursor = crate::propagate!(
						Self::propagate_storage_accounts_clean(
							txn,
							subspace,
							&id,
							cursor.as_ref(),
							cleaning_partition_total,
							storage_relation_batch_size,
						)
						.await
					);
					false
				},
				Kind::Usage(UsageKind::Propagate {
					account,
					touched_at,
				}) => {
					next_cursor = crate::propagate!(
						Self::propagate_storage_relationships(
							(!ordered).then_some(&mut pending),
							txn,
							subspace,
							&id,
							account,
							cursor.as_ref(),
							partition_total,
							storage_relation_batch_size,
							*touched_at,
							&version,
						)
						.await
					);
					false
				},
				Kind::Usage(UsageKind::Put {
					account,
					permissions,
					touched_at,
				}) => match &id {
					tg::Either::Left(object) => {
						crate::propagate!(
							Self::put_account_object(
								txn,
								subspace,
								&tangram_index::usage::storage::put::ObjectArg {
									account: account.clone(),
									object: object.clone(),
									touched_at: *touched_at,
								},
								partition_totals,
								Some(*permissions),
								Some(&version),
								None,
							)
							.await
						)
					},
					tg::Either::Right(process) => {
						crate::propagate!(
							Self::put_account_process(
								txn,
								subspace,
								&tangram_index::usage::storage::put::ProcessArg {
									account: account.clone(),
									process: process.clone(),
									touched_at: *touched_at,
								},
								partition_totals,
								Some(*permissions),
								Some(&version),
							)
							.await
						)
					},
				},
			};

			if let (Some(source), Kind::Permission(subject)) = (source, &kind) {
				let propagate = source == Source::Put
					|| changed
					|| propagated_version
						.as_ref()
						.is_some_and(|propagated_version| version < *propagated_version);
				if propagate {
					// Enqueue immediately in ordered rounds because no group can consume another group's propagation.
					if ordered {
						crate::propagate!(
							Self::enqueue_parents(
								txn,
								subspace,
								&id,
								&kind,
								&version,
								partition_total
							)
							.await
						);
					} else {
						pending.push((id.clone(), kind.clone(), version.clone()));
					}

					// Preserve the path for older child updates even when this update removed the last permission.
					let resource = match &id {
						tg::Either::Left(id) => tg::Id::from(id.clone()),
						tg::Either::Right(id) => tg::Id::from(id.clone()),
					};
					let key = crate::Key::Permission(crate::permission::Key::ResourcePermission {
						resource: resource.clone(),
						subject: subject.clone(),
					});
					let result = txn.get(&Self::pack(subspace, &key), false).await;
					if crate::retry!(result).is_none() {
						let key = crate::Key::Update(Key::RemovedPermission {
							resource,
							subject: subject.clone(),
						});
						txn.set(&Self::pack(subspace, &key), version.as_bytes());
					}

					// Remember the version used to enqueue the parents, including an older version for an unchanged node.
					let key = crate::Key::Update(Key::PropagatedVersion {
						id: id.clone(),
						kind: kind.clone(),
					});
					txn.set(&Self::pack(subspace, &key), version.as_bytes());
					let id_bytes = match &id {
						tg::Either::Left(id) => id.to_bytes(),
						tg::Either::Right(id) => id.to_bytes(),
					};
					let partition =
						Self::partition_for_id(id_bytes.as_ref(), cleaning_partition_total);
					// Keep one cleanup entry for the retained propagated version.
					if let Some(previous) =
						propagated_version.filter(|previous| *previous != version)
					{
						let key = crate::Key::Update(Key::Clean {
							id: id.clone(),
							kind: kind.clone(),
							partition,
							version: previous,
						});
						txn.clear(&Self::pack(subspace, &key));
					}
					let key = crate::Key::Update(Key::Clean {
						id: id.clone(),
						kind: kind.clone(),
						partition,
						version: version.clone(),
					});
					txn.set(&Self::pack(subspace, &key), &[]);
				}
			}

			let continued = if let Some(cursor) = next_cursor {
				let update = UsageUpdate {
					cursor: Some(cursor),
					version: Some(*version.as_bytes()),
				};
				let key = Self::pack(
					subspace,
					&crate::Key::Update(crate::update::Key::Update {
						id: id.clone(),
						kind: kind.clone(),
					}),
				);
				txn.set(&key, &update.serialize()?);
				true
			} else {
				crate::propagate!(
					Self::schedule_update_node_clean(txn, subspace, &id, cleaning_partition_total,)
						.await
				);
				let key = Self::pack(
					subspace,
					&crate::Key::Update(crate::update::Key::Update {
						id: id.clone(),
						kind: kind.clone(),
					}),
				);
				txn.clear(&key);
				false
			};
			if !continued {
				Self::clear_update_version(txn, subspace, &id, &kind, partition, &queued_version);
			}
		}

		Ok(ControlFlow::Break(pending))
	}

	async fn update_storage_and_metadata_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		batch_size: usize,
		partition_start: u64,
		partition_end: u64,
		max_process_depth: Option<u64>,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<tangram_index::update::Output, fdb::FdbError>> {
		// Read the queue entries.
		let key_kind = KeyKind::StorageAndMetadataUpdateVersion.to_i32().unwrap();
		let mut keys = Vec::new();
		let mut nodes = BTreeMap::new();
		for partition in partition_start..partition_end {
			let remaining = batch_size.saturating_sub(keys.len());
			if remaining == 0 {
				break;
			}
			let begin = Self::pack(subspace, &(key_kind, partition));
			let end = Self::pack(subspace, &(key_kind, partition + 1));
			let range = fdb::RangeOption {
				begin: fdb::KeySelector::first_greater_or_equal(begin),
				end: fdb::KeySelector::first_greater_or_equal(end),
				limit: Some(remaining),
				mode: fdb::options::StreamingMode::WantAll,
				..Default::default()
			};
			let result = txn.get_range(&range, 1, false).await;
			let entries = crate::retry!(result);
			for entry in entries {
				let key = Self::unpack(subspace, entry.key())?;
				let crate::Key::Update(Key::StorageAndMetadataUpdate {
					id,
					source,
					version,
					..
				}) = key
				else {
					return Err(tg::error!("unexpected key type"));
				};
				keys.push(entry.key().to_vec());

				// Merge the entries for each node, retaining the oldest version, whether it was put, and whether a put without an account requires looking up the accounts that store its parents.
				let (put, accounts, oldest) =
					nodes.entry(id).or_insert((false, false, version.clone()));
				*put |= matches!(
					source,
					StorageAndMetadataSource::Put | StorageAndMetadataSource::PutWithAccount
				);
				*accounts |= source == StorageAndMetadataSource::Put;
				if version < *oldest {
					*oldest = version;
				}
			}
		}

		// Clear the queue entries before updating the nodes, so that an update can enqueue an entry with the same key again.
		for key in &keys {
			txn.clear(key);
		}

		// Update the nodes concurrently, starting them in version order, since each update writes only the node's record and entries keyed by the node, and a child's update enqueues a parent that read the child's record before the child's update wrote it.
		let mut nodes = nodes.into_iter().collect::<Vec<_>>();
		nodes.sort_by(|(_, (_, _, left)), (_, (_, _, right))| left.cmp(right));
		let result = future::try_join_all(nodes.iter().map(|(id, (put, accounts, version))| {
			Self::update_storage_and_metadata_node(
				txn,
				subspace,
				id,
				*put,
				*accounts,
				version,
				max_process_depth,
				partition_totals,
			)
		}))
		.await;

		// Collect the processes that exceeded the maximum depth in version order.
		let mut output = tangram_index::update::Output::default();
		for ((id, _), result) in nodes.iter().zip(result?) {
			let depth_exceeded = match result {
				ControlFlow::Break(value) => value,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			if depth_exceeded && let tg::Either::Right(id) = id {
				output.processes_with_depth_exceeded.push(id.clone());
			}
		}
		output.count = keys.len();

		Ok(ControlFlow::Break(output))
	}

	/// Update a node of a storage and metadata batch, and return whether the node is a process whose depth exceeds the maximum.
	#[allow(clippy::too_many_arguments)]
	async fn update_storage_and_metadata_node(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		put: bool,
		accounts: bool,
		version: &fdbt::Versionstamp,
		max_process_depth: Option<u64>,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		// Update the node.
		let (changed, depth_exceeded) = match id {
			tg::Either::Left(id) => {
				// Enqueue the permission and usage updates that depend on a put object.
				if put {
					crate::propagate!(
						Self::enqueue_object_put_updates(
							txn,
							subspace,
							id,
							accounts,
							version,
							partition_totals
						)
						.await
					);
				}
				let changed = crate::propagate!(Self::update_object(txn, subspace, id).await);
				(changed, false)
			},
			tg::Either::Right(id) => {
				let output = crate::propagate!(
					Self::update_process(txn, subspace, id, max_process_depth).await
				);
				(output.changed, output.depth_exceeded)
			},
		};

		// Enqueue an update on each waiting parent when the node was put or changed, or when the version is older than the version of the latest propagation to the parent.
		let force = put || changed;
		let propagations = crate::propagate!(
			Self::enqueue_waiting_parents(
				txn,
				subspace,
				id,
				version,
				force,
				partition_totals.storage_and_metadata,
			)
			.await
		);

		// Schedule the deletion of the propagations from the node when it is complete, since the node can no longer change.
		if propagations {
			crate::propagate!(
				Self::schedule_complete_node_propagation_clean(
					txn,
					subspace,
					id,
					version,
					partition_totals.cleaning,
				)
				.await
			);
		}

		Ok(ControlFlow::Break(depth_exceeded))
	}

	async fn enqueue_object_put_updates(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		accounts: bool,
		version: &fdbt::Versionstamp,
		partition_totals: crate::PartitionTotals,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Read the object and the subjects with permissions on it.
		let resource = tg::Id::from(id.clone());
		let (object, subjects) = futures::join!(
			Self::try_get_object_record_with_transaction(txn, subspace, id),
			Self::get_resource_permission_subjects_with_transaction(txn, subspace, &resource),
		);
		let object = crate::propagate!(object);
		let subjects = crate::propagate!(subjects);
		let Some(object) = object else {
			return Ok(ControlFlow::Break(()));
		};

		// Resume permission derivation now that the object's children are known.
		for subject in subjects {
			Self::enqueue_update_with_kind_at_version(
				txn,
				subspace,
				&tg::Either::Left(id.clone()),
				&Kind::Permission(subject),
				Source::Put,
				partition_totals.permissions,
				Some(version),
			);
		}

		// Enqueue a usage put for each account that stores a parent of the object, unless the object's write put its account's storage entries.
		if !accounts {
			return Ok(ControlFlow::Break(()));
		}
		crate::propagate!(
			Self::enqueue_account_object_from_parents(
				txn,
				subspace,
				id,
				partition_totals.usage_propagation,
				object.touched_at,
			)
			.await
		);

		Ok(ControlFlow::Break(()))
	}

	async fn try_get_update_propagated_version(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
	) -> tg::Result<ControlFlow<Option<fdbt::Versionstamp>, fdb::FdbError>> {
		let key = Key::PropagatedVersion {
			id: id.clone(),
			kind: kind.clone(),
		};
		Self::try_get_propagation_version(txn, subspace, &key).await
	}

	pub(super) async fn try_get_propagation_version(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		key: &Key,
	) -> tg::Result<ControlFlow<Option<fdbt::Versionstamp>, fdb::FdbError>> {
		let key = Self::pack(subspace, &crate::Key::Update(key.clone()));
		let result = txn.get(&key, false).await;
		let value = crate::retry!(result);
		let version = value
			.map(|value| {
				let bytes: [u8; 12] = value.as_ref().try_into().map_err(|error| {
					tg::error!(
						!error,
						"failed to deserialize the propagated update version"
					)
				})?;
				Ok::<_, tg::Error>(fdbt::Versionstamp::from(bytes))
			})
			.transpose()?;

		Ok(ControlFlow::Break(version))
	}

	pub(super) fn clear_update_propagated_versions(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &[u8],
	) {
		for kind in [
			KeyKind::PermissionUpdatePropagatedVersion,
			KeyKind::UsageUpdatePropagatedVersion,
			KeyKind::UsageUpdatePutVersion,
		] {
			let prefix = Self::pack(subspace, &(kind.to_i32().unwrap(), id));
			let (_, end) = Subspace::from_bytes(prefix.clone()).range();
			txn.clear_range(&prefix, &end);
		}
	}

	pub(super) async fn lower_usage_update_put_version(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		account: &tangram_index::usage::Account,
		version: &fdbt::Versionstamp,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let key = Key::UsageUpdatePutVersion {
			account: account.clone(),
			id: id.clone(),
		};
		let previous =
			crate::propagate!(Self::try_get_propagation_version(txn, subspace, &key).await);
		if previous.is_some_and(|previous| *version >= previous) {
			return Ok(ControlFlow::Break(false));
		}
		txn.set(
			&Self::pack(subspace, &crate::Key::Update(key)),
			version.as_bytes(),
		);
		Ok(ControlFlow::Break(true))
	}

	pub(super) fn clear_usage_update_versions(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		account: &tangram_index::usage::Account,
	) {
		for key in [
			Key::UsageUpdatePropagatedVersion {
				account: account.clone(),
				id: id.clone(),
			},
			Key::UsageUpdatePutVersion {
				account: account.clone(),
				id: id.clone(),
			},
		] {
			txn.clear(&Self::pack(subspace, &crate::Key::Update(key)));
		}
	}

	#[allow(clippy::too_many_arguments)]
	async fn propagate_storage_relationships(
		mut pending: Option<&mut Vec<PendingUpdate>>,
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		account: &tangram_index::usage::Account,
		cursor: Option<&UsageCursor>,
		usage_propagation_partition_total: u64,
		storage_relation_batch_size: usize,
		touched_at: i64,
		version: &fdbt::Versionstamp,
	) -> tg::Result<ControlFlow<Option<UsageCursor>, fdb::FdbError>> {
		let key = match id {
			tg::Either::Left(object) => crate::usage::Key::AccountObject {
				account: account.clone(),
				object: object.clone(),
			},
			tg::Either::Right(process) => crate::usage::Key::AccountProcess {
				account: account.clone(),
				process: process.clone(),
			},
		};

		// Read the entry and the page of relationships.
		let key = Self::pack(subspace, &crate::Key::Usage(key));
		let (value, page) = futures::join!(
			txn.get(&key, false),
			Self::get_storage_relationships_page(
				txn,
				subspace,
				id,
				cursor,
				storage_relation_batch_size,
			),
		);
		let Some(value) = crate::retry!(value) else {
			return Ok(ControlFlow::Break(None));
		};
		let entry = tangram_index::usage::storage::Entry::deserialize(&value)?;
		let (relationships, next_cursor) = crate::propagate!(page);

		// Resolve the put version once a versionstamped insertion starts propagating.
		if cursor.is_none() {
			crate::propagate!(
				Self::lower_usage_update_put_version(txn, subspace, id, account, version).await
			);
		}
		let permissions = entry.permissions_at(touched_at);
		let cursor = next_cursor;
		for relationship in relationships {
			let (id, permissions) = match relationship {
				UsageRelationship::Object(object, kind) => {
					let permissions = match kind {
						Some(kind) => {
							tangram_index::usage::storage::object_permissions(permissions, kind)
						},
						None => tangram_index::usage::storage::child_permissions(permissions),
					};
					(tg::Either::Left(object), permissions)
				},
				UsageRelationship::Process(process) => (
					tg::Either::Right(process),
					tangram_index::usage::storage::child_permissions(permissions),
				),
			};
			if permissions.is_empty() {
				continue;
			}
			let kind = Kind::Usage(UsageKind::Put {
				account: account.clone(),
				permissions,
				touched_at,
			});
			if let Some(pending) = &mut pending {
				pending.push((id, kind, version.clone()));
				continue;
			}
			Self::enqueue_update_with_kind_at_version(
				txn,
				subspace,
				&id,
				&kind,
				Source::Put,
				usage_propagation_partition_total,
				Some(version),
			);
		}

		if cursor.is_none() {
			let key = Key::UsageUpdatePropagatedVersion {
				account: account.clone(),
				id: id.clone(),
			};
			txn.set(
				&Self::pack(subspace, &crate::Key::Update(key)),
				version.as_bytes(),
			);
		}

		Ok(ControlFlow::Break(cursor))
	}

	async fn propagate_storage_clean(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		account: &tangram_index::usage::Account,
		cursor: Option<&UsageCursor>,
		cleaning_partition_total: u64,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<Option<UsageCursor>, fdb::FdbError>> {
		let (relationships, cursor) = crate::propagate!(
			Self::get_storage_relationships_page(
				txn,
				subspace,
				id,
				cursor,
				storage_relation_batch_size,
			)
			.await
		);
		{
			let result =
				future::try_join_all(relationships.iter().map(|relationship| async move {
					match relationship {
						UsageRelationship::Object(object, _) => {
							Self::schedule_account_object_for_cleaning(
								txn,
								subspace,
								account,
								object,
								cleaning_partition_total,
							)
							.await
						},
						UsageRelationship::Process(process) => {
							Self::schedule_account_process_for_cleaning(
								txn,
								subspace,
								account,
								process,
								cleaning_partition_total,
							)
							.await
						},
					}
				}))
				.await;
			let results = result?;
			for result in results {
				match result {
					ControlFlow::Break(()) => {},
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				}
			}
		};

		Ok(ControlFlow::Break(cursor))
	}

	async fn propagate_storage_accounts_clean(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		cursor: Option<&UsageCursor>,
		cleaning_partition_total: u64,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<Option<UsageCursor>, fdb::FdbError>> {
		let (accounts, cursor) = crate::propagate!(
			Self::get_storage_accounts_page(
				txn,
				subspace,
				id,
				cursor,
				storage_relation_batch_size,
			)
			.await
		);
		{
			let result = future::try_join_all(accounts.iter().map(|account| async move {
				match id {
					tg::Either::Left(object) => {
						Self::schedule_account_object_for_cleaning(
							txn,
							subspace,
							account,
							object,
							cleaning_partition_total,
						)
						.await
					},
					tg::Either::Right(process) => {
						Self::schedule_account_process_for_cleaning(
							txn,
							subspace,
							account,
							process,
							cleaning_partition_total,
						)
						.await
					},
				}
			}))
			.await;
			let results = result?;
			for result in results {
				match result {
					ControlFlow::Break(()) => {},
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				}
			}
		};

		Ok(ControlFlow::Break(cursor))
	}

	async fn get_storage_relationships_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		cursor: Option<&UsageCursor>,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<(Vec<UsageRelationship>, Option<UsageCursor>), fdb::FdbError>> {
		match id {
			tg::Either::Left(object) => {
				let after = match cursor {
					None => None,
					Some(UsageCursor::Object(object)) => Some(object),
					Some(
						UsageCursor::ObjectAccount(_)
						| UsageCursor::ProcessChild(_)
						| UsageCursor::ProcessObject(_)
						| UsageCursor::ProcessAccount(_),
					) => {
						return Err(tg::error!(%object, "an object update has an invalid cursor"));
					},
				};
				Self::get_storage_object_relationships_page(
					txn,
					subspace,
					object,
					after,
					storage_relation_batch_size,
				)
				.await
			},
			tg::Either::Right(process) => {
				if matches!(
					cursor,
					Some(
						UsageCursor::Object(_)
							| UsageCursor::ObjectAccount(_)
							| UsageCursor::ProcessAccount(_)
					)
				) {
					return Err(tg::error!(%process, "a process update has an invalid cursor"));
				}
				Self::get_storage_process_relationships_page(
					txn,
					subspace,
					process,
					cursor,
					storage_relation_batch_size,
				)
				.await
			},
		}
	}

	async fn get_storage_accounts_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		cursor: Option<&UsageCursor>,
		storage_relation_batch_size: usize,
	) -> tg::Result<
		ControlFlow<(Vec<tangram_index::usage::Account>, Option<UsageCursor>), fdb::FdbError>,
	> {
		let (kind, node, after) = match (id, cursor) {
			(tg::Either::Left(object), None) => (KeyKind::ObjectAccount, object.to_bytes(), None),
			(tg::Either::Left(object), Some(UsageCursor::ObjectAccount(account))) => (
				KeyKind::ObjectAccount,
				object.to_bytes(),
				Some(crate::Key::Usage(crate::usage::Key::ObjectAccount {
					account: account.clone(),
					object: object.clone(),
				})),
			),
			(tg::Either::Right(process), None) => {
				(KeyKind::ProcessAccount, process.to_bytes(), None)
			},
			(tg::Either::Right(process), Some(UsageCursor::ProcessAccount(account))) => (
				KeyKind::ProcessAccount,
				process.to_bytes(),
				Some(crate::Key::Usage(crate::usage::Key::ProcessAccount {
					account: account.clone(),
					process: process.clone(),
				})),
			),
			(tg::Either::Left(object), Some(_)) => {
				return Err(tg::error!(%object, "an object account update has an invalid cursor"));
			},
			(tg::Either::Right(process), Some(_)) => {
				return Err(tg::error!(%process, "a process account update has an invalid cursor"));
			},
		};
		let prefix = Self::pack(subspace, &(kind.to_i32().unwrap(), node.as_ref()));
		let mut range = fdb::RangeOption {
			limit: Some(storage_relation_batch_size + 1),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		if let Some(after) = after {
			let mut begin = Self::pack(subspace, &after);
			begin.push(0);
			range.begin = fdb::KeySelector::first_greater_or_equal(begin);
		}
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let mut accounts = entries
			.iter()
			.map(|entry| match Self::unpack(subspace, entry.key())? {
				crate::Key::Usage(
					crate::usage::Key::ObjectAccount { account, .. }
					| crate::usage::Key::ProcessAccount { account, .. },
				) => Ok(account),
				_ => Err(tg::error!("unexpected key type")),
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let cursor = if accounts.len() > storage_relation_batch_size {
			accounts.truncate(storage_relation_batch_size);
			let account = accounts.last().unwrap().clone();
			Some(match id {
				tg::Either::Left(_) => UsageCursor::ObjectAccount(account),
				tg::Either::Right(_) => UsageCursor::ProcessAccount(account),
			})
		} else {
			None
		};

		Ok(ControlFlow::Break((accounts, cursor)))
	}

	async fn get_storage_object_relationships_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		object: &tg::object::Id,
		after: Option<&tg::object::Id>,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<(Vec<UsageRelationship>, Option<UsageCursor>), fdb::FdbError>> {
		let object_bytes = object.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				KeyKind::ObjectChild.to_i32().unwrap(),
				object_bytes.as_ref(),
			),
		);
		let mut range = fdb::RangeOption {
			limit: Some(storage_relation_batch_size + 1),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		if let Some(after) = after {
			let key = crate::Key::Object(crate::object::Key::ObjectChild {
				child: after.clone(),
				object: object.clone(),
			});
			let mut begin = Self::pack(subspace, &key);
			begin.push(0);
			range.begin = fdb::KeySelector::first_greater_or_equal(begin);
		}
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let mut children = entries
			.iter()
			.map(|entry| {
				let crate::Key::Object(crate::object::Key::ObjectChild { child, .. }) =
					Self::unpack(subspace, entry.key())?
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok(child)
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let cursor = if children.len() > storage_relation_batch_size {
			children.truncate(storage_relation_batch_size);
			Some(UsageCursor::Object(children.last().unwrap().clone()))
		} else {
			None
		};
		let relationships = children
			.into_iter()
			.map(|object| UsageRelationship::Object(object, None))
			.collect();

		Ok(ControlFlow::Break((relationships, cursor)))
	}

	async fn get_storage_process_relationships_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		process: &tg::process::Id,
		cursor: Option<&UsageCursor>,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<(Vec<UsageRelationship>, Option<UsageCursor>), fdb::FdbError>> {
		let mut relationships = Vec::new();
		let process_object_cursor = match cursor {
			None | Some(UsageCursor::ProcessChild(_)) => {
				let after = match cursor {
					Some(UsageCursor::ProcessChild(position)) => Some(*position),
					_ => None,
				};
				let (children, child_cursor, more) = crate::propagate!(
					Self::get_storage_process_children_page(
						txn,
						subspace,
						process,
						after,
						storage_relation_batch_size,
					)
					.await
				);
				relationships.extend(children.into_iter().map(UsageRelationship::Process));
				if more {
					return Ok(ControlFlow::Break((
						relationships,
						Some(UsageCursor::ProcessChild(child_cursor.unwrap())),
					)));
				}
				if relationships.len() == storage_relation_batch_size {
					return Ok(ControlFlow::Break((
						relationships,
						Some(UsageCursor::ProcessObject(None)),
					)));
				}
				None
			},
			Some(UsageCursor::ProcessObject(cursor)) => cursor.as_ref(),
			Some(
				UsageCursor::Object(_)
				| UsageCursor::ObjectAccount(_)
				| UsageCursor::ProcessAccount(_),
			) => unreachable!(),
		};
		let limit = storage_relation_batch_size - relationships.len();
		let (objects, more) = crate::propagate!(
			Self::get_storage_process_objects_page(
				txn,
				subspace,
				process,
				process_object_cursor,
				limit,
			)
			.await
		);
		let cursor = objects.last().map(|(object, kind)| ProcessObjectCursor {
			kind: *kind,
			object: object.clone(),
		});
		relationships.extend(
			objects
				.into_iter()
				.map(|(object, kind)| UsageRelationship::Object(object, Some(kind))),
		);
		let cursor = more.then_some(UsageCursor::ProcessObject(cursor));

		Ok(ControlFlow::Break((relationships, cursor)))
	}

	async fn get_storage_process_children_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		process: &tg::process::Id,
		after: Option<i64>,
		storage_relation_batch_size: usize,
	) -> tg::Result<ControlFlow<(Vec<tg::process::Id>, Option<i64>, bool), fdb::FdbError>> {
		let process_bytes = process.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				KeyKind::ProcessChild.to_i32().unwrap(),
				process_bytes.as_ref(),
			),
		);
		let mut range = fdb::RangeOption {
			limit: Some(storage_relation_batch_size + 1),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		if let Some(after) = after {
			let position = after
				.checked_add(1)
				.ok_or_else(|| tg::error!("the process has too many children"))?;
			let begin = Self::pack(
				subspace,
				&(
					KeyKind::ProcessChild.to_i32().unwrap(),
					process_bytes.as_ref(),
					position,
				),
			);
			range.begin = fdb::KeySelector::first_greater_or_equal(begin);
		}
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let mut children = entries
			.iter()
			.map(|entry| {
				let crate::Key::Process(crate::process::Key::ProcessChild {
					child, position, ..
				}) = Self::unpack(subspace, entry.key())?
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok((child, position))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let more = children.len() > storage_relation_batch_size;
		children.truncate(storage_relation_batch_size);
		let cursor = children.last().map(|(_, position)| *position);
		let children = children.into_iter().map(|(child, _)| child).collect();

		Ok(ControlFlow::Break((children, cursor, more)))
	}

	async fn get_storage_process_objects_page(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		process: &tg::process::Id,
		after: Option<&ProcessObjectCursor>,
		limit: usize,
	) -> tg::Result<
		ControlFlow<
			(
				Vec<(tg::object::Id, tangram_index::process::object::Kind)>,
				bool,
			),
			fdb::FdbError,
		>,
	> {
		let process_bytes = process.to_bytes();
		let prefix = Self::pack(
			subspace,
			&(
				KeyKind::ProcessObject.to_i32().unwrap(),
				process_bytes.as_ref(),
			),
		);
		let mut range = fdb::RangeOption {
			limit: Some(limit + 1),
			mode: fdb::options::StreamingMode::WantAll,
			..fdb::RangeOption::from(&Subspace::from_bytes(prefix))
		};
		if let Some(after) = after {
			let key = crate::Key::Process(crate::process::Key::ProcessObject {
				kind: after.kind,
				object: after.object.clone(),
				process: process.clone(),
			});
			let mut begin = Self::pack(subspace, &key);
			begin.push(0);
			range.begin = fdb::KeySelector::first_greater_or_equal(begin);
		}
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let mut objects = entries
			.iter()
			.map(|entry| {
				let crate::Key::Process(crate::process::Key::ProcessObject {
					kind, object, ..
				}) = Self::unpack(subspace, entry.key())?
				else {
					return Err(tg::error!("unexpected key type"));
				};
				Ok((object, kind))
			})
			.collect::<tg::Result<Vec<_>>>()?;
		let more = objects.len() > limit;
		objects.truncate(limit);

		Ok(ControlFlow::Break((objects, more)))
	}

	async fn schedule_update_node_clean(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = match id {
			tg::Either::Left(id) => {
				let Some(object) = crate::propagate!(
					Self::try_get_object_record_with_transaction(txn, subspace, id).await
				) else {
					Self::clear_update_propagated_versions(txn, subspace, id.to_bytes().as_ref());
					return Ok(ControlFlow::Break(()));
				};
				let partition = Self::partition_for_id(id.to_bytes().as_ref(), partition_total);
				crate::clean::Key::Object {
					id: id.clone(),
					partition,
					touched_at: object.touched_at,
				}
			},
			tg::Either::Right(id) => {
				let Some(process) = crate::propagate!(
					Self::try_get_process_with_transaction(txn, subspace, id).await
				) else {
					Self::clear_update_propagated_versions(txn, subspace, id.to_bytes().as_ref());
					return Ok(ControlFlow::Break(()));
				};
				let partition = Self::partition_for_id(id.to_bytes().as_ref(), partition_total);
				crate::clean::Key::Process {
					id: id.clone(),
					partition,
					touched_at: process.touched_at,
				}
			},
		};
		let key = crate::Key::Clean(key);
		txn.set(&Self::pack(subspace, &key), &[]);

		Ok(ControlFlow::Break(()))
	}

	async fn update_object(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		// Read the object and its children.
		let key = crate::Key::Object(crate::object::Key::ObjectStorageAndMetadata(id.clone()));
		let key = Self::pack(subspace, &key);
		let (bytes, children) = futures::join!(
			txn.get(&key, false),
			crate::page::collect(|after| async move {
				Self::get_object_children_page_with_transaction(
					txn,
					subspace,
					id,
					after.as_deref(),
					crate::page::PAGE_SIZE,
				)
				.await
			}),
		);
		let bytes = crate::retry!(bytes);
		let Some(bytes) = bytes else {
			return Ok(ControlFlow::Break(false));
		};
		let mut object = tangram_index::object::StorageAndMetadata::deserialize(&bytes)?;
		let children = crate::propagate!(children);

		// Skip reading the children of an object that an update can no longer change.
		if object.complete() {
			return Ok(ControlFlow::Break(false));
		}

		let child_objects = {
			let result = future::try_join_all(children.iter().map(|child| {
				Self::try_get_object_storage_and_metadata_with_transaction(txn, subspace, child)
			}))
			.await;
			let results = result?;
			let mut values = Vec::with_capacity(results.len());
			for result in results {
				let value = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				values.push(value);
			}
			values
		};
		let mut changed = false;

		if object.storage.contains(tg::object::storage::Set::NODE)
			&& !object.storage.contains(tg::object::storage::Set::SUBTREE)
		{
			let value = child_objects.iter().all(|child| {
				child.as_ref().is_some_and(|object| {
					object.storage.contains(tg::object::storage::Set::SUBTREE)
				})
			});
			if value {
				object.storage.insert(tg::object::storage::Set::SUBTREE);
				changed = true;
			}
		}

		if object.metadata.subtree.count.is_none() {
			let value = child_objects
				.iter()
				.map(|option| {
					option
						.as_ref()
						.and_then(|child| child.metadata.subtree.count)
				})
				.sum::<Option<u64>>();
			if let Some(value) = value {
				let value = 1 + value;
				object.metadata.subtree.count = Some(value);
				changed = true;
			}
		}

		if object.metadata.subtree.depth.is_none() {
			let value = child_objects
				.iter()
				.map(|option| {
					option
						.as_ref()
						.and_then(|child| child.metadata.subtree.depth)
				})
				.try_fold(0u64, |output, value| value.map(|value| output.max(value)));
			if let Some(value) = value {
				let value = 1 + value;
				object.metadata.subtree.depth = Some(value);
				changed = true;
			}
		}

		if object.metadata.subtree.size.is_none() {
			let value = child_objects
				.iter()
				.map(|option| {
					option
						.as_ref()
						.and_then(|child| child.metadata.subtree.size)
				})
				.sum::<Option<u64>>();
			if let Some(value) = value {
				let value = object.metadata.node.size + value;
				object.metadata.subtree.size = Some(value);
				changed = true;
			}
		}

		if object.metadata.subtree.solvable.is_none() {
			let value = child_objects
				.iter()
				.map(|option| {
					option
						.as_ref()
						.and_then(|child| child.metadata.subtree.solvable)
				})
				.try_fold(object.metadata.node.solvable, |output, value| {
					value.map(|value| output || value)
				});
			if let Some(value) = value {
				object.metadata.subtree.solvable = Some(value);
				changed = true;
			}
		}

		if object.metadata.subtree.solved.is_none() {
			let value = child_objects
				.iter()
				.map(|option| {
					option
						.as_ref()
						.and_then(|child| child.metadata.subtree.solved)
				})
				.try_fold(object.metadata.node.solved, |output, value| {
					value.map(|value| output && value)
				});
			if let Some(value) = value {
				object.metadata.subtree.solved = Some(value);
				changed = true;
			}
		}

		if changed {
			let value = object
				.serialize()
				.map_err(|error| tg::error!(!error, "failed to serialize the object"))?;
			txn.set(&key, &value);
		}

		Ok(ControlFlow::Break(changed))
	}

	async fn update_object_permissions_for_subject(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		subject: &tg::authorization::Subject,
		prefetched: Option<&[tangram_index::delegation::put::Arg]>,
		time_to_touch: std::time::Duration,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		// Read the object, the subject's permission entries, and the delegations to the subject with their source permission entries.
		let resource = tg::Id::from(id.clone());
		let delegations_future = async {
			let fetched;
			let delegations = if let Some(delegations) = prefetched {
				delegations
			} else {
				fetched =
					crate::propagate!(Self::object_delegations(txn, subspace, id, subject).await);
				&fetched
			};
			let results = future::try_join_all(delegations.iter().map(|delegation| {
				Self::get_resource_permission_entries_for_subject_with_transaction(
					txn,
					subspace,
					&resource,
					&delegation.source,
				)
			}))
			.await?;
			let mut output = Vec::with_capacity(delegations.len());
			for (delegation, result) in delegations.iter().zip(results) {
				let source_entries = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				output.push((delegation.clone(), source_entries));
			}
			Ok(ControlFlow::Break(output))
		};
		let (indexed, entries, delegations) = futures::try_join!(
			async {
				if prefetched.is_some() {
					return Ok(ControlFlow::Break(true));
				}
				let object = crate::propagate!(
					Self::try_get_object_record_with_transaction(txn, subspace, id).await
				);
				Ok(ControlFlow::Break(object.is_some()))
			},
			Self::get_resource_permission_entries_for_subject_with_transaction(
				txn, subspace, &resource, subject
			),
			delegations_future,
		)?;
		let indexed = match indexed {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let entries = match entries {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let delegations = match delegations {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Derive the expected permissions from the delegations.
		let node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let mut expected = BTreeSet::new();
		for (delegation, source_entries) in delegations {
			for permission in [node, subtree] {
				let Some(cover) = Self::permission_entries_cover_expires_at(
					&source_entries,
					&delegation.source,
					permission,
				) else {
					continue;
				};
				let expires_at =
					Self::min_expires_at(cover.expires_at, Some(delegation.expires_at));
				if !Self::has_non_materialized_cover(&entries, subject, permission, expires_at) {
					expected.insert((subject.clone(), permission, expires_at));
				}
			}
		}
		// Recompute node proofs so a removed delegation cannot sustain its own subtree permission.
		let mut nodes = entries
			.iter()
			.filter(|entry| entry.permission == node)
			.filter_map(|entry| {
				let mut entry = entry.clone();
				entry.materialized = None;
				entry
					.effective_expires_at()
					.map(|expires_at| (entry.subject, expires_at.timestamp()))
			})
			.collect::<Vec<_>>();
		nodes.extend(
			expected
				.iter()
				.filter(|(_, permission, _)| *permission == node)
				.map(|(subject, _, expires_at)| (subject.clone(), *expires_at)),
		);

		// Reading the children cannot improve on a permanent, non-materialized subtree permission.
		let child_cover = if indexed
			&& !nodes.is_empty()
			&& !Self::has_non_materialized_cover(&entries, subject, subtree, None)
		{
			crate::propagate!(
				Self::get_resources_covers_with_transaction(
					txn,
					subspace,
					|after: Option<Vec<u8>>| async move {
						let (children, cursor) = crate::propagate!(
							Self::get_object_children_page_with_transaction(
								txn,
								subspace,
								id,
								after.as_deref(),
								crate::page::PAGE_SIZE,
							)
							.await
						);
						let children = children.into_iter().map(tg::Id::from).collect();
						Ok::<_, tg::Error>(ControlFlow::Break((children, cursor)))
					},
					subject,
					[subtree],
				)
				.await
			)
			.0
			.remove(&subtree)
		} else {
			None
		};
		if let Some(child_cover) = child_cover {
			for (subject, entry_expires_at) in nodes {
				let expires_at = Self::min_expires_at(entry_expires_at, child_cover);
				if !Self::has_non_materialized_cover(&entries, &subject, subtree, expires_at) {
					expected.insert((subject, subtree, expires_at));
				}
			}
		}

		// Keep the longest proof when multiple sources establish the same permission.
		let mut covers = BTreeMap::new();
		for (subject, permission, expires_at) in expected {
			covers
				.entry((subject, permission))
				.and_modify(|current: &mut Option<i64>| {
					*current = match (*current, expires_at) {
						(Some(a), Some(b)) => Some(a.max(b)),
						_ => None,
					};
				})
				.or_insert(expires_at);
		}
		let expected = covers
			.into_iter()
			.map(|((subject, permission), expires_at)| (subject, permission, expires_at))
			.collect();
		let managed = BTreeSet::from([node, subtree]);

		// Keep the current materialized expirations that the expected expirations extend by less than the time to touch.
		let expected = Self::retain_materialized_expirations(&entries, expected, time_to_touch);

		let materialized_changed = crate::propagate!(
			Self::reconcile_materialized_permissions(
				txn,
				subspace,
				&resource,
				&entries,
				&expected,
				&managed,
				partition_total,
			)
			.await
		);

		// Promote only the permissions that remain after reconciliation.
		let entries = if materialized_changed {
			crate::propagate!(
				Self::get_resource_permission_entries_for_subject_with_transaction(
					txn, subspace, &resource, subject,
				)
				.await
			)
		} else {
			entries
		};
		let direct_changed = crate::propagate!(
			Self::promote_process_direct_permissions_for_subject(
				txn,
				subspace,
				id,
				subject,
				&entries,
				partition_total,
			)
			.await
		);

		Ok(ControlFlow::Break(direct_changed || materialized_changed))
	}

	async fn promote_process_direct_permissions_for_subject(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		subject: &tg::authorization::Subject,
		entries: &[crate::permission::PermissionEntry],
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let tg::authorization::Subject::Process(process) = subject else {
			return Ok(ControlFlow::Break(false));
		};
		let permissions = entries
			.iter()
			.filter(|entry| entry.direct != Some(tangram_index::permission::Expiration::Never))
			.filter(|entry| entry.effective_expires_at().is_some())
			.map(|entry| entry.permission)
			.collect::<BTreeSet<_>>();
		if permissions.is_empty() {
			return Ok(ControlFlow::Break(false));
		}
		let direct = crate::propagate!(
			Self::has_object_process_with_transaction(txn, subspace, id, process).await
		);
		let node = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Node,
		);
		let mut anchored = direct;
		if !anchored {
			let parents = crate::propagate!(
				crate::page::collect(|after| async move {
					Self::get_object_parents_page_with_transaction(
						txn,
						subspace,
						id,
						after.as_deref(),
						crate::page::PAGE_SIZE,
					)
					.await
				})
				.await
			);
			for parent in parents {
				let resource = tg::Id::from(parent);
				let entries = crate::propagate!(
					Self::get_resource_permission_entries_for_subject_with_transaction(
						txn, subspace, &resource, subject,
					)
					.await
				);
				if entries.iter().any(|entry| {
					entry.direct == Some(tangram_index::permission::Expiration::Never)
						&& entry.permission.implies(node)
				}) {
					anchored = true;
					break;
				}
			}
		}
		if !anchored {
			return Ok(ControlFlow::Break(false));
		}

		let resource = tg::Id::from(id.clone());
		let mut changed = false;
		for permission in permissions {
			if crate::propagate!(
				Self::put_permission_index_entry(
					txn,
					subspace,
					&crate::permission::PermissionIndexEntry {
						expires_at: None,
						permission,
						resource: &resource,
						subject,
					},
					crate::permission::PermissionSource::Direct,
					None,
					partition_total,
				)
				.await
			) {
				changed = true;
			}
		}

		Ok(ControlFlow::Break(changed))
	}

	async fn has_object_process_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		object: &tg::object::Id,
		process: &tg::process::Id,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let keys = [
			tangram_index::process::object::Kind::Command,
			tangram_index::process::object::Kind::Error,
			tangram_index::process::object::Kind::Log,
			tangram_index::process::object::Kind::Output,
		]
		.map(|kind| {
			let key = crate::Key::Object(crate::object::Key::ObjectProcess {
				object: object.clone(),
				kind,
				process: process.clone(),
			});
			Self::pack(subspace, &key)
		});
		let results = future::join_all(keys.iter().map(|key| txn.get(key, false))).await;
		let mut output = false;
		for result in results {
			let value = crate::retry!(result);
			output |= value.is_some();
		}

		Ok(ControlFlow::Break(output))
	}

	async fn reconcile_materialized_permissions(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		resource: &tg::Id,
		entries: &[crate::permission::PermissionEntry],
		expected: &BTreeSet<(
			tg::authorization::Subject,
			tg::authorization::Permission,
			Option<i64>,
		)>,
		managed: &BTreeSet<tg::authorization::Permission>,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let mut changed = false;
		let current = entries
			.iter()
			.filter(|entry| managed.contains(&entry.permission))
			.filter_map(|entry| {
				entry.materialized.map(|expires_at| {
					(
						entry.subject.clone(),
						entry.permission,
						expires_at.timestamp(),
					)
				})
			})
			.collect::<BTreeSet<_>>();
		for (subject, permission, expires_at) in current.difference(expected) {
			if crate::propagate!(
				Self::delete_permission_index_entry(
					txn,
					subspace,
					&crate::permission::PermissionIndexEntry {
						expires_at: *expires_at,
						permission: *permission,
						subject,
						resource,
					},
					crate::permission::PermissionSource::Materialized,
					partition_total,
				)
				.await
			) {
				changed = true;
			}
		}
		for (subject, permission, expires_at) in expected.difference(&current) {
			if crate::propagate!(
				Self::put_permission_index_entry(
					txn,
					subspace,
					&crate::permission::PermissionIndexEntry {
						expires_at: *expires_at,
						permission: *permission,
						subject,
						resource,
					},
					crate::permission::PermissionSource::Materialized,
					None,
					partition_total,
				)
				.await
			) {
				changed = true;
			}
		}
		Ok(ControlFlow::Break(changed))
	}

	async fn update_process_permissions(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		input: &ProcessPermissionInputs<'_>,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let mut expected = BTreeSet::new();

		// Derive the node object aspect permissions from the object covers, unless a non-materialized permission implies them.
		let mut aspects = BTreeMap::new();
		for (permission, expires_at) in input.object_covers {
			if !Self::has_implying_non_materialized_cover(
				input.entries,
				input.subject,
				*permission,
				*expires_at,
			) {
				expected.insert((input.subject.clone(), *permission, *expires_at));
				aspects.insert(*permission, *expires_at);
			}
		}

		// Derive the subtree permissions from the non-materialized node permissions, the node object aspect permissions derived above, and the child covers.
		for (source, target) in process_subtree_permissions() {
			let Some(child_cover) = input.child_covers.get(&target) else {
				continue;
			};
			let cover =
				Self::non_materialized_cover_expires_at(input.entries, input.subject, source)
					.map(|cover| cover.expires_at);
			let cover = match (cover, aspects.get(&source).copied()) {
				(Some(left), Some(right)) => Some(Self::max_expires_at(left, right)),
				(cover, None) | (None, cover) => cover,
			};
			let Some(cover) = cover else {
				continue;
			};
			let expires_at = Self::min_expires_at(cover, *child_cover);
			if !Self::has_non_materialized_cover(input.entries, input.subject, target, expires_at) {
				expected.insert((input.subject.clone(), target, expires_at));
			}
		}

		// Keep the current materialized expirations that the expected expirations extend by less than the time to touch.
		let expected =
			Self::retain_materialized_expirations(input.entries, expected, input.time_to_touch);

		// Reconcile the materialized permissions.
		let process = tg::authorization::Permission::Process;
		let managed = BTreeSet::from([
			process(tg::authorization::permission::process::Permission::NodeCommandObjects),
			process(tg::authorization::permission::process::Permission::NodeErrorObjects),
			process(tg::authorization::permission::process::Permission::NodeLogObjects),
			process(tg::authorization::permission::process::Permission::NodeOutputObjects),
			process(tg::authorization::permission::process::Permission::Subtree),
			process(tg::authorization::permission::process::Permission::SubtreeCommandObjects),
			process(tg::authorization::permission::process::Permission::SubtreeErrorObjects),
			process(tg::authorization::permission::process::Permission::SubtreeLogObjects),
			process(tg::authorization::permission::process::Permission::SubtreeOutputObjects),
		]);
		let changed = crate::propagate!(
			Self::reconcile_materialized_permissions(
				txn,
				subspace,
				input.resource,
				input.entries,
				&expected,
				&managed,
				partition_total,
			)
			.await
		);

		Ok(ControlFlow::Break(changed))
	}

	async fn update_process_permissions_for_subject(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		subject: &tg::authorization::Subject,
		time_to_touch: std::time::Duration,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		// Get the process and the subject's permission entries, which every materialized permission requires.
		let key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let key = Self::pack(subspace, &key);
		let resource = tg::Id::from(id.clone());
		let (bytes, entries) = futures::join!(
			txn.get(&key, false),
			Self::get_resource_permission_entries_for_subject_with_transaction(
				txn, subspace, &resource, subject,
			),
		);
		let bytes = crate::retry!(bytes);
		let Some(bytes) = bytes else {
			return Ok(ControlFlow::Break(false));
		};
		let process = tangram_index::process::Process::deserialize(&bytes)?;
		let entries = crate::propagate!(entries);
		if entries.is_empty() {
			return Ok(ControlFlow::Break(false));
		}

		// Get the object covers of the object aspects, only for a subject with a direct or grant permission on the process.
		let object_subtree = tg::authorization::Permission::Object(
			tg::authorization::permission::object::Permission::Subtree,
		);
		let anchored = entries
			.iter()
			.any(|entry| entry.grant || entry.direct.is_some());
		let mut aspects = if anchored {
			process_object_aspect_permissions(&process.set)
		} else {
			Vec::new()
		};

		// Skip the object aspects for a subject that has them inherently, as the process itself or one of its parents.
		if !aspects.is_empty()
			&& let tg::authorization::Subject::Process(subject_process) = subject
		{
			let inherent = subject_process == id
				|| crate::propagate!(
					Self::is_related_with_transaction(
						txn,
						subspace,
						Relation::ProcessParents(id),
						&subject_process.clone().into(),
					)
					.await
				);
			if inherent {
				aspects.clear();
			}
		}

		// Get the object covers of the object aspects, reading the objects of each kind only while every object read so far is covered.
		let results = future::try_join_all(aspects.iter().map(|(kind, _)| {
			let kind = *kind;
			Self::get_resources_covers_with_transaction(
				txn,
				subspace,
				move |after: Option<Vec<u8>>| async move {
					let (objects, cursor) = crate::propagate!(
						Self::get_process_objects_page_with_transaction(
							txn,
							subspace,
							id,
							Some(kind),
							after.as_deref(),
							crate::page::PAGE_SIZE,
						)
						.await
					);
					let objects = objects
						.into_iter()
						.map(|(object, _)| tg::Id::from(object))
						.collect();
					Ok::<_, tg::Error>(ControlFlow::Break((objects, cursor)))
				},
				subject,
				[object_subtree],
			)
		}))
		.await?;
		let mut object_covers = BTreeMap::new();
		for ((_, permission), result) in aspects.into_iter().zip(results) {
			let (mut covers, any) = match result {
				ControlFlow::Break(value) => value,
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			};
			if any && let Some(cover) = covers.remove(&object_subtree) {
				object_covers.insert(permission, cover);
			}
		}

		// Get the child covers of the subtree permissions whose node permissions the subject has, stopping once no child cover remains.
		let targets = process_subtree_permissions()
			.into_iter()
			.filter(|(source, _)| {
				Self::non_materialized_cover_expires_at(&entries, subject, *source).is_some()
					|| object_covers.contains_key(source)
			})
			.map(|(_, target)| target)
			.collect::<Vec<_>>();
		let child_covers = if targets.is_empty() {
			BTreeMap::new()
		} else {
			crate::propagate!(
				Self::get_resources_covers_with_transaction(
					txn,
					subspace,
					|after: Option<Vec<u8>>| async move {
						let (children, cursor) = crate::propagate!(
							Self::get_process_children_page_with_transaction(
								txn,
								subspace,
								id,
								after.as_deref(),
								crate::page::PAGE_SIZE,
							)
							.await
						);
						let children = children.into_iter().map(tg::Id::from).collect();
						Ok::<_, tg::Error>(ControlFlow::Break((children, cursor)))
					},
					subject,
					targets,
				)
				.await
			)
			.0
		};

		// Update the materialized permissions.
		let entry = ProcessPermissionInputs {
			child_covers: &child_covers,
			entries: &entries,
			object_covers: &object_covers,
			resource: &resource,
			subject,
			time_to_touch,
		};
		let changed = crate::propagate!(
			Self::update_process_permissions(txn, subspace, &entry, partition_total).await
		);

		Ok(ControlFlow::Break(changed))
	}

	async fn get_resources_covers_with_transaction<F, Fut>(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		mut get_page: F,
		subject: &tg::authorization::Subject,
		permissions: impl IntoIterator<Item = tg::authorization::Permission>,
	) -> tg::Result<
		ControlFlow<(BTreeMap<tg::authorization::Permission, Option<i64>>, bool), fdb::FdbError>,
	>
	where
		F: FnMut(Option<Vec<u8>>) -> Fut,
		Fut: Future<Output = tg::Result<ControlFlow<crate::page::Page<tg::Id>, fdb::FdbError>>>,
	{
		let mut covers = permissions
			.into_iter()
			.map(|permission| (permission, None))
			.collect::<BTreeMap<_, _>>();
		let mut any = false;
		let mut after = None;
		while !covers.is_empty() {
			let (resources, cursor) = crate::propagate!(get_page(after.take()).await);
			for chunk in resources.chunks(PERMISSION_ENTRIES_READ_CHUNK_SIZE) {
				if covers.is_empty() {
					break;
				}
				any = true;
				let results = future::try_join_all(chunk.iter().map(|resource| {
					Self::get_resource_permission_entries_for_subject_with_transaction(
						txn, subspace, resource, subject,
					)
				}))
				.await?;
				for result in results {
					let entries = match result {
						ControlFlow::Break(value) => value,
						ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
					};
					Self::retain_permission_entries_covers(&mut covers, &entries, subject);
				}
			}
			let Some(cursor) = cursor else {
				break;
			};
			after = Some(cursor);
		}
		Ok(ControlFlow::Break((covers, any)))
	}

	fn retain_permission_entries_covers(
		covers: &mut BTreeMap<tg::authorization::Permission, Option<i64>>,
		entries: &[crate::permission::PermissionEntry],
		subject: &tg::authorization::Subject,
	) {
		covers.retain(|permission, cover| {
			let Some(entry_cover) =
				Self::permission_entries_cover_expires_at(entries, subject, *permission)
			else {
				return false;
			};
			*cover = Self::min_expires_at(*cover, entry_cover.expires_at);
			true
		});
	}

	fn retain_materialized_expirations(
		entries: &[crate::permission::PermissionEntry],
		expected: BTreeSet<(
			tg::authorization::Subject,
			tg::authorization::Permission,
			Option<i64>,
		)>,
		time_to_touch: std::time::Duration,
	) -> BTreeSet<(
		tg::authorization::Subject,
		tg::authorization::Permission,
		Option<i64>,
	)> {
		let time_to_touch = i64::try_from(time_to_touch.as_secs()).unwrap_or(i64::MAX);
		expected
			.into_iter()
			.map(|(subject, permission, expires_at)| {
				let current = entries
					.iter()
					.filter(|entry| entry.subject == subject && entry.permission == permission)
					.find_map(|entry| entry.materialized);
				let expires_at = match (current, expires_at) {
					(
						Some(tangram_index::permission::Expiration::At(current)),
						Some(expires_at),
					) if expires_at > current && expires_at - current < time_to_touch => Some(current),
					_ => expires_at,
				};
				(subject, permission, expires_at)
			})
			.collect()
	}

	fn has_non_materialized_cover(
		entries: &[crate::permission::PermissionEntry],
		subject: &tg::authorization::Subject,
		permission: tg::authorization::Permission,
		expires_at: Option<i64>,
	) -> bool {
		entries.iter().any(|entry| {
			entry.subject == *subject
				&& entry.permission == permission
				&& entry.has_non_materialized_cover(expires_at)
		})
	}

	fn has_implying_non_materialized_cover(
		entries: &[crate::permission::PermissionEntry],
		subject: &tg::authorization::Subject,
		permission: tg::authorization::Permission,
		expires_at: Option<i64>,
	) -> bool {
		entries.iter().any(|entry| {
			entry.subject == *subject
				&& entry.permission.implies(permission)
				&& entry.has_non_materialized_cover(expires_at)
		})
	}

	fn non_materialized_cover_expires_at(
		entries: &[crate::permission::PermissionEntry],
		subject: &tg::authorization::Subject,
		permission: tg::authorization::Permission,
	) -> Option<PermissionCover> {
		entries
			.iter()
			.filter(|entry| entry.subject == *subject && entry.permission == permission)
			.filter_map(|entry| {
				let mut entry = entry.clone();
				entry.materialized = None;
				entry
					.effective_expires_at()
					.map(|expires_at| PermissionCover {
						expires_at: expires_at.timestamp(),
					})
			})
			.reduce(|left, right| PermissionCover {
				expires_at: Self::max_expires_at(left.expires_at, right.expires_at),
			})
	}

	fn permission_entries_cover_expires_at(
		entries: &[crate::permission::PermissionEntry],
		subject: &tg::authorization::Subject,
		permission: tg::authorization::Permission,
	) -> Option<PermissionCover> {
		entries
			.iter()
			.filter(|entry| entry.subject == *subject && entry.permission == permission)
			.filter_map(|entry| {
				entry
					.effective_expires_at()
					.map(|expires_at| PermissionCover {
						expires_at: expires_at.timestamp(),
					})
			})
			.reduce(|left, right| PermissionCover {
				expires_at: Self::max_expires_at(left.expires_at, right.expires_at),
			})
	}

	fn max_expires_at(left: Option<i64>, right: Option<i64>) -> Option<i64> {
		match (left, right) {
			(None, _) | (_, None) => None,
			(Some(left), Some(right)) => Some(left.max(right)),
		}
	}

	fn min_expires_at(left: Option<i64>, right: Option<i64>) -> Option<i64> {
		match (left, right) {
			(None, expires_at) | (expires_at, None) => expires_at,
			(Some(left), Some(right)) => Some(left.min(right)),
		}
	}

	async fn update_process(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		max_process_depth: Option<u64>,
	) -> tg::Result<ControlFlow<ProcessOutput, fdb::FdbError>> {
		// Read the process, its children, and its objects.
		let process_key = crate::Key::Process(crate::process::Key::Process(id.clone()));
		let process_key = Self::pack(subspace, &process_key);
		let children_future = async {
			let children = crate::propagate!(
				crate::page::collect(|after| async move {
					Self::get_process_children_page_with_transaction(
						txn,
						subspace,
						id,
						after.as_deref(),
						crate::page::PAGE_SIZE,
					)
					.await
				})
				.await
			);
			let children = {
				let result = future::try_join_all(
					children
						.iter()
						.map(|child| Self::try_get_process_with_transaction(txn, subspace, child)),
				)
				.await;
				let results = result?;
				let mut values = Vec::with_capacity(results.len());
				for result in results {
					let value = match result {
						ControlFlow::Break(value) => value,
						ControlFlow::Continue(error) => {
							return Ok(ControlFlow::Continue(error));
						},
					};
					values.push(value);
				}
				values
			};

			Ok::<_, tg::Error>(ControlFlow::Break(children))
		};

		let objects_future = async {
			let objects = crate::propagate!(
				crate::page::collect(|after| async move {
					Self::get_process_objects_page_with_transaction(
						txn,
						subspace,
						id,
						None,
						after.as_deref(),
						crate::page::PAGE_SIZE,
					)
					.await
				})
				.await
			);
			let results = future::try_join_all(objects.iter().map(|(object_id, _)| {
				Self::try_get_object_storage_and_metadata_with_transaction(txn, subspace, object_id)
			}))
			.await?;
			let mut command_objects: Vec<Option<tangram_index::object::StorageAndMetadata>> =
				Vec::new();
			let mut error_objects: Vec<Option<tangram_index::object::StorageAndMetadata>> =
				Vec::new();
			let mut log_objects: Vec<Option<tangram_index::object::StorageAndMetadata>> =
				Vec::new();
			let mut output_objects: Vec<Option<tangram_index::object::StorageAndMetadata>> =
				Vec::new();
			for ((_, kind), result) in objects.iter().zip(results) {
				let object = match result {
					ControlFlow::Break(value) => value,
					ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
				};
				match kind {
					tangram_index::process::object::Kind::Command => {
						command_objects.push(object);
					},
					tangram_index::process::object::Kind::Error => {
						error_objects.push(object);
					},
					tangram_index::process::object::Kind::Log => {
						log_objects.push(object);
					},
					tangram_index::process::object::Kind::Output => {
						output_objects.push(object);
					},
				}
			}

			Ok::<_, tg::Error>(ControlFlow::Break((
				command_objects,
				error_objects,
				log_objects,
				output_objects,
			)))
		};
		let (bytes, children, objects) = futures::join!(
			txn.get(&process_key, false),
			children_future,
			objects_future,
		);
		let bytes = crate::retry!(bytes);
		let Some(bytes) = bytes else {
			let output = ProcessOutput {
				changed: false,
				depth_exceeded: false,
			};
			return Ok(ControlFlow::Break(output));
		};
		let mut process = tangram_index::process::Process::deserialize(&bytes)?;
		let children = crate::propagate!(children);
		let objects = crate::propagate!(objects);
		let (command_objects, error_objects, log_objects, output_objects) = objects;

		let mut changed = false;

		let depth = children
			.iter()
			.map(|option| {
				option
					.as_ref()
					.and_then(|child| child.metadata.subtree.depth)
			})
			.try_fold(0u64, |output, value| value.map(|value| output.max(value)))
			.map(|depth| depth + 1);
		if let Some(depth) = depth
			&& process
				.metadata
				.subtree
				.depth
				.is_none_or(|current| depth > current)
		{
			process.metadata.subtree.depth = Some(depth);
			changed = true;
		}

		let depth_exceeded = max_process_depth.is_some_and(|max_depth| {
			process
				.metadata
				.subtree
				.depth
				.is_some_and(|depth| depth > max_depth)
				&& process.status.is_some_and(|status| !status.is_finished())
		});

		if process.set.command_objects {
			if process.metadata.node.command_objects.count.is_none() {
				let value = command_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.count)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.command_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.command_objects.depth.is_none() {
				let value = command_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.depth)
					})
					.try_fold(0u64, |output, value| value.map(|value| output.max(value)));
				if let Some(value) = value {
					process.metadata.node.command_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.command_objects.size.is_none() {
				let value = command_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.size)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.command_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.command_objects.solvable.is_none() {
				let value = command_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solvable)
					})
					.try_fold(false, |output, value| value.map(|value| output || value));
				if let Some(value) = value {
					process.metadata.node.command_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.command_objects.solved.is_none() {
				let value = command_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solved)
					})
					.try_fold(true, |output, value| value.map(|value| output && value));
				if let Some(value) = value {
					process.metadata.node.command_objects.solved = Some(value);
					changed = true;
				}
			}
		}

		if process.set.error_objects {
			if process.metadata.node.error_objects.count.is_none() {
				let value = error_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.count)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.error_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.error_objects.depth.is_none() {
				let value = error_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.depth)
					})
					.try_fold(0u64, |output, value| value.map(|value| output.max(value)));
				if let Some(value) = value {
					process.metadata.node.error_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.error_objects.size.is_none() {
				let value = error_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.size)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.error_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.error_objects.solvable.is_none() {
				let value = error_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solvable)
					})
					.try_fold(false, |output, value| value.map(|value| output || value));
				if let Some(value) = value {
					process.metadata.node.error_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.error_objects.solved.is_none() {
				let value = error_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solved)
					})
					.try_fold(true, |output, value| value.map(|value| output && value));
				if let Some(value) = value {
					process.metadata.node.error_objects.solved = Some(value);
					changed = true;
				}
			}
		}

		if process.set.log_objects {
			if process.metadata.node.log_objects.count.is_none() {
				let value = log_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.count)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.log_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.log_objects.depth.is_none() {
				let value = log_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.depth)
					})
					.try_fold(0u64, |output, value| value.map(|value| output.max(value)));
				if let Some(value) = value {
					process.metadata.node.log_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.log_objects.size.is_none() {
				let value = log_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.size)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.log_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.log_objects.solvable.is_none() {
				let value = log_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solvable)
					})
					.try_fold(false, |output, value| value.map(|value| output || value));
				if let Some(value) = value {
					process.metadata.node.log_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.log_objects.solved.is_none() {
				let value = log_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solved)
					})
					.try_fold(true, |output, value| value.map(|value| output && value));
				if let Some(value) = value {
					process.metadata.node.log_objects.solved = Some(value);
					changed = true;
				}
			}
		}

		if process.set.output_objects {
			if process.metadata.node.output_objects.count.is_none() {
				let value = output_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.count)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.output_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.output_objects.depth.is_none() {
				let value = output_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.depth)
					})
					.try_fold(0u64, |output, value| value.map(|value| output.max(value)));
				if let Some(value) = value {
					process.metadata.node.output_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.output_objects.size.is_none() {
				let value = output_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.size)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					process.metadata.node.output_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.output_objects.solvable.is_none() {
				let value = output_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solvable)
					})
					.try_fold(false, |output, value| value.map(|value| output || value));
				if let Some(value) = value {
					process.metadata.node.output_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.node.output_objects.solved.is_none() {
				let value = output_objects
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|object| object.metadata.subtree.solved)
					})
					.try_fold(true, |output, value| value.map(|value| output && value));
				if let Some(value) = value {
					process.metadata.node.output_objects.solved = Some(value);
					changed = true;
				}
			}
		}

		if process.set.children {
			if process.metadata.subtree.count.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.count)
					})
					.sum::<Option<u64>>();
				if let Some(value) = value {
					let value = 1 + value;
					process.metadata.subtree.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.command_objects.count.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.command_objects.count)
					})
					.fold(
						process.metadata.node.command_objects.count,
						|output, value| output.and_then(|output| value.map(|value| output + value)),
					);
				if let Some(value) = value {
					process.metadata.subtree.command_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.command_objects.depth.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.command_objects.depth)
					})
					.fold(
						process.metadata.node.command_objects.depth,
						|output, value| {
							output.and_then(|output| value.map(|value| output.max(value)))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.command_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.command_objects.size.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.command_objects.size)
					})
					.fold(
						process.metadata.node.command_objects.size,
						|output, value| output.and_then(|output| value.map(|value| output + value)),
					);
				if let Some(value) = value {
					process.metadata.subtree.command_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.command_objects.solvable.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.command_objects.solvable)
					})
					.fold(
						process.metadata.node.command_objects.solvable,
						|output, value| {
							output.and_then(|output| value.map(|value| output || value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.command_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.command_objects.solved.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.command_objects.solved)
					})
					.fold(
						process.metadata.node.command_objects.solved,
						|output, value| {
							output.and_then(|output| value.map(|value| output && value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.command_objects.solved = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.error_objects.count.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.error_objects.count)
					})
					.fold(
						process.metadata.node.error_objects.count,
						|output, value| output.and_then(|output| value.map(|value| output + value)),
					);
				if let Some(value) = value {
					process.metadata.subtree.error_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.error_objects.depth.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.error_objects.depth)
					})
					.fold(
						process.metadata.node.error_objects.depth,
						|output, value| {
							output.and_then(|output| value.map(|value| output.max(value)))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.error_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.error_objects.size.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.error_objects.size)
					})
					.fold(process.metadata.node.error_objects.size, |output, value| {
						output.and_then(|output| value.map(|value| output + value))
					});
				if let Some(value) = value {
					process.metadata.subtree.error_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.error_objects.solvable.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.error_objects.solvable)
					})
					.fold(
						process.metadata.node.error_objects.solvable,
						|output, value| {
							output.and_then(|output| value.map(|value| output || value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.error_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.error_objects.solved.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.error_objects.solved)
					})
					.fold(
						process.metadata.node.error_objects.solved,
						|output, value| {
							output.and_then(|output| value.map(|value| output && value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.error_objects.solved = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.log_objects.count.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.log_objects.count)
					})
					.fold(process.metadata.node.log_objects.count, |output, value| {
						output.and_then(|output| value.map(|value| output + value))
					});
				if let Some(value) = value {
					process.metadata.subtree.log_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.log_objects.depth.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.log_objects.depth)
					})
					.fold(process.metadata.node.log_objects.depth, |output, value| {
						output.and_then(|output| value.map(|value| output.max(value)))
					});
				if let Some(value) = value {
					process.metadata.subtree.log_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.log_objects.size.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.log_objects.size)
					})
					.fold(process.metadata.node.log_objects.size, |output, value| {
						output.and_then(|output| value.map(|value| output + value))
					});
				if let Some(value) = value {
					process.metadata.subtree.log_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.log_objects.solvable.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.log_objects.solvable)
					})
					.fold(
						process.metadata.node.log_objects.solvable,
						|output, value| {
							output.and_then(|output| value.map(|value| output || value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.log_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.log_objects.solved.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.log_objects.solved)
					})
					.fold(process.metadata.node.log_objects.solved, |output, value| {
						output.and_then(|output| value.map(|value| output && value))
					});
				if let Some(value) = value {
					process.metadata.subtree.log_objects.solved = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.output_objects.count.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.output_objects.count)
					})
					.fold(
						process.metadata.node.output_objects.count,
						|output, value| output.and_then(|output| value.map(|value| output + value)),
					);
				if let Some(value) = value {
					process.metadata.subtree.output_objects.count = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.output_objects.depth.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.output_objects.depth)
					})
					.fold(
						process.metadata.node.output_objects.depth,
						|output, value| {
							output.and_then(|output| value.map(|value| output.max(value)))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.output_objects.depth = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.output_objects.size.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.output_objects.size)
					})
					.fold(
						process.metadata.node.output_objects.size,
						|output, value| output.and_then(|output| value.map(|value| output + value)),
					);
				if let Some(value) = value {
					process.metadata.subtree.output_objects.size = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.output_objects.solvable.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.output_objects.solvable)
					})
					.fold(
						process.metadata.node.output_objects.solvable,
						|output, value| {
							output.and_then(|output| value.map(|value| output || value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.output_objects.solvable = Some(value);
					changed = true;
				}
			}

			if process.metadata.subtree.output_objects.solved.is_none() {
				let value = children
					.iter()
					.map(|option| {
						option
							.as_ref()
							.and_then(|child| child.metadata.subtree.output_objects.solved)
					})
					.fold(
						process.metadata.node.output_objects.solved,
						|output, value| {
							output.and_then(|output| value.map(|value| output && value))
						},
					);
				if let Some(value) = value {
					process.metadata.subtree.output_objects.solved = Some(value);
					changed = true;
				}
			}
		}

		if process.set.command_objects
			&& !process
				.storage
				.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS)
		{
			let value = command_objects.iter().all(|option| {
				option.as_ref().is_some_and(|object| {
					object.storage.contains(tg::object::storage::Set::SUBTREE)
				})
			});
			if value {
				process
					.storage
					.insert(tg::process::storage::Set::NODE_COMMAND_OBJECTS);
				changed = true;
			}
		}

		if process.set.error_objects
			&& !process
				.storage
				.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS)
		{
			let value = error_objects.iter().all(|option| {
				option.as_ref().is_some_and(|object| {
					object.storage.contains(tg::object::storage::Set::SUBTREE)
				})
			});
			if value {
				process
					.storage
					.insert(tg::process::storage::Set::NODE_ERROR_OBJECTS);
				changed = true;
			}
		}

		if process.set.log_objects
			&& !process
				.storage
				.contains(tg::process::storage::Set::NODE_LOG_OBJECTS)
		{
			let value = log_objects.iter().all(|option| {
				option.as_ref().is_some_and(|object| {
					object.storage.contains(tg::object::storage::Set::SUBTREE)
				})
			});
			if value {
				process
					.storage
					.insert(tg::process::storage::Set::NODE_LOG_OBJECTS);
				changed = true;
			}
		}

		if process.set.output_objects
			&& !process
				.storage
				.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS)
		{
			let value = output_objects.iter().all(|option| {
				option.as_ref().is_some_and(|object| {
					object.storage.contains(tg::object::storage::Set::SUBTREE)
				})
			});
			if value {
				process
					.storage
					.insert(tg::process::storage::Set::NODE_OUTPUT_OBJECTS);
				changed = true;
			}
		}

		if process.set.children
			&& process.storage.contains(tg::process::storage::Set::NODE)
			&& !process.storage.contains(tg::process::storage::Set::SUBTREE)
		{
			let value = children.iter().all(|child| {
				child
					.as_ref()
					.is_some_and(|child| child.storage.contains(tg::process::storage::Set::SUBTREE))
			});
			if value {
				process.storage.insert(tg::process::storage::Set::SUBTREE);
				changed = true;
			}
		}

		if process.set.children {
			if !process
				.storage
				.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS)
				&& process
					.storage
					.contains(tg::process::storage::Set::NODE_COMMAND_OBJECTS)
			{
				let value = children.iter().all(|child| {
					child.as_ref().is_some_and(|child| {
						child
							.storage
							.contains(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS)
					})
				});
				if value {
					process
						.storage
						.insert(tg::process::storage::Set::SUBTREE_COMMAND_OBJECTS);
					changed = true;
				}
			}

			if !process
				.storage
				.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS)
				&& process
					.storage
					.contains(tg::process::storage::Set::NODE_ERROR_OBJECTS)
			{
				let value = children.iter().all(|child| {
					child.as_ref().is_some_and(|child| {
						child
							.storage
							.contains(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS)
					})
				});
				if value {
					process
						.storage
						.insert(tg::process::storage::Set::SUBTREE_ERROR_OBJECTS);
					changed = true;
				}
			}

			if !process
				.storage
				.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS)
				&& process
					.storage
					.contains(tg::process::storage::Set::NODE_LOG_OBJECTS)
			{
				let value = children.iter().all(|child| {
					child.as_ref().is_some_and(|child| {
						child
							.storage
							.contains(tg::process::storage::Set::SUBTREE_LOG_OBJECTS)
					})
				});
				if value {
					process
						.storage
						.insert(tg::process::storage::Set::SUBTREE_LOG_OBJECTS);
					changed = true;
				}
			}

			if !process
				.storage
				.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS)
				&& process
					.storage
					.contains(tg::process::storage::Set::NODE_OUTPUT_OBJECTS)
			{
				let value = children.iter().all(|child| {
					child.as_ref().is_some_and(|child| {
						child
							.storage
							.contains(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS)
					})
				});
				if value {
					process
						.storage
						.insert(tg::process::storage::Set::SUBTREE_OUTPUT_OBJECTS);
					changed = true;
				}
			}
		}

		if changed {
			let value = process
				.serialize()
				.map_err(|error| tg::error!(!error, "failed to serialize the process"))?;
			txn.set(&process_key, &value);
		}

		let output = ProcessOutput {
			changed,
			depth_exceeded,
		};

		Ok(ControlFlow::Break(output))
	}

	async fn enqueue_parents(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		version: &fdbt::Versionstamp,
		partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Read the nodes to propagate to.
		let nodes = match id {
			tg::Either::Left(id) => crate::propagate!(
				Self::get_object_propagation_nodes_with_transaction(
					txn, subspace, id, kind, version
				)
				.await
			),
			tg::Either::Right(id) => crate::propagate!(
				Self::get_process_propagation_nodes_with_transaction(
					txn, subspace, id, kind, version
				)
				.await
			),
		};

		// Enqueue a propagation for every node.
		let from_object = matches!(id, tg::Either::Left(_));
		let result = future::try_join_all(nodes.iter().map(|(id, kind)| {
			Self::enqueue_update_propagate(
				txn,
				subspace,
				id,
				kind,
				version,
				partition_total,
				from_object,
			)
		}))
		.await;
		for result in result? {
			match result {
				ControlFlow::Break(()) => (),
				ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
			}
		}

		Ok(ControlFlow::Break(()))
	}

	async fn enqueue_waiting_parents(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		version: &fdbt::Versionstamp,
		force: bool,
		partition_total: u64,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		// Read the propagations from the node to the parents that are waiting on it.
		let id_bytes = match id {
			tg::Either::Left(id) => id.to_bytes(),
			tg::Either::Right(id) => id.to_bytes(),
		};
		let prefix = Self::pack(
			subspace,
			&(KeyKind::Propagation.to_i32().unwrap(), id_bytes.as_ref()),
		);
		let entries = crate::propagate!(
			crate::page::collect(|after| {
				let prefix = prefix.clone();
				async move {
					Self::get_entry_page_with_transaction(
						txn,
						subspace,
						&prefix,
						after.as_deref(),
						crate::page::PAGE_SIZE,
					)
					.await
				}
			})
			.await
		);

		// Enqueue an update on each waiting parent with the child's version, so that waiters for the child's version also wait for its parents. A child that completes before a parent writes its propagation is seen by the parent's own update, which the parent's put enqueues.
		let propagations = !entries.is_empty();
		for (key, value) in entries {
			let crate::Key::Update(Key::Propagation { parent, .. }) = key else {
				return Err(tg::error!("unexpected key type"));
			};
			let propagated = if value.is_empty() {
				None
			} else {
				let bytes: [u8; 12] = value
					.as_slice()
					.try_into()
					.map_err(|_| tg::error!("invalid propagation version"))?;
				Some(fdbt::Versionstamp::from(bytes))
			};
			let older = propagated
				.as_ref()
				.is_none_or(|propagated| version < propagated);
			if !force && !older {
				continue;
			}

			// Record the version of the latest propagation to the parent.
			let key = crate::Key::Update(Key::Propagation {
				child: id.clone(),
				parent: parent.clone(),
			});
			txn.set(&Self::pack(subspace, &key), version.as_bytes());

			// Enqueue the update on the parent.
			let partition = Self::partition_for_node(&parent, partition_total);
			let key = crate::Key::Update(Key::StorageAndMetadataUpdate {
				id: parent,
				partition,
				source: StorageAndMetadataSource::Propagate,
				version: version.clone(),
			});
			let key = Self::pack(subspace, &key);
			txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
				.unwrap();
			txn.set(&key, &[]);
		}

		Ok(ControlFlow::Break(propagations))
	}

	async fn schedule_complete_node_propagation_clean(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		version: &fdbt::Versionstamp,
		cleaning_partition_total: u64,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		// Determine whether the node is complete.
		let complete =
			crate::propagate!(Self::is_node_complete_with_transaction(txn, subspace, id).await);
		if !complete {
			return Ok(ControlFlow::Break(()));
		}

		// Schedule the deletion of the propagations once the queue has advanced beyond the version, since every version propagated from the node is no newer than it.
		let id_bytes = match id {
			tg::Either::Left(id) => id.to_bytes(),
			tg::Either::Right(id) => id.to_bytes(),
		};
		let partition = Self::partition_for_id(id_bytes.as_ref(), cleaning_partition_total);
		let key = crate::Key::Update(Key::PropagationClean {
			id: id.clone(),
			partition,
			version: version.clone(),
		});
		txn.set(&Self::pack(subspace, &key), &[]);

		Ok(ControlFlow::Break(()))
	}

	pub(super) async fn is_node_complete_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let complete = match id {
			tg::Either::Left(id) => crate::propagate!(
				Self::try_get_object_storage_and_metadata_with_transaction(txn, subspace, id).await
			)
			.is_some_and(|object| object.complete()),
			tg::Either::Right(id) => {
				crate::propagate!(Self::try_get_process_with_transaction(txn, subspace, id).await)
					.is_some_and(|process| process.complete())
			},
		};
		Ok(ControlFlow::Break(complete))
	}

	async fn get_object_propagation_nodes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::object::Id,
		kind: &Kind,
		version: &fdbt::Versionstamp,
	) -> tg::Result<
		ControlFlow<Vec<(tg::Either<tg::object::Id, tg::process::Id>, Kind)>, fdb::FdbError>,
	> {
		// Read the delegations, the parents, and the processes.
		let delegations_future = async {
			let Kind::Permission(source) = kind else {
				return Ok(ControlFlow::Break(Vec::new()));
			};
			let prefix = Self::pack(
				subspace,
				&(
					crate::Kind::DelegationSource.to_i32().unwrap(),
					id.to_bytes().as_ref(),
					source.to_string(),
				),
			);
			Self::get_delegations_with_prefix(txn, subspace, &prefix, usize::MAX).await
		};
		let parents_future = async {
			match kind {
				Kind::Permission(subject) => {
					let resources = crate::propagate!(
						Self::get_related_resources_for_subject_with_transaction(
							txn,
							subspace,
							Relation::ObjectParents(id),
							subject,
							version,
						)
						.await
					);
					let parents = resources
						.into_iter()
						.map(tg::object::Id::try_from)
						.collect::<tg::Result<Vec<_>>>()?;
					Ok(ControlFlow::Break(parents))
				},
				Kind::Usage(_) => {
					crate::page::collect(|after| async move {
						Self::get_object_parents_page_with_transaction(
							txn,
							subspace,
							id,
							after.as_deref(),
							crate::page::PAGE_SIZE,
						)
						.await
					})
					.await
				},
			}
		};
		let processes_future = async {
			match kind {
				Kind::Permission(subject) => {
					let resources = crate::propagate!(
						Self::get_related_resources_for_subject_with_transaction(
							txn,
							subspace,
							Relation::ObjectProcesses(id),
							subject,
							version,
						)
						.await
					);
					let processes = resources
						.into_iter()
						.map(tg::process::Id::try_from)
						.collect::<tg::Result<Vec<_>>>()?;
					Ok(ControlFlow::Break(processes))
				},
				Kind::Usage(_) => {
					let processes = crate::propagate!(
						crate::page::collect(|after| async move {
							Self::get_object_processes_page_with_transaction(
								txn,
								subspace,
								id,
								after.as_deref(),
								crate::page::PAGE_SIZE,
							)
							.await
						})
						.await
					);
					let processes = processes
						.into_iter()
						.map(|(process, _)| process)
						.collect::<Vec<_>>();
					Ok(ControlFlow::Break(processes))
				},
			}
		};
		let (delegations, parents, processes) =
			futures::try_join!(delegations_future, parents_future, processes_future)?;
		let delegations = match delegations {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let parents = match parents {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};
		let processes = match processes {
			ControlFlow::Break(value) => value,
			ControlFlow::Continue(error) => return Ok(ControlFlow::Continue(error)),
		};

		// Collect the nodes.
		let nodes = delegations
			.into_iter()
			.map(|delegation| {
				(
					tg::Either::Left(id.clone()),
					Kind::Permission(delegation.subject),
				)
			})
			.chain(
				parents
					.into_iter()
					.map(|parent| (tg::Either::Left(parent), kind.clone())),
			)
			.chain(
				processes
					.into_iter()
					.map(|process| (tg::Either::Right(process), kind.clone())),
			)
			.collect::<Vec<_>>();

		Ok(ControlFlow::Break(nodes))
	}

	async fn get_process_propagation_nodes_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::process::Id,
		kind: &Kind,
		version: &fdbt::Versionstamp,
	) -> tg::Result<
		ControlFlow<Vec<(tg::Either<tg::object::Id, tg::process::Id>, Kind)>, fdb::FdbError>,
	> {
		let parents = match kind {
			Kind::Permission(subject) => crate::propagate!(
				Self::get_related_resources_for_subject_with_transaction(
					txn,
					subspace,
					Relation::ProcessParents(id),
					subject,
					version,
				)
				.await
			)
			.into_iter()
			.map(tg::process::Id::try_from)
			.collect::<tg::Result<Vec<_>>>()?,
			Kind::Usage(_) => crate::propagate!(
				crate::page::collect(|after| async move {
					Self::get_process_parents_page_with_transaction(
						txn,
						subspace,
						id,
						after.as_deref(),
						crate::page::PAGE_SIZE,
					)
					.await
				})
				.await
			),
		};
		let nodes = parents
			.into_iter()
			.map(|parent| (tg::Either::Right(parent), kind.clone()))
			.collect();

		Ok(ControlFlow::Break(nodes))
	}

	async fn get_related_resources_for_subject_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		relation: Relation<'_>,
		subject: &tg::authorization::Subject,
		version: &fdbt::Versionstamp,
	) -> tg::Result<ControlFlow<Vec<tg::Id>, fdb::FdbError>> {
		// Alternate between the relationships and the subject's current and recently removed permissions to bound the scan by the shorter side.
		let prefix = match relation {
			Relation::ObjectParents(id) => Self::pack(
				subspace,
				&(
					crate::Kind::ChildObject.to_i32().unwrap(),
					id.to_bytes().as_ref(),
				),
			),
			Relation::ObjectProcesses(id) => Self::pack(
				subspace,
				&(
					crate::Kind::ObjectProcess.to_i32().unwrap(),
					id.to_bytes().as_ref(),
				),
			),
			Relation::ProcessParents(id) => Self::pack(
				subspace,
				&(
					crate::Kind::ChildProcess.to_i32().unwrap(),
					id.to_bytes().as_ref(),
				),
			),
		};
		let related_subspace = Subspace::from_bytes(prefix);
		let range = fdb::RangeOption {
			mode: fdb::options::StreamingMode::Iterator,
			..fdb::RangeOption::from(&related_subspace)
		};
		let mut related_stream = txn.get_ranges_keyvalues(range, false);
		// A process never derives its own object aspects from its objects. Exclude
		// that key from the read conflict range as well as the propagation targets.
		// A child's permissions can still affect its parent's subtree permissions.
		let skip = match (relation, subject) {
			(Relation::ObjectProcesses(_), tg::authorization::Subject::Process(id)) => Some(id),
			_ => None,
		};
		let subject_entries = |kind: KeyKind| {
			let kind = kind.to_i32().unwrap();
			let subject = subject.to_string();
			let key = |id: &tg::Id| Self::pack(subspace, &(kind, &subject, id.to_bytes().as_ref()));
			let range = match relation {
				Relation::ObjectParents(_) => {
					let prefix = Self::pack(subspace, &(kind, &subject));
					fdb::RangeOption::from(&Subspace::from_bytes(prefix))
				},
				Relation::ObjectProcesses(_) | Relation::ProcessParents(_) => {
					// ID bytes sort by kind, then algorithm and body.
					let first = tg::Id::new(tg::id::Kind::Process, tg::id::Body::UuidV7([0; 16]));
					let last = tg::Id::new(tg::id::Kind::Process, tg::id::Body::Blake3([255; 32]));
					fdb::RangeOption {
						begin: fdb::KeySelector::first_greater_or_equal(key(&first)),
						end: fdb::KeySelector::first_greater_than(key(&last)),
						..Default::default()
					}
				},
			};
			let range = fdb::RangeOption {
				mode: fdb::options::StreamingMode::Iterator,
				..range
			};
			if let Some(id) = skip {
				let excluded = key(id);
				let mut before = range.clone();
				before.end = fdb::KeySelector::first_greater_or_equal(excluded.clone());
				let mut after = range;
				after.begin = fdb::KeySelector::first_greater_than(excluded);
				txn.get_ranges_keyvalues(before, false)
					.chain(txn.get_ranges_keyvalues(after, false))
					.boxed()
			} else {
				txn.get_ranges_keyvalues(range, false).boxed()
			}
		};
		let mut subject_stream = subject_entries(KeyKind::SubjectPermission)
			.chain(subject_entries(KeyKind::PermissionUpdateRemoved));
		let mut related = Vec::new();
		let mut resources = BTreeSet::new();
		let related_exhausted = loop {
			let result = related_stream.try_next().await;
			let Some(entry) = crate::retry!(result) else {
				break true;
			};
			let resource = match (relation, Self::unpack(subspace, entry.key())?) {
				(
					Relation::ObjectParents(_),
					crate::Key::Object(crate::object::Key::ChildObject { object, .. }),
				) => tg::Id::from(object),
				(
					Relation::ObjectProcesses(_),
					crate::Key::Object(crate::object::Key::ObjectProcess { process, .. }),
				)
				| (
					Relation::ProcessParents(_),
					crate::Key::Process(crate::process::Key::ChildProcess {
						parent: process, ..
					}),
				) => tg::Id::from(process),
				_ => return Err(tg::error!("unexpected key type")),
			};
			if skip.is_some_and(|id| **id == resource) {
				continue;
			}
			related.push(resource);
			let result = subject_stream.try_next().await;
			let Some(entry) = crate::retry!(result) else {
				break false;
			};
			let resource = match Self::unpack(subspace, entry.key())? {
				crate::Key::Permission(crate::permission::Key::SubjectPermission {
					resource,
					..
				}) => resource,
				crate::Key::Update(Key::RemovedPermission { resource, .. }) => {
					if entry.value() <= version.as_bytes().as_slice() {
						continue;
					}
					resource
				},
				_ => return Err(tg::error!("unexpected key type")),
			};
			resources.insert(resource);
		};
		drop(related_stream);
		drop(subject_stream);

		// Include a removed permission only when its propagation must be repeated at an older version.
		let mut output = Vec::new();
		if related_exhausted {
			for resource in related {
				if crate::propagate!(
					Self::needs_permission_update(txn, subspace, &resource, subject, version).await
				) {
					output.push(resource);
				}
			}
		} else {
			for resource in resources {
				if crate::propagate!(
					Self::is_related_with_transaction(txn, subspace, relation, &resource).await
				) {
					output.push(resource);
				}
			}
		}

		Ok(ControlFlow::Break(output))
	}

	async fn is_related_with_transaction(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		relation: Relation<'_>,
		resource: &tg::Id,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let key = match relation {
			Relation::ObjectParents(id) => {
				let Ok(object) = tg::object::Id::try_from(resource.clone()) else {
					return Ok(ControlFlow::Break(false));
				};
				crate::Key::Object(crate::object::Key::ChildObject {
					child: id.clone(),
					object,
				})
			},
			Relation::ObjectProcesses(id) => {
				let Ok(process) = tg::process::Id::try_from(resource.clone()) else {
					return Ok(ControlFlow::Break(false));
				};
				let output = crate::propagate!(
					Self::has_object_process_with_transaction(txn, subspace, id, &process).await
				);
				return Ok(ControlFlow::Break(output));
			},
			Relation::ProcessParents(id) => {
				let Ok(parent) = tg::process::Id::try_from(resource.clone()) else {
					return Ok(ControlFlow::Break(false));
				};
				crate::Key::Process(crate::process::Key::ChildProcess {
					child: id.clone(),
					parent,
				})
			},
		};
		let key = Self::pack(subspace, &key);
		let result = txn.get(&key, false).await;
		let value = crate::retry!(result);
		let output = value.is_some();
		Ok(ControlFlow::Break(output))
	}

	async fn needs_permission_update(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		resource: &tg::Id,
		subject: &tg::authorization::Subject,
		version: &fdbt::Versionstamp,
	) -> tg::Result<ControlFlow<bool, fdb::FdbError>> {
		let key = crate::Key::Permission(crate::permission::Key::ResourcePermission {
			resource: resource.clone(),
			subject: subject.clone(),
		});
		let result = txn.get(&Self::pack(subspace, &key), false).await;
		if crate::retry!(result).is_some() {
			return Ok(ControlFlow::Break(true));
		}
		let key = Key::RemovedPermission {
			resource: resource.clone(),
			subject: subject.clone(),
		};
		let removed =
			crate::propagate!(Self::try_get_propagation_version(txn, subspace, &key).await);
		let needed = removed.is_some_and(|removed| &removed > version);

		Ok(ControlFlow::Break(needed))
	}

	async fn enqueue_update_propagate(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		version: &fdbt::Versionstamp,
		partition_total: u64,
		from_object: bool,
	) -> tg::Result<ControlFlow<(), fdb::FdbError>> {
		let key = Self::pack(
			subspace,
			&crate::Key::Update(crate::update::Key::Update {
				id: id.clone(),
				kind: kind.clone(),
			}),
		);
		// A parent already has its child's object permissions. Keep process-to-parent
		// propagation, which can change the parent's subtree permissions.
		let result = if from_object
			&& let (
				tg::Either::Right(child),
				Kind::Permission(subject @ tg::authorization::Subject::Process(parent)),
			) = (id, kind)
		{
			let resource = child.clone().into();
			let parent_key = Self::pack(
				subspace,
				&crate::Key::Process(crate::process::Key::ChildProcess {
					child: child.clone(),
					parent: parent.clone(),
				}),
			);
			let (pending, linked, entries, previous) = futures::join!(
				txn.get(&key, false),
				txn.get(&parent_key, false),
				Self::get_resource_permission_entries_for_subject_with_transaction(
					txn, subspace, &resource, subject
				),
				Self::try_get_update_propagated_version(txn, subspace, id, kind)
			);
			let linked = crate::retry!(linked).is_some();
			let entries = crate::propagate!(entries);
			let previous = crate::propagate!(previous);
			// Preserve the wait version for pending work and for replay after a newer
			// propagation. A late parent link may also leave materialized entries to clear.
			if matches!(&pending, Ok(None))
				&& previous.as_ref().is_none_or(|previous| previous <= version)
				&& linked
				&& let [entry] = entries.as_slice()
				&& entry.permission
					== tg::authorization::Permission::Process(
						tg::authorization::permission::process::Permission::Parent,
					)
				&& entry.direct.is_some()
				&& !entry.grant
				&& entry.materialized.is_none()
			{
				return Ok(ControlFlow::Break(()));
			}
			pending
		} else {
			txn.get(&key, false).await
		};
		let source = crate::retry!(result)
			.map(|bytes| deserialize_source_update(kind, &bytes))
			.transpose()?;
		if !matches!(source, Some(Source::Put)) {
			let value = serialize_update(kind, Source::Propagate)?;
			txn.set(&key, &value);
		}

		let partition = Self::partition_for_node(id, partition_total);
		let key = Self::pack(
			subspace,
			&crate::Key::Update(crate::update::Key::UpdateVersion {
				id: id.clone(),
				kind: kind.clone(),
				partition,
				version: version.clone(),
			}),
		);
		txn.set_option(fdb::options::TransactionOption::NextWriteNoWriteConflictRange)
			.unwrap();
		txn.set(&key, &[]);

		Ok(ControlFlow::Break(()))
	}

	fn clear_update_version(
		txn: &fdb::Transaction,
		subspace: &Subspace,
		id: &tg::Either<tg::object::Id, tg::process::Id>,
		kind: &Kind,
		partition: u64,
		version: &fdbt::Versionstamp,
	) {
		let key = Self::pack(
			subspace,
			&crate::Key::Update(crate::update::Key::UpdateVersion {
				id: id.clone(),
				kind: kind.clone(),
				partition,
				version: version.clone(),
			}),
		);
		txn.clear(&key);
	}
}

fn update_version_key_kind(kind: tangram_index::update::Kind) -> KeyKind {
	match kind {
		tangram_index::update::Kind::Permission => KeyKind::PermissionUpdateVersion,
		tangram_index::update::Kind::StorageAndMetadata => KeyKind::StorageAndMetadataUpdateVersion,
		tangram_index::update::Kind::UsageAggregation => {
			unreachable!("a usage aggregation has no update versions")
		},
		tangram_index::update::Kind::UsagePropagation => KeyKind::UsageUpdateVersion,
	}
}

fn deserialize_source_update(kind: &Kind, bytes: &[u8]) -> tg::Result<Source> {
	let source = match kind {
		Kind::Permission(_) => PermissionUpdate::deserialize(bytes)?.source,
		Kind::Usage(_) => return Err(tg::error!("expected a source update")),
	};

	Ok(source)
}

fn serialize_update(kind: &Kind, source: Source) -> tg::Result<Vec<u8>> {
	let value = match kind {
		Kind::Permission(_) => PermissionUpdate::new(source).serialize()?,
		Kind::Usage(_) => UsageUpdate::new().serialize()?,
	};

	Ok(value)
}

fn process_object_aspect_permissions(
	set: &tangram_index::process::Set,
) -> Vec<(
	tangram_index::process::object::Kind,
	tg::authorization::Permission,
)> {
	let process = tg::authorization::Permission::Process;
	[
		(
			set.command_objects,
			tangram_index::process::object::Kind::Command,
			process(tg::authorization::permission::process::Permission::NodeCommandObjects),
		),
		(
			set.error_objects,
			tangram_index::process::object::Kind::Error,
			process(tg::authorization::permission::process::Permission::NodeErrorObjects),
		),
		(
			set.log_objects,
			tangram_index::process::object::Kind::Log,
			process(tg::authorization::permission::process::Permission::NodeLogObjects),
		),
		(
			set.output_objects,
			tangram_index::process::object::Kind::Output,
			process(tg::authorization::permission::process::Permission::NodeOutputObjects),
		),
	]
	.into_iter()
	.filter(|(set, _, _)| *set)
	.map(|(_, kind, permission)| (kind, permission))
	.collect()
}

fn process_subtree_permissions()
-> [(tg::authorization::Permission, tg::authorization::Permission); 5] {
	let process = tg::authorization::Permission::Process;
	[
		(
			process(tg::authorization::permission::process::Permission::Node),
			process(tg::authorization::permission::process::Permission::Subtree),
		),
		(
			process(tg::authorization::permission::process::Permission::NodeCommandObjects),
			process(tg::authorization::permission::process::Permission::SubtreeCommandObjects),
		),
		(
			process(tg::authorization::permission::process::Permission::NodeErrorObjects),
			process(tg::authorization::permission::process::Permission::SubtreeErrorObjects),
		),
		(
			process(tg::authorization::permission::process::Permission::NodeLogObjects),
			process(tg::authorization::permission::process::Permission::SubtreeLogObjects),
		),
		(
			process(tg::authorization::permission::process::Permission::NodeOutputObjects),
			process(tg::authorization::permission::process::Permission::SubtreeOutputObjects),
		),
	]
}
