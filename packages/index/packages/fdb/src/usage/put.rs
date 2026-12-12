use {
	crate::{Index, Key},
	foundationdb as fdb, foundationdb_tuple as fdbt,
};

impl Index {
	pub(crate) fn add_usage_delta(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		account: &tangram_index::usage::Account,
		at: i64,
		kind: tangram_index::usage::DeltaKind,
		delta: i64,
		partition: u64,
	) {
		let arg = tangram_index::usage::DeltaArg {
			account,
			at,
			delta,
			kind,
			partition,
		};
		Self::add_usage_delta_with_end(txn, subspace, arg, None);
	}

	pub(crate) fn add_usage_delta_with_end(
		txn: &fdb::Transaction,
		subspace: &fdbt::Subspace,
		arg: tangram_index::usage::DeltaArg<'_>,
		end: Option<i64>,
	) {
		let tangram_index::usage::DeltaArg {
			account,
			at,
			delta,
			kind,
			partition,
		} = arg;
		let hour = at.div_euclid(60 * 60) * 60 * 60;
		let end = end.map(|at| at.div_euclid(3600) * 3600);
		let key = Key::Usage(crate::usage::Key::Delta {
			account: account.clone(),
			end,
			hour,
			kind,
			partition,
		});
		let key = Self::pack(subspace, &key);
		txn.atomic_op(&key, &delta.to_le_bytes(), fdb::options::MutationType::Add);
		let key = Key::Usage(crate::usage::Key::Aggregation {
			account: account.clone(),
			hour,
			partition,
		});
		let key = Self::pack(subspace, &key);
		txn.set(&key, &[]);
	}
}
