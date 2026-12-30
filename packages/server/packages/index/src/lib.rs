use {tangram_client::prelude::*, tangram_index as index};

mod checkout;
mod group;
mod indexer;
mod object;
mod organization;
mod permission;
mod process;
mod runner;
mod sandbox;
mod scheduler;
mod secret;
mod tag;
mod usage;
mod user;

#[derive(derive_more::IsVariant, derive_more::TryUnwrap, derive_more::Unwrap)]
#[try_unwrap(ref)]
#[unwrap(ref)]
pub enum Index {
	#[cfg(feature = "foundationdb")]
	Fdb(tangram_index_fdb::Index),
	#[cfg(feature = "lmdb")]
	Lmdb(tangram_index_lmdb::Index),
}

impl Index {
	#[cfg(feature = "foundationdb")]
	pub fn new_fdb(options: &tangram_index_fdb::Options) -> tg::Result<Self> {
		Ok(Self::Fdb(tangram_index_fdb::Index::new(options)?))
	}

	#[cfg(feature = "lmdb")]
	pub fn new_lmdb(config: &tangram_index_lmdb::Config) -> tg::Result<Self> {
		Ok(Self::Lmdb(tangram_index_lmdb::Index::new(config)?))
	}
}

impl index::Index for Index {
	async fn advance_ancestor_paths(
		&self,
		paths: index::ancestors::Paths,
	) -> tg::Result<index::ancestors::Paths> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.advance_ancestor_paths(paths).await,

			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.advance_ancestor_paths(paths).await,
		}
	}

	async fn read_verification_facts(
		&self,
		requests: Vec<index::verify::facts::Request>,
	) -> tg::Result<Vec<index::verify::facts::Output>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.read_verification_facts(requests).await,

			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.read_verification_facts(requests).await,
		}
	}

	async fn contains_ids(&self, ids: &[tg::Id]) -> tg::Result<Vec<bool>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.contains_ids(ids).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.contains_ids(ids).await,
		}
	}

	async fn list_children(
		&self,
		args: Vec<index::list::Arg>,
		principal: &tg::Principal,
	) -> tg::Result<Vec<Vec<index::list::Node>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.list_children(args, principal).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.list_children(args, principal).await,
		}
	}

	async fn visible(&self, ids: &[tg::Id], principal: &tg::Principal) -> tg::Result<Vec<bool>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.visible(ids, principal).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.visible(ids, principal).await,
		}
	}

	async fn write(
		&self,
		arg: index::write::Arg,
	) -> tg::Result<tg::Result<Vec<index::write::Output>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.write(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.write(arg).await,
		}
	}

	async fn try_get_ancestors(&self, id: &tg::Id) -> tg::Result<Option<Vec<tg::Id>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_ancestors(id).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_ancestors(id).await,
		}
	}

	async fn try_get_ids_for_specifiers(
		&self,
		specifiers: &[tg::Specifier],
	) -> tg::Result<Vec<Option<tg::Id>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_ids_for_specifiers(specifiers).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_ids_for_specifiers(specifiers).await,
		}
	}

	async fn get_subjects_for_principal(
		&self,
		principal: &tg::Principal,
	) -> tg::Result<Vec<tg::authorization::Subject>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_subjects_for_principal(principal).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_subjects_for_principal(principal).await,
		}
	}

	async fn try_get_specifiers_for_ids(
		&self,
		ids: &[tg::Id],
	) -> tg::Result<Vec<Option<tg::Specifier>>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_specifiers_for_ids(ids).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_specifiers_for_ids(ids).await,
		}
	}

	async fn try_get_oldest_update_transaction_id(
		&self,
		kind: index::update::Kind,
		now: jiff::Timestamp,
	) -> tg::Result<Option<u64>> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.try_get_oldest_update_transaction_id(kind, now).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.try_get_oldest_update_transaction_id(kind, now).await,
		}
	}

	async fn update(&self, arg: index::update::Arg) -> tg::Result<index::update::Output> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.update(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.update(arg).await,
		}
	}

	async fn clean(&self, arg: index::clean::Arg) -> tg::Result<index::clean::Output> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.clean(arg).await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.clean(arg).await,
		}
	}

	async fn get_transaction_id(&self) -> tg::Result<u64> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.get_transaction_id().await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.get_transaction_id().await,
		}
	}

	async fn sync(&self) -> tg::Result<()> {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.sync().await,
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.sync().await,
		}
	}

	fn cleaning_partition_total(&self) -> u64 {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.cleaning_partition_total(),
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.cleaning_partition_total(),
		}
	}

	fn permissions_partition_total(&self) -> u64 {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.permissions_partition_total(),
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.permissions_partition_total(),
		}
	}

	fn storage_and_metadata_partition_total(&self) -> u64 {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.storage_and_metadata_partition_total(),
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.storage_and_metadata_partition_total(),
		}
	}

	fn usage_propagation_partition_total(&self) -> u64 {
		match self {
			#[cfg(feature = "foundationdb")]
			Self::Fdb(index) => index.usage_propagation_partition_total(),
			#[cfg(feature = "lmdb")]
			Self::Lmdb(index) => index.usage_propagation_partition_total(),
		}
	}
}
