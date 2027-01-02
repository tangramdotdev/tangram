use {
	crate::{Db, Index, Key},
	foundationdb_tuple as fdbt, heed as lmdb,
	tangram_client::prelude::*,
};

impl Index {
	pub(crate) fn put_object(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		arg: &tangram_index::object::put::Arg,
	) -> tg::Result<()> {
		let id = &arg.id;
		let key = Key::Object(crate::object::Key::Object(id.clone()));
		let key = Self::pack(subspace, &key);

		let existing = Self::try_get_object_with_transaction(db, subspace, transaction, id)?;
		let merge = !arg.complete();
		let merged = existing.as_ref().filter(|_| merge);

		let time_to_touch = i64::try_from(arg.time_to_touch.as_secs()).unwrap();
		let touch = existing.as_ref().is_none_or(|existing| {
			arg.touched_at.saturating_sub(existing.touched_at) >= time_to_touch
		});
		let touched_at = existing.as_ref().map_or(arg.touched_at, |existing| {
			if touch {
				existing.touched_at.max(arg.touched_at)
			} else {
				existing.touched_at
			}
		});

		// Keep the checkout of a newer put, because the cache keeps the checkout pointer of the newer put and reads the object's bytes from that checkout.
		let older = existing
			.as_ref()
			.is_some_and(|existing| existing.put > arg.put);
		let checkout = if older {
			existing
				.as_ref()
				.and_then(|existing| existing.checkout.clone())
		} else {
			arg.checkout.clone()
		};
		let previous_checkout = existing
			.as_ref()
			.and_then(|existing| existing.checkout.clone());
		let checkout_changed = previous_checkout != checkout;

		let mut storage = arg.storage;
		if let Some(existing) = merged {
			storage.insert(existing.storage);
		}

		let mut metadata = arg.metadata.clone();
		if let Some(existing) = merged {
			metadata.merge(&existing.metadata);
		}
		let put = existing
			.as_ref()
			.map_or(arg.put, |existing| existing.put.max(arg.put));
		let put_changed = existing.as_ref().is_none_or(|existing| existing.put != put);
		let changed = existing.as_ref().is_none_or(|existing| {
			existing.checkout != checkout
				|| existing.metadata != metadata
				|| existing.storage != storage
		});
		if !changed && !put_changed && !touch {
			return Ok(());
		}

		let object = tangram_index::object::Object {
			checkout: checkout.clone(),
			metadata,
			put,
			reference_count: 0,
			storage,
			touched_at,
		};
		let complete = object.complete();
		if changed || put_changed {
			let derived = object.serialize_storage_and_metadata()?;
			db.put(
				transaction,
				&Self::pack(
					subspace,
					&crate::Key::Object(crate::object::Key::ObjectStorageAndMetadata(id.clone())),
				),
				&derived,
			)
			.map_err(|error| tg::error!(!error, "failed to write the object"))?;
		}
		let value = object.serialize_record()?;
		db.put(transaction, &key, &value)
			.map_err(|error| tg::error!(!error, %id, "failed to put the object"))?;

		for child in arg.children.iter().filter(|_| changed) {
			let key = Key::Object(crate::object::Key::ObjectChild {
				object: id.clone(),
				child: child.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the object child"))?;

			let key = Key::Object(crate::object::Key::ChildObject {
				child: child.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the child object"))?;

			// Put a propagation from the child when the object is incomplete, so that the child's update enqueues an update on the object.
			if !complete {
				let key = Key::Update(crate::update::Key::Propagation {
					child: tg::Either::Left(child.clone()),
					parent: tg::Either::Left(id.clone()),
				});
				let key = Self::pack(subspace, &key);
				db.put(transaction, &key, &[])
					.map_err(|error| tg::error!(!error, "failed to put the propagation"))?;
			}
		}

		if checkout_changed && let Some(checkout) = &previous_checkout {
			let key = Key::Object(crate::object::Key::ObjectCheckout {
				object: id.clone(),
				checkout: checkout.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the object checkout"))?;

			let key = Key::Object(crate::object::Key::CheckoutObject {
				checkout: checkout.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.delete(transaction, &key)
				.map_err(|error| tg::error!(!error, "failed to delete the checkout object"))?;

			Self::decrement_checkout_reference_count(db, subspace, transaction, checkout)?;
		}

		if checkout_changed && let Some(checkout) = &checkout {
			let key = Key::Object(crate::object::Key::ObjectCheckout {
				object: id.clone(),
				checkout: checkout.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the object checkout"))?;

			let key = Key::Object(crate::object::Key::CheckoutObject {
				checkout: checkout.clone(),
				object: id.clone(),
			});
			let key = Self::pack(subspace, &key);
			db.put(transaction, &key, &[])
				.map_err(|error| tg::error!(!error, "failed to put the checkout object"))?;
		}

		let key = crate::Key::Clean(crate::clean::Key::Object {
			id: id.clone(),
			touched_at,
		});
		let key = Self::pack(subspace, &key);
		db.put(transaction, &key, &[])
			.map_err(|error| tg::error!(!error, "failed to put the clean key"))?;

		// Resume permission derivation when the object children become known.
		if existing.is_none() {
			let subjects = Self::get_resource_permission_subjects_with_transaction(
				db,
				subspace,
				transaction,
				&id.clone().into(),
			)?;
			for subject in subjects {
				Self::enqueue_update_with_kind(
					db,
					subspace,
					transaction,
					tg::Either::Left(id.clone()),
					crate::update::Kind::Permission(subject),
					crate::update::Source::Put,
					None,
				)?;
			}
		}

		if changed {
			Self::enqueue_update(
				db,
				subspace,
				transaction,
				tg::Either::Left(id.clone()),
				crate::update::Source::Put,
				None,
			)?;

			// Enqueue a usage put for each account that stores a parent of the object, unless the object's write puts its account's storage entries.
			if arg.account.is_none() {
				Self::enqueue_account_object_from_parents(
					db,
					subspace,
					transaction,
					id,
					touched_at,
				)?;
			}
		}

		Ok(())
	}

	pub(crate) fn put_objects_with_transaction(
		db: &Db,
		subspace: &fdbt::Subspace,
		transaction: &mut lmdb::RwTxn<'_>,
		args: &[tangram_index::object::put::Arg],
		usage_aggregation_partition_total: u64,
	) -> tg::Result<()> {
		for object in args {
			Self::put_object(db, subspace, transaction, object)?;

			// Put the object's permissions after the object, even if the object was already indexed, so that a repeated put grants its permissions.
			Self::put_permissions_with_transaction(db, subspace, transaction, &object.permissions)?;

			// Put the account's storage entry with the object's put, so that it does not read the object or propagate to the children, whose entries the write puts.
			if let Some(account) = &object.account {
				let entry = tangram_index::usage::storage::put::ObjectArg {
					account: account.clone(),
					object: object.id.clone(),
					touched_at: object.touched_at,
				};
				Self::put_account_object(
					db,
					subspace,
					transaction,
					&entry,
					usage_aggregation_partition_total,
					None,
					None,
					Some(object),
				)?;
			}
		}

		Ok(())
	}
}
