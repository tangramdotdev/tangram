use {
	futures::FutureExt as _, std::time::Duration, tangram_client::prelude::*,
	tangram_util::deser::is_default,
};

pub use tg::object::storage;

pub mod put;
pub mod touch;

#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Deserialize, tangram_serialize::Serialize,
)]
pub struct Object {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub checkout: Option<tg::artifact::Id>,

	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub metadata: tg::object::Metadata,

	#[tangram_serialize(id = 5)]
	pub put: [u8; 16],

	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_default")]
	pub reference_count: u64,

	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_default")]
	pub storage: storage::Set,

	#[tangram_serialize(id = 4)]
	pub touched_at: i64,
}

pub trait Index {
	fn try_get_object_children(
		&self,
		id: &tg::object::Id,
	) -> impl Future<Output = tg::Result<Option<Vec<tg::object::Id>>>> + Send;

	fn try_get_objects(
		&self,
		ids: &[tg::object::Id],
	) -> impl Future<Output = tg::Result<Vec<Option<crate::object::Object>>>> + Send;

	fn try_get_object(
		&self,
		id: &tg::object::Id,
	) -> impl Future<Output = tg::Result<Option<crate::object::Object>>> + Send {
		self.try_get_objects(std::slice::from_ref(id))
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_objects(
		&self,
		ids: &[tg::object::Id],
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::object::Object>>>> + Send;

	fn touch_objects_with_account(
		&self,
		ids: &[tg::object::Id],
		account: Option<&crate::usage::Account>,
		permissions: Option<&[tg::authorization::permission::Set]>,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::object::Object>>>> + Send;

	fn touch_object(
		&self,
		id: &tg::object::Id,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::object::Object>>> + Send {
		self.touch_objects(std::slice::from_ref(id), touched_at, time_to_touch)
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_object_with_account(
		&self,
		id: &tg::object::Id,
		account: Option<&crate::usage::Account>,
		permissions: Option<&tg::authorization::permission::Set>,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::object::Object>>> + Send {
		self.touch_objects_with_account(
			std::slice::from_ref(id),
			account,
			permissions.map(std::slice::from_ref),
			touched_at,
			time_to_touch,
		)
		.map(|result| result.map(|mut output| output.pop().unwrap()))
	}
}

/// The fields derived by storage and metadata propagation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageAndMetadata {
	pub storage: storage::Set,
	pub metadata: tg::object::Metadata,
	pub put: [u8; 16],
}

impl StorageAndMetadata {
	/// Order both records by the same put when `FoundationDB` applies a byte maximum.
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		let mut bytes = self.put.to_vec();
		tangram_serialize::to_writer(&mut bytes, &(self.storage, self.metadata.clone())).map_err(
			|error| tg::error!(!error, "failed to serialize object storage and metadata"),
		)?;
		Ok(bytes)
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		let (put, bytes) = bytes
			.split_at_checked(16)
			.ok_or_else(|| tg::error!("invalid object storage and metadata"))?;
		let (storage, metadata) = tangram_serialize::from_slice(bytes).map_err(|error| {
			tg::error!(!error, "failed to deserialize object storage and metadata")
		})?;
		Ok(Self {
			put: put.try_into().unwrap(),
			storage,
			metadata,
		})
	}

	#[must_use]
	pub fn complete(&self) -> bool {
		complete(self.storage, &self.metadata)
	}
}

fn complete(storage: storage::Set, metadata: &tg::object::Metadata) -> bool {
	(!storage.contains(storage::Set::NODE) || storage.contains(storage::Set::SUBTREE))
		&& metadata.subtree.complete()
}

impl Object {
	pub fn serialize_record(&self) -> tg::Result<Vec<u8>> {
		Self {
			metadata: tg::object::Metadata::default(),
			storage: storage::Set::default(),
			..self.clone()
		}
		.serialize()
	}

	pub fn serialize_storage_and_metadata(&self) -> tg::Result<Vec<u8>> {
		StorageAndMetadata {
			put: self.put,
			storage: self.storage,
			metadata: self.metadata.clone(),
		}
		.serialize()
	}

	/// Whether the object's storage and subtree metadata are fully derived, so that an update can no longer change them.
	#[must_use]
	pub fn complete(&self) -> bool {
		complete(self.storage, &self.metadata)
	}

	/// Serialize the object prefixed with its put, so that a byte maximum keeps the object from the latest put.
	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		let object = tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the object"))?;
		let mut bytes = Vec::with_capacity(self.put.len() + object.len());
		bytes.extend_from_slice(&self.put);
		bytes.extend_from_slice(&object);
		Ok(bytes)
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		let bytes = bytes
			.get(16..)
			.ok_or_else(|| tg::error!("failed to deserialize the object"))?;
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the object"))
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn complete() {
		// Create an object whose subtree metadata is complete.
		let subtree = tg::object::metadata::Subtree {
			count: Some(1),
			depth: Some(1),
			size: Some(1),
			solvable: Some(false),
			solved: Some(true),
		};
		let mut object = Object {
			checkout: None,
			metadata: tg::object::Metadata {
				subtree,
				..Default::default()
			},
			put: [0; 16],
			reference_count: 0,
			storage: storage::Set::NODE | storage::Set::SUBTREE,
			touched_at: 0,
		};
		assert!(object.complete());

		// An object without node storage has no subtree storage to derive.
		object.storage = storage::Set::empty();
		assert!(object.complete());

		// An object with node storage but without subtree storage is incomplete.
		object.storage = storage::Set::NODE;
		assert!(!object.complete());

		// An object missing any subtree metadata is incomplete.
		object.storage = storage::Set::NODE | storage::Set::SUBTREE;
		object.metadata.subtree.solved = None;
		assert!(!object.complete());
	}
}
