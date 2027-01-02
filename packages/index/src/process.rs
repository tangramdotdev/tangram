use {
	futures::FutureExt as _,
	std::time::Duration,
	tangram_client::prelude::*,
	tangram_util::deser::{is_default, is_false},
};

pub use tg::process::storage;

pub mod data;
pub mod list;
pub mod object;
pub mod put;
pub mod touch;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Process {
	/// The boot of the process's sandbox that the process belongs to, which its holder records.
	#[tangram_serialize(default, id = 12, skip_serializing_if = "Option::is_none")]
	pub boot: Option<u64>,

	/// The command identity, which need not identify a stored object.
	#[tangram_serialize(id = 8)]
	pub command_id: tg::object::Id,

	/// The earliest creation time among the process's data that the index accepted, which lists an unfinished process by its creation time.
	#[tangram_serialize(default, id = 14, skip_serializing_if = "Option::is_none")]
	pub created_at: Option<i64>,

	#[tangram_serialize(default, id = 10, skip_serializing_if = "tg::Principal::is_root")]
	pub creator: tg::Principal,

	#[tangram_serialize(id = 7)]
	pub location: Option<tg::Location>,

	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_default")]
	pub metadata: tg::process::Metadata,

	#[tangram_serialize(default, id = 11, skip_serializing_if = "tg::Principal::is_root")]
	pub owner: tg::Principal,

	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_default")]
	pub reference_count: u64,

	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<tg::sandbox::Id>,

	/// The sequence of the holder's write that the stored data is from, which orders the holders' writes of the process.
	#[tangram_serialize(default, id = 13, skip_serializing_if = "is_default")]
	pub sequence: u64,

	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_default")]
	pub set: Set,

	/// The status of the stored process data, which is set exactly when the data is stored.
	#[tangram_serialize(default, id = 9, skip_serializing_if = "Option::is_none")]
	pub status: Option<tg::process::Status>,

	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_default")]
	pub storage: storage::Set,

	#[tangram_serialize(id = 3)]
	pub touched_at: i64,
}

#[derive(Clone, Debug)]
pub struct NodeChildren {
	pub complete: bool,
	pub nodes: Vec<tg::Named<tg::Id>>,
}

/// The set status of a process in the index.
#[derive(
	Clone,
	Debug,
	Default,
	Eq,
	PartialEq,
	deser::Deserialize,
	deser::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Set {
	/// Whether the complete children list for this node is set.
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_false")]
	pub children: bool,

	/// Whether the complete command object list is set, including an empty list.
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "is_false")]
	pub command_objects: bool,

	/// Whether the complete error object list is set, including an empty list.
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "is_false")]
	pub error_objects: bool,

	/// Whether the complete log object list is set, including an empty list.
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "is_false")]
	pub log_objects: bool,

	/// Whether the complete output object list is set, including an empty list.
	#[deser(default, skip_serializing_if = is_false)]
	#[tangram_serialize(default, id = 3, skip_serializing_if = "is_false")]
	pub output_objects: bool,
}

pub trait Index {
	fn try_get_processes(
		&self,
		ids: &[tg::process::Id],
	) -> impl Future<Output = tg::Result<Vec<Option<crate::process::Process>>>> + Send;

	fn try_get_process_children_count(
		&self,
		id: &tg::process::Id,
	) -> impl Future<Output = tg::Result<Option<u64>>> + Send;

	fn try_get_process_children(
		&self,
		id: &tg::process::Id,
		position: std::io::SeekFrom,
		length: u64,
	) -> impl Future<Output = tg::Result<Option<Vec<tg::process::data::Child>>>> + Send;

	fn try_get_process_children_and_objects(
		&self,
		id: &tg::process::Id,
	) -> impl Future<Output = tg::Result<Option<crate::process::NodeChildren>>> + Send;

	fn try_get_processes_with_data(
		&self,
		ids: &[tg::process::Id],
	) -> impl Future<
		Output = tg::Result<Vec<Option<(crate::process::Process, Option<tg::process::Data>)>>>,
	> + Send;

	fn list_processes_for_creator(
		&self,
		arg: crate::process::list::Arg,
	) -> impl Future<Output = tg::Result<crate::process::list::Output>> + Send;

	fn list_processes_for_owner(
		&self,
		arg: crate::process::list::Arg,
	) -> impl Future<Output = tg::Result<crate::process::list::Output>> + Send;

	fn try_get_cached_processes(
		&self,
		command: &tg::object::Id,
	) -> impl Future<Output = tg::Result<Vec<(crate::process::Process, tg::process::Data)>>> + Send;

	fn process_has_ancestor(
		&self,
		process: &tg::process::Id,
		ancestor: &tg::process::Id,
	) -> impl Future<Output = tg::Result<bool>> + Send;

	fn try_get_process(
		&self,
		id: &tg::process::Id,
	) -> impl Future<Output = tg::Result<Option<crate::process::Process>>> + Send {
		self.try_get_processes(std::slice::from_ref(id))
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn try_get_process_with_data(
		&self,
		id: &tg::process::Id,
	) -> impl Future<
		Output = tg::Result<Option<(crate::process::Process, Option<tg::process::Data>)>>,
	> + Send {
		self.try_get_processes_with_data(std::slice::from_ref(id))
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_processes(
		&self,
		ids: &[tg::process::Id],
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::process::Process>>>> + Send;

	fn touch_processes_and_put_account(
		&self,
		ids: &[tg::process::Id],
		account: &crate::usage::Account,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::process::Process>>>> + Send;

	fn touch_processes_with_account(
		&self,
		ids: &[tg::process::Id],
		account: Option<&crate::usage::Account>,
		permissions: Option<&[tg::authorization::permission::Set]>,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Vec<Option<crate::process::Process>>>> + Send;

	fn touch_processes_with_data_with_account(
		&self,
		ids: &[tg::process::Id],
		account: Option<&crate::usage::Account>,
		permissions: Option<&[tg::authorization::permission::Set]>,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<
		Output = tg::Result<Vec<Option<(crate::process::Process, Option<tg::process::Data>)>>>,
	> + Send;

	fn touch_process(
		&self,
		id: &tg::process::Id,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::process::Process>>> + Send {
		self.touch_processes(std::slice::from_ref(id), touched_at, time_to_touch)
			.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_process_and_put_account(
		&self,
		id: &tg::process::Id,
		account: &crate::usage::Account,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::process::Process>>> + Send {
		self.touch_processes_and_put_account(
			std::slice::from_ref(id),
			account,
			touched_at,
			time_to_touch,
		)
		.map(|result| result.map(|mut output| output.pop().unwrap()))
	}

	fn touch_process_with_account(
		&self,
		id: &tg::process::Id,
		account: Option<&crate::usage::Account>,
		permissions: Option<&tg::authorization::permission::Set>,
		touched_at: i64,
		time_to_touch: Duration,
	) -> impl Future<Output = tg::Result<Option<crate::process::Process>>> + Send {
		self.touch_processes_with_account(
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
#[derive(
	Clone, Debug, Eq, PartialEq, tangram_serialize::Serialize, tangram_serialize::Deserialize,
)]
pub struct StorageAndMetadata {
	#[tangram_serialize(id = 0)]
	pub storage: storage::Set,
	#[tangram_serialize(id = 1)]
	pub metadata: tg::process::Metadata,
}

impl StorageAndMetadata {
	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes).map_err(|error| {
			tg::error!(!error, "failed to deserialize process storage and metadata")
		})
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize process storage and metadata"))
	}
}

impl Process {
	pub fn serialize_record(&self) -> tg::Result<Vec<u8>> {
		Self {
			set: Set::default(),
			metadata: tg::process::Metadata::default(),
			storage: storage::Set::default(),
			..self.clone()
		}
		.serialize()
	}

	pub fn serialize_storage_and_metadata(&self) -> tg::Result<Vec<u8>> {
		StorageAndMetadata {
			storage: self.storage,
			metadata: self.metadata.clone(),
		}
		.serialize()
	}

	/// Whether the process's storage and metadata are fully derived, so that its children can no longer change them.
	#[must_use]
	pub fn complete(&self) -> bool {
		let storage = (!self.storage.contains(storage::Set::NODE)
			|| self.storage.contains(storage::Set::SUBTREE))
			&& [
				storage::Set::NODE_COMMAND_OBJECTS,
				storage::Set::NODE_ERROR_OBJECTS,
				storage::Set::NODE_LOG_OBJECTS,
				storage::Set::NODE_OUTPUT_OBJECTS,
				storage::Set::SUBTREE_COMMAND_OBJECTS,
				storage::Set::SUBTREE_ERROR_OBJECTS,
				storage::Set::SUBTREE_LOG_OBJECTS,
				storage::Set::SUBTREE_OUTPUT_OBJECTS,
			]
			.into_iter()
			.all(|set| self.storage.contains(set));
		let metadata = self.metadata.subtree.count.is_some()
			&& self.metadata.subtree.depth.is_some()
			&& self.metadata.subtree.command_objects.complete()
			&& self.metadata.subtree.error_objects.complete()
			&& self.metadata.subtree.log_objects.complete()
			&& self.metadata.subtree.output_objects.complete()
			&& self.metadata.node.command_objects.complete()
			&& self.metadata.node.error_objects.complete()
			&& self.metadata.node.log_objects.complete()
			&& self.metadata.node.output_objects.complete();
		self.set.complete() && storage && metadata
	}

	/// Whether the clean may delete the process, which it never may while the process has a status that is not finished.
	#[must_use]
	pub fn cleanable(&self) -> bool {
		self.status.is_none_or(|status| status.is_finished())
	}

	/// The creation time under which the index lists the process as unfinished, or `None` if the process has no status or is finished.
	#[must_use]
	pub fn unfinished(&self) -> Option<i64> {
		if self.cleanable() {
			return None;
		}
		self.created_at
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the process"))
	}

	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the process"))
	}
}

impl Set {
	#[must_use]
	pub fn complete(&self) -> bool {
		self.children
			&& self.command_objects
			&& self.error_objects
			&& self.log_objects
			&& self.output_objects
	}

	pub fn merge(&mut self, other: &Self) {
		self.children = self.children || other.children;
		self.command_objects = self.command_objects || other.command_objects;
		self.error_objects = self.error_objects || other.error_objects;
		self.log_objects = self.log_objects || other.log_objects;
		self.output_objects = self.output_objects || other.output_objects;
	}
}
