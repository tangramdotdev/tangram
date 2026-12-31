use {
	super::storage::Set, std::collections::BTreeSet, tangram_client::prelude::*,
	tangram_util::deser::is_default,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	/// The account for which to put a storage entry for the process, after the process is accepted.
	#[tangram_serialize(default, id = 23, skip_serializing_if = "Option::is_none")]
	pub account: Option<crate::usage::Account>,

	/// The boot of the process's sandbox that the process belongs to, which only its holder sets and which never changes.
	#[tangram_serialize(default, id = 24, skip_serializing_if = "Option::is_none")]
	pub boot: Option<u64>,

	#[tangram_serialize(id = 13)]
	pub cached: bool,

	/// The captures to put after the process, only if the process put is accepted.
	#[tangram_serialize(
		default,
		id = 21,
		skip_serializing_if = "crate::capture::Captures::is_empty"
	)]
	pub captures: crate::capture::Captures,

	#[tangram_serialize(id = 0)]
	pub children: Option<Vec<tg::process::data::Child>>,

	#[tangram_serialize(default, id = 17, skip_serializing_if = "Option::is_none")]
	pub command: Option<Vec<tg::object::Id>>,

	#[tangram_serialize(id = 1)]
	pub command_id: tg::object::Id,

	#[tangram_serialize(id = 2)]
	pub data: Option<tg::process::Data>,

	#[tangram_serialize(
		default,
		id = 3,
		skip_serializing_if = "Option::is_none",
		with = "tangram_serialize::with::unwrap_or_skip"
	)]
	pub error: Option<tg::update::Update<Vec<tg::object::Id>>>,

	#[tangram_serialize(id = 4)]
	pub id: tg::process::Id,

	/// The process location, or `None` to preserve the indexed location.
	#[tangram_serialize(id = 15)]
	pub location: Option<tg::Location>,

	#[tangram_serialize(
		default,
		id = 5,
		skip_serializing_if = "Option::is_none",
		with = "tangram_serialize::with::unwrap_or_skip"
	)]
	pub log: Option<tg::update::Update<tg::object::Id>>,

	#[tangram_serialize(id = 6)]
	pub metadata: tg::process::Metadata,

	#[tangram_serialize(id = 14)]
	pub name: tg::Name,

	#[tangram_serialize(
		default,
		id = 7,
		skip_serializing_if = "Option::is_none",
		with = "tangram_serialize::with::unwrap_or_skip"
	)]
	pub output: Option<tg::update::Update<Vec<tg::object::Id>>>,

	#[tangram_serialize(id = 8)]
	pub parent: Option<tg::process::Id>,

	/// The put of the process's parent, which is put before the process, in the same transaction, so that the index links the process to a parent that was not indexed.
	#[tangram_serialize(default, id = 27, skip_serializing_if = "Option::is_none")]
	pub parent_process: Option<Box<Arg>>,

	/// Permissions granted after validation. The process's own put grants them even if its data loses, so that permissions merge as a union, and another principal's put grants them only if the process is new or the put carries both its data and its children.
	#[tangram_serialize(id = 18)]
	pub permissions: Vec<crate::permission::put::Arg>,

	#[tangram_serialize(id = 19)]
	pub principal: tg::Principal,

	/// The spawn request to put in a scheduler's queue, in the same transaction, only if the process put is accepted.
	#[tangram_serialize(default, id = 28, skip_serializing_if = "Option::is_none")]
	pub queue: Option<crate::scheduler::process::put::Arg>,

	/// Register sandbox membership during verified process initialization; ordinary writes leave this unset.
	#[tangram_serialize(id = 9)]
	pub sandbox: Option<tg::sandbox::Id>,

	/// The number of the write from the counter of the process's boot, which orders the writes of the process's holders, and which decides whether the end of the boot fails the process.
	#[tangram_serialize(default, id = 25, skip_serializing_if = "is_default")]
	pub sequence: u64,

	#[tangram_serialize(id = 10)]
	pub storage: Set,

	/// Require even root and the process itself to match the indexed data and children before the caller uses them as proof.
	#[tangram_serialize(default, id = 26, skip_serializing_if = "is_default")]
	pub strict: bool,

	#[tangram_serialize(id = 11)]
	pub time_to_touch: std::time::Duration,

	#[tangram_serialize(id = 12)]
	pub touched_at: i64,
}

/// The records that a process put reads from the index for its merge, besides the existing process.
#[derive(Clone, Copy, Debug, Default)]
pub struct Context<'a> {
	/// Whether the indexed parent accepts the process as a child, or `None` if the put has no parent or the parent is not indexed.
	pub accepts_child: Option<bool>,

	/// The first children of the existing process, when `compares_children` is true.
	pub children: Option<&'a [tg::process::data::Child]>,

	/// The existing process's data, when `reads_data` is true.
	pub data: Option<&'a tg::process::Data>,

	/// The record of the sandbox that `context_sandbox` names.
	pub sandbox: Option<&'a crate::sandbox::Sandbox>,
}

/// What a process put writes to the index.
pub struct Merge {
	/// Whether the index puts the arg's permissions.
	pub permissions: bool,

	/// The record to write, or `None` if the put leaves the record as it is.
	pub update: Option<Update>,
}

/// The record that a process put writes, and the relationships that it adds.
pub struct Update {
	/// The lists that the put sets for the first time, whose children or objects the index writes.
	pub added: super::Set,

	/// Whether the record, its relationships, or its data changed, which enqueues an update of the process.
	pub changed: bool,

	/// The data to store, which replaces the stored data.
	pub data: Option<tg::process::Data>,

	/// Whether the index links the process to its parent.
	pub parent: bool,

	pub process: super::Process,

	/// How the put moves the key that lists the process as unfinished.
	pub unfinished: Unfinished,
}

/// How a process put moves the key that lists an unfinished process by its creation time, so that the index holds exactly one such key for each unfinished record and none for any other record.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Unfinished {
	/// The creation time of the key to delete.
	pub delete: Option<i64>,

	/// The creation time of the key to put.
	pub put: Option<i64>,
}

impl Arg {
	/// Get the puts that the index applies for this put, in order, which are the put of the parent that it carries and then the put itself.
	pub fn puts(&self) -> impl Iterator<Item = &Self> {
		self.parent_process
			.as_deref()
			.into_iter()
			.chain(std::iter::once(self))
	}

	/// Get the sandbox that the put names, either to register the process in it or in the process's data.
	#[must_use]
	pub fn sandbox(&self) -> Option<&tg::sandbox::Id> {
		self.sandbox
			.as_ref()
			.or_else(|| self.data.as_ref().and_then(|data| data.sandbox.as_ref()))
	}

	/// Whether the merge compares the put's data with the existing data.
	#[must_use]
	pub fn compares_data(&self) -> bool {
		self.data.is_some()
			&& (self.strict || self.principal != tg::Principal::Process(self.id.clone()))
	}

	/// Whether the merge reads the existing data for comparison or to complete a finished record.
	#[must_use]
	pub fn reads_data(&self, existing: Option<&super::Process>) -> bool {
		let status = existing.and_then(|existing| existing.status);
		status.is_some_and(|status| {
			self.compares_data() || (self.data.is_some() && status.is_finished())
		})
	}

	/// Whether the merge compares the arg's children with the existing children, which the index reads for it.
	#[must_use]
	pub fn compares_children(&self, existing: Option<&super::Process>) -> bool {
		existing.is_some_and(|existing| existing.set.children)
			&& self.children.is_some()
			&& (self.strict || !self.can_set_children())
	}

	fn can_set_children(&self) -> bool {
		self.principal.is_root() || self.principal == tg::Principal::Process(self.id.clone())
	}

	/// The sandbox whose record the merge reads, which is the sandbox of a process's first write of data with a boot, which the end of the boot applies to. A process whose unfinished record already exists needs no read, because the end of its boot by the sandbox's scheduler failed it in the same transaction, and its holder writes nothing at or above its own end.
	#[must_use]
	pub fn context_sandbox(&self, existing: Option<&super::Process>) -> Option<tg::sandbox::Id> {
		let data = self.data.as_ref()?;
		if !Self::checks_end(existing) {
			return None;
		}
		self.boot?;
		data.sandbox.clone()
	}

	/// Merge the put with the existing record, which is the one rule that every index backend applies, so that writes applied in any order produce the same record.
	pub fn merge(
		&self,
		existing: Option<&super::Process>,
		context: Context<'_>,
	) -> tg::Result<tg::Result<Merge>> {
		// Validate the arg.
		if let Err(error) = self.validate() {
			return Ok(Err(error));
		}

		// Validate the process data and children against the existing record.
		if let Some(existing) = existing {
			if let Err(error) = self.validate_existing(existing, context.data)? {
				return Ok(Err(error));
			}
			if self.children.is_some() && !existing.set.children && !self.can_set_children() {
				return Ok(Err(tg::error!(
					"cannot verify the existing process children"
				)));
			}
			if self.compares_children(Some(existing))
				&& let Err(error) = self.validate_children(context.children.unwrap_or_default())?
			{
				return Ok(Err(error));
			}
		}

		// Reject a write that changes the boot of a process whose record has one.
		let existing_boot = existing.and_then(|existing| existing.boot);
		if let (Some(existing_boot), Some(boot)) = (existing_boot, self.boot)
			&& existing_boot != boot
		{
			return Ok(Err(tg::error!(
				id = %self.id,
				"cannot change the boot of an existing process"
			)));
		}
		let boot = existing_boot.or(self.boot);

		// Put the permissions of every accepted put of the process itself, even one whose data loses, so that permissions merge as a union. Another principal's put proves what it grants only if the process is new or the put carries both its data and its children.
		let permissions = self.principal == tg::Principal::Process(self.id.clone())
			|| existing.is_none()
			|| (self.data.is_some() && self.children.is_some());

		// Get the end of the process's boot if it applies to the write, which it does if the write is numbered at or above the end.
		let end = boot
			.and_then(|boot| context.sandbox?.ends.get(&boot))
			.filter(|end| self.sequence >= end.sequence && Self::checks_end(existing))
			.filter(|_| self.data.is_some());

		// Keep the stored data unless the arg's data supersedes it, and ignore the error, log, and output lists of a write that the end fails or that the process writes to its finished record, because they describe data that the record does not have.
		let superseded = self.supersedes(existing);
		let finished = existing
			.is_some_and(|existing| existing.status.is_some_and(|status| status.is_finished()));
		let mut arg = std::borrow::Cow::Borrowed(self);
		if !superseded {
			arg.to_mut().data = None;
		}
		if end.is_some() || (finished && self.principal == tg::Principal::Process(self.id.clone()))
		{
			let arg = arg.to_mut();
			arg.error = None;
			arg.log = None;
			arg.output = None;
		}
		let arg = arg.as_ref();
		let sequence = if superseded {
			arg.sequence
		} else {
			existing.map_or(arg.sequence, |existing| existing.sequence)
		};
		let merge = !arg.complete();

		// Touch the process unless it was touched within the time to touch.
		let time_to_touch = i64::try_from(arg.time_to_touch.as_secs()).unwrap();
		let touch = existing.is_none_or(|existing| {
			arg.touched_at.saturating_sub(existing.touched_at) >= time_to_touch
		});
		let touched_at = existing.map_or(arg.touched_at, |existing| {
			if touch {
				existing.touched_at.max(arg.touched_at)
			} else {
				existing.touched_at
			}
		});

		// Get the lists that the put sets for the first time.
		let existing_set = existing.map(|existing| &existing.set);
		let added = super::Set {
			children: arg.children.is_some() && existing_set.is_none_or(|set| !set.children),
			command_objects: arg.command.is_some()
				&& existing_set.is_none_or(|set| !set.command_objects),
			error_objects: arg.error.is_some() && existing_set.is_none_or(|set| !set.error_objects),
			log_objects: arg.log.is_some() && existing_set.is_none_or(|set| !set.log_objects),
			output_objects: arg.output.is_some()
				&& existing_set.is_none_or(|set| !set.output_objects),
		};

		// Link the process to its parent if the indexed parent accepts it, which it does unless the parent finished without listing it.
		let parent = arg.parent.is_some() && context.accepts_child == Some(true);

		// Merge the set, storage, and metadata with the existing record unless the put is complete.
		let mut set = arg.set();
		if merge && let Some(existing) = existing {
			set.merge(&existing.set);
		}
		let mut storage = arg.storage;
		if merge && let Some(existing) = existing {
			storage.insert(existing.storage);
		}
		let mut metadata = arg.metadata.clone();
		if merge && let Some(existing) = existing {
			metadata.merge(&existing.metadata);
		}

		let mut data = arg.data.clone();

		// Record the process as failed if the end of its boot applies to the write, with the write's data even if it would not supersede the record's, because the failure ends an unfinished record. The failed record carries the end's number.
		let mut sequence = sequence;
		if let Some(end) = end
			&& let Some(finished) = self.data.clone()
		{
			data = Some(fail(finished, end));
			sequence = end.sequence;
		}

		// Complete a finished record with the earliest start among the writes of the process, so that a record that the end of its boot failed is the same whichever write's data the end failed.
		if data.is_none()
			&& existing
				.is_some_and(|existing| existing.status.is_some_and(|status| status.is_finished()))
			&& let (Some(write), Some(existing_data)) = (&self.data, context.data)
		{
			data = complete(existing_data, write);
		}

		// Take the earliest creation time of the existing record and the arg's data, so that the creation time is the same in every order of the writes.
		let created_at = existing
			.and_then(|existing| existing.created_at)
			.into_iter()
			.chain(self.data.as_ref().map(|data| data.created_at))
			.min();

		// Take the status, creator, owner, location, and sandbox from the data, or keep the existing ones.
		let status = data
			.as_ref()
			.map(|data| data.status)
			.or_else(|| existing.and_then(|existing| existing.status));
		let creator = data.as_ref().map_or_else(
			|| existing.map_or_default(|existing| existing.creator.clone()),
			|data| data.creator.clone(),
		);
		let owner = data.as_ref().map_or_else(
			|| existing.map_or_default(|existing| existing.owner.clone()),
			|data| data.owner.clone(),
		);

		// Preserve the remote location when the process is reused locally.
		let previous = existing.and_then(|process| process.location.as_ref());
		let location = arg
			.location
			.as_ref()
			.filter(|location| {
				!(arg.cached
					&& location.is_local()
					&& previous.is_some_and(tg::Location::is_remote))
			})
			.or(previous)
			.cloned();

		let sandbox = arg.data.as_ref().map_or_else(
			|| {
				arg.sandbox
					.clone()
					.or_else(|| existing.and_then(|existing| existing.sandbox.clone()))
			},
			|data| data.sandbox.clone(),
		);

		// Leave the record as it is if nothing changed and the process is not touched.
		let changed = parent
			|| arg.sandbox.is_some()
			|| data.is_some()
			|| existing.is_none_or(|existing| {
				existing.boot != boot
					|| existing.location != location
					|| existing.metadata != metadata
					|| existing.sandbox != sandbox
					|| existing.set != set
					|| existing.storage != storage
			});
		if !changed && !touch && existing.is_some_and(|existing| existing.created_at == created_at)
		{
			let merge = Merge {
				permissions,
				update: None,
			};
			return Ok(Ok(merge));
		}

		// Create the record.
		let reference_count = existing.map_or(0, |existing| existing.reference_count);
		let process = super::Process {
			boot,
			command_id: arg.command_id.clone(),
			created_at,
			creator,
			location,
			metadata,
			owner,
			reference_count,
			sandbox,
			sequence,
			set,
			status,
			storage,
			touched_at,
		};
		let unfinished = Unfinished::new(existing, &process);
		let update = Update {
			added,
			changed,
			data,
			parent,
			process,
			unfinished,
		};
		let merge = Merge {
			permissions,
			update: Some(update),
		};

		Ok(Ok(merge))
	}

	pub fn validate(&self) -> tg::Result<()> {
		if let Some(data) = &self.data {
			data.validate_id(&self.id)?;
		}

		if self.principal != tg::Principal::Process(self.id.clone())
			&& self
				.data
				.as_ref()
				.is_some_and(|data| !data.status.is_finished())
		{
			return Err(tg::error!("expected a finished process"));
		}

		// Require the boot and the sandbox of unfinished data, so that every unfinished record is listed under its boot, whose end fails it, and require data with a boot, so that a boot is set only together with data that the end of the boot can fail.
		if let Some(data) = &self.data
			&& !data.status.is_finished()
			&& (self.boot.is_none() || data.sandbox.is_none())
		{
			return Err(tg::error!(
				id = %self.id,
				"expected the boot and the sandbox of an unfinished process"
			));
		}
		if self.boot.is_some() && self.data.is_none() {
			return Err(tg::error!(id = %self.id, "expected the data of a process with a boot"));
		}
		if let Some(parent) = &self.parent_process
			&& (self.parent.as_ref() != Some(&parent.id) || parent.parent_process.is_some())
		{
			return Err(tg::error!(
				id = %self.id,
				"the put of the parent must name the process's parent and carry no other put"
			));
		}
		if let Some(queue) = &self.queue
			&& queue.process != self.id
		{
			return Err(tg::error!(
				id = %self.id,
				"the scheduler request must name the same process"
			));
		}
		let Some(children) = &self.children else {
			return Ok(());
		};
		let mut ids = BTreeSet::new();
		for child in children {
			if !ids.insert(&child.process.node) {
				return Err(tg::error!("the process children must be unique"));
			}
		}

		Ok(())
	}

	pub fn validate_existing(
		&self,
		existing: &super::Process,
		existing_data: Option<&tg::process::Data>,
	) -> tg::Result<tg::Result<()>> {
		// Reject a write that changes the creator or the owner of a process whose record has them.
		if existing.status.is_some()
			&& let Some(data) = &self.data
			&& (data.creator != existing.creator || data.owner != existing.owner)
		{
			return Ok(Err(tg::error!(
				id = %self.id,
				"cannot change the creator or the owner of an existing process"
			)));
		}

		// Reject a write that changes the sandbox of a process whose record has one, with its data or without.
		let sandbox = self
			.data
			.as_ref()
			.map_or(self.sandbox.as_ref(), |data| data.sandbox.as_ref());
		if existing.sandbox.is_some()
			&& (self.data.is_some() || self.sandbox.is_some())
			&& sandbox != existing.sandbox.as_ref()
		{
			return Ok(Err(tg::error!(
				id = %self.id,
				"cannot change the sandbox of an existing process"
			)));
		}

		// Reject a write that changes the command of an existing process.
		if self.command_id != existing.command_id {
			return Ok(Err(
				tg::error!(id = %self.id, "cannot replace an existing process"),
			));
		}

		// Accept the process's own writes in any order, which the merge orders, keeping the first end that arrives.
		if !self.compares_data() {
			return Ok(Ok(()));
		}

		if let (Some(data), Some(existing)) = (&self.data, existing_data) {
			let data = data.clone().without_location();
			let existing = existing.clone().without_location();
			let data = deser_value::to_value(&data)
				.map_err(|error| tg::error!(!error, "failed to serialize the process contents"))?;
			let existing = deser_value::to_value(&existing)
				.map_err(|error| tg::error!(!error, "failed to serialize the process contents"))?;
			if data != existing {
				return Ok(Err(
					tg::error!(id = %self.id, "cannot replace an existing process"),
				));
			}
		}

		Ok(Ok(()))
	}

	pub fn validate_children(
		&self,
		existing: &[tg::process::data::Child],
	) -> tg::Result<tg::Result<()>> {
		let Some(children) = &self.children else {
			return Ok(Ok(()));
		};
		let normalize = |child: &tg::process::data::Child| child.clone().without_location();
		if !children
			.iter()
			.map(normalize)
			.eq(existing.iter().map(normalize))
		{
			return Ok(Err(tg::error!(
				"cannot replace the existing process children"
			)));
		}
		Ok(Ok(()))
	}

	/// Whether the end of the process's boot applies to the write, which it does if the index has no data for the process. An unfinished record always has its boot, so the end of its boot by the sandbox's scheduler found it under its boot and failed it in the same transaction.
	fn checks_end(existing: Option<&super::Process>) -> bool {
		existing.is_none_or(|existing| existing.status.is_none())
	}

	/// Whether the arg's data supersedes the existing record's data. The first end to arrive is final, an end supersedes unfinished data, and otherwise a write supersedes the writes with lower sequences.
	#[must_use]
	fn supersedes(&self, existing: Option<&super::Process>) -> bool {
		let Some(data) = &self.data else {
			return false;
		};
		let Some(status) = existing.and_then(|existing| existing.status) else {
			return true;
		};
		if status.is_finished() {
			return false;
		}
		if data.status.is_finished() {
			return true;
		}
		let sequence = existing.map_or(0, |existing| existing.sequence);
		self.sequence > sequence
	}

	#[must_use]
	pub fn complete(&self) -> bool {
		self.set().complete()
			&& self.metadata.subtree.count.is_some()
			&& self.metadata.subtree.depth.is_some()
			&& self.metadata.subtree.command_objects.complete()
			&& self.metadata.subtree.error_objects.complete()
			&& self.metadata.subtree.log_objects.complete()
			&& self.metadata.subtree.output_objects.complete()
			&& self.metadata.node.command_objects.complete()
			&& self.metadata.node.error_objects.complete()
			&& self.metadata.node.log_objects.complete()
			&& self.metadata.node.output_objects.complete()
	}

	#[must_use]
	pub fn set(&self) -> super::Set {
		super::Set {
			children: self.children.is_some(),
			command_objects: self.command.is_some(),
			error_objects: self.error.is_some(),
			log_objects: self.log.is_some(),
			output_objects: self.output.is_some(),
		}
	}

	/// Create the write that records a process as failed because the end of its boot by the sandbox's scheduler covers it, or `None` if the index has no unfinished record with data for the process. Every index backend calls this for each process that it lists under the ended boot. The write carries the record's command, boot, sandbox, and time, so that the merge cannot reject it and leaves the record's time as it is.
	#[must_use]
	pub fn failed(
		id: &tg::process::Id,
		existing: Option<&super::Process>,
		data: Option<tg::process::Data>,
		sandbox: &crate::sandbox::Sandbox,
	) -> Option<Self> {
		let existing = existing?;
		if existing.status.is_none_or(|status| status.is_finished()) {
			return None;
		}
		let end = sandbox.ends.get(&existing.boot?)?;
		let mut data = fail(data?, end);
		if let Some(sandbox) = &existing.sandbox {
			data.sandbox = Some(sandbox.clone());
		}
		let arg = Self {
			account: None,
			boot: existing.boot,
			cached: false,
			captures: crate::capture::Captures::default(),
			children: None,
			command: None,
			command_id: existing.command_id.clone(),
			data: Some(data),
			error: None,
			id: id.clone(),
			location: None,
			log: None,
			metadata: tg::process::Metadata::default(),
			name: tg::Name::default(),
			output: None,
			parent: None,
			parent_process: None,
			permissions: Vec::new(),
			principal: tg::Principal::Process(id.clone()),
			queue: None,
			sandbox: None,
			sequence: end.sequence,
			storage: Set::default(),
			strict: false,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: existing.touched_at,
		};

		Some(arg)
	}
}

impl Unfinished {
	/// Get how a put that replaces the existing record with the process moves the unfinished key, which it deletes if the existing record had one at another creation time or none, and puts if the process has one that the existing record did not.
	#[must_use]
	pub fn new(existing: Option<&super::Process>, process: &super::Process) -> Self {
		let previous = existing.and_then(super::Process::unfinished);
		let current = process.unfinished();
		if previous == current {
			return Self::default();
		}
		Self {
			delete: previous,
			put: current,
		}
	}
}

/// Finish a process's data as failed by the end of its boot, with the end's time and error, or a cancellation if the end has no error. Clear the log, the output, and the actual checksum, which only the process's own finish sets, so that the failed data is the same whichever write's data it fails.
fn fail(mut data: tg::process::Data, end: &crate::sandbox::End) -> tg::process::Data {
	let error = end.error.clone().unwrap_or_else(|| {
		tg::Either::Left(tg::error::Data {
			code: Some(tg::error::Code::Cancellation),
			message: Some("the boot ended".to_owned()),
			..Default::default()
		})
	});
	data.cacheable = false;
	data.checksum.actual = None;
	data.exit = Some(1);
	data.finished_at = Some(end.at);
	data.log = None;
	data.output = None;
	data.set_error(Some(error));
	data.status = tg::process::Status::Finished;
	data
}

/// Complete a finished process's data with the earliest start of another write of the process, or return `None` if the write does not start the process earlier.
fn complete(data: &tg::process::Data, write: &tg::process::Data) -> Option<tg::process::Data> {
	let started_at = write.started_at?;
	if data
		.started_at
		.is_some_and(|existing| existing <= started_at)
	{
		return None;
	}
	let mut data = data.clone();
	data.started_at = Some(started_at);
	Some(data)
}
