use tangram_client::prelude::*;

/// A call's independent index writes, which may execute in any order across multiple transactions.
#[derive(Clone, Debug, Default, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub struct Arg {
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Vec::is_empty")]
	pub writes: Vec<crate::Write>,
}

#[derive(Clone, Debug, tangram_serialize::Deserialize, tangram_serialize::Serialize)]
pub enum Write {
	#[tangram_serialize(id = 25)]
	DeleteDelegations(Box<crate::delegation::delete::Arg>),

	#[tangram_serialize(id = 39)]
	DeleteCapture(Box<crate::capture::delete::Arg>),

	#[tangram_serialize(id = 22)]
	DeleteCheckout(Box<crate::checkout::delete::Arg>),

	#[tangram_serialize(id = 0)]
	DeletePermission(Box<crate::permission::delete::Arg>),

	#[tangram_serialize(id = 1)]
	DeleteGroup(Box<crate::group::delete::Arg>),

	#[tangram_serialize(id = 2)]
	DeleteGroupMember(Box<crate::group::member::delete::Arg>),

	#[tangram_serialize(id = 3)]
	DeleteOrganization(Box<crate::organization::delete::Arg>),

	#[tangram_serialize(id = 4)]
	DeleteOrganizationMember(Box<crate::organization::member::delete::Arg>),

	#[tangram_serialize(id = 46)]
	DeleteRunnerPush(Box<crate::runner::push::delete::Arg>),

	#[tangram_serialize(id = 5)]
	DeleteSandbox(Box<crate::sandbox::delete::Arg>),

	#[tangram_serialize(id = 35)]
	DeleteSchedulerProcess(Box<crate::scheduler::process::delete::Arg>),

	#[tangram_serialize(id = 33)]
	DeleteSchedulerSandbox(Box<crate::scheduler::sandbox::delete::Arg>),

	#[tangram_serialize(id = 37)]
	DeleteSecret(Box<crate::secret::delete::Arg>),

	#[tangram_serialize(id = 6)]
	DeleteTag(Box<crate::tag::delete::Arg>),

	#[tangram_serialize(id = 7)]
	DeleteUser(Box<crate::user::delete::Arg>),

	#[tangram_serialize(id = 30)]
	EnqueueCapture(Box<crate::capture::enqueue::Arg>),

	#[tangram_serialize(id = 8)]
	PutCheckout(Box<crate::checkout::put::Arg>),

	#[tangram_serialize(id = 24)]
	PutDelegation(Box<crate::delegation::put::Arg>),

	#[tangram_serialize(id = 9)]
	PutPermission(Box<crate::permission::put::Arg>),

	#[tangram_serialize(id = 10)]
	PutGroup(Box<crate::group::put::Arg>),

	#[tangram_serialize(id = 11)]
	PutGroupMember(Box<crate::group::member::put::Arg>),

	#[tangram_serialize(id = 40)]
	PutIndexer(Box<crate::indexer::put::Arg>),

	#[tangram_serialize(id = 12)]
	PutObject(Box<crate::object::put::Arg>),

	#[tangram_serialize(id = 13)]
	PutOrganization(Box<crate::organization::put::Arg>),

	#[tangram_serialize(id = 14)]
	PutOrganizationMember(Box<crate::organization::member::put::Arg>),

	#[tangram_serialize(id = 20)]
	PutAccountObject(Box<crate::usage::storage::put::ObjectArg>),

	#[tangram_serialize(id = 21)]
	PutAccountProcess(Box<crate::usage::storage::put::ProcessArg>),

	#[tangram_serialize(id = 15)]
	PutProcess(Box<crate::process::put::Arg>),

	#[tangram_serialize(id = 48)]
	PutRunner(Box<crate::runner::put::Arg>),

	#[tangram_serialize(id = 32)]
	PutRunnerScheduler(Box<crate::runner::put::SchedulerArg>),

	#[tangram_serialize(id = 47)]
	PutRunnerPush(Box<crate::runner::push::put::Arg>),

	#[tangram_serialize(id = 17)]
	PutSandbox(Box<crate::sandbox::put::Arg>),

	#[tangram_serialize(id = 41)]
	PutScheduler(Box<crate::scheduler::put::Arg>),

	#[tangram_serialize(id = 34)]
	PutSchedulerSandbox(Box<crate::scheduler::sandbox::put::Arg>),

	#[tangram_serialize(id = 38)]
	PutSecret(Box<crate::secret::put::Arg>),

	#[tangram_serialize(id = 18)]
	PutTag(Box<crate::tag::put::Arg>),

	#[tangram_serialize(id = 19)]
	PutUser(Box<crate::user::put::Arg>),

	#[tangram_serialize(id = 42)]
	TouchCheckouts(Box<crate::checkout::touch::Arg>),

	#[tangram_serialize(id = 43)]
	TouchObjects(Box<crate::object::touch::Arg>),

	#[tangram_serialize(id = 44)]
	TouchProcesses(Box<crate::process::touch::Arg>),

	#[tangram_serialize(id = 45)]
	UpdateIndexer(Box<crate::indexer::update::Arg>),
}

/// The output of a write that returns one.
#[derive(Clone, Debug)]
pub enum Output {
	Checkouts(Vec<Option<crate::checkout::Checkout>>),
	Objects(Vec<Option<crate::object::Object>>),
	Processes(Vec<Option<(crate::process::Process, Option<tg::process::Data>)>>),
}

/// The priority of a call's writes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
	High,
	Low,
	Normal,
}

/// What a write changes in common with other writes, so that writes with the same affinity run in sequence in one transaction rather than conflict in concurrent ones.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Affinity {
	Parent(tg::process::Id),
	Process(tg::process::Id),
	Sandbox(tg::sandbox::Id),
}

/// The limits for a batch of write requests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Batch {
	/// Stop taking requests once their estimated bytes reach this threshold.
	pub batch_bytes: Option<usize>,

	/// The maximum number of requests. None leaves the count unlimited.
	pub batch_size: Option<usize>,
}

impl Default for Batch {
	fn default() -> Self {
		Self {
			batch_bytes: Some(1024 * 1024),
			batch_size: None,
		}
	}
}

impl Batch {
	#[must_use]
	pub fn full(self, count: usize, bytes: usize) -> bool {
		self.batch_bytes.is_some_and(|limit| bytes >= limit)
			|| self.batch_size.is_some_and(|limit| count >= limit)
	}
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Batches {
	pub default: Batch,
	pub priority: Batch,
}

impl Batches {
	#[must_use]
	pub fn uniform(batch_bytes: usize) -> Self {
		let batch = Batch {
			batch_bytes: Some(batch_bytes),
			batch_size: None,
		};
		Self {
			default: batch,
			priority: batch,
		}
	}

	#[must_use]
	pub fn for_request(self, arg: &Arg) -> Batch {
		if self.default != self.priority && arg.writes.iter().any(Write::uses_priority_queue) {
			self.priority
		} else {
			self.default
		}
	}
}

impl Arg {
	pub fn deserialize(bytes: &[u8]) -> tg::Result<Self> {
		tangram_serialize::from_slice(bytes)
			.map_err(|error| tg::error!(!error, "failed to deserialize the index write arg"))
	}

	pub fn serialize(&self) -> tg::Result<Vec<u8>> {
		tangram_serialize::to_vec(self)
			.map_err(|error| tg::error!(!error, "failed to serialize the index write arg"))
	}

	#[must_use]
	pub fn is_empty(&self) -> bool {
		self.writes.is_empty()
	}

	/// Keep priority queue writes and synchronous writes high, background captures low, and mixed priorities normal.
	#[must_use]
	pub fn priority(&self) -> Priority {
		let high = self.writes.iter().all(|write| {
			if write.uses_priority_queue() {
				return true;
			}
			matches!(
				write,
				Write::DeleteGroup(_)
					| Write::DeleteGroupMember(_)
					| Write::DeleteOrganization(_)
					| Write::DeleteOrganizationMember(_)
					| Write::DeletePermission(_)
					| Write::DeleteSecret(_)
					| Write::DeleteTag(_)
					| Write::DeleteUser(_)
					| Write::PutIndexer(_)
					| Write::PutScheduler(_)
					| Write::PutSecret(_)
					| Write::PutTag(_)
					| Write::TouchCheckouts(_)
					| Write::TouchObjects(_)
					| Write::TouchProcesses(_)
					| Write::UpdateIndexer(_)
			)
		});
		if high {
			return Priority::High;
		}
		let low = self
			.writes
			.iter()
			.all(|write| matches!(write, Write::DeleteCapture(_)));
		if low {
			return Priority::Low;
		}
		Priority::Normal
	}
}

impl Write {
	/// Route process, sandbox, and scheduler records through the indexer's priority queue.
	#[must_use]
	pub fn uses_priority_queue(&self) -> bool {
		matches!(
			self,
			Self::DeleteSandbox(_)
				| Self::DeleteSchedulerProcess(_)
				| Self::DeleteSchedulerSandbox(_)
				| Self::PutProcess(_)
				| Self::PutSandbox(_)
				| Self::PutSchedulerSandbox(_)
		)
	}

	/// Route sibling appends by parent, then other sandbox writes by sandbox. The writer uses every affinity to keep concurrent transactions from changing the same records or lists.
	pub fn affinities(&self) -> impl Iterator<Item = Affinity> {
		// Route a child by the parent whose list it appends to.
		let parent = self
			.process()
			.and_then(|process| process.parent.clone())
			.map(Affinity::Parent);

		// Include the sandbox and the sandboxes of the processes the write carries.
		let sandbox = match self {
			Self::DeleteSandbox(arg) => Some(&arg.id),
			Self::DeleteSchedulerProcess(arg) => Some(&arg.sandbox),
			Self::DeleteSchedulerSandbox(arg) => Some(&arg.sandbox),
			Self::PutProcess(arg) => arg.sandbox(),
			Self::PutSandbox(arg) => Some(&arg.id),
			Self::PutSchedulerSandbox(arg) => Some(&arg.sandbox),
			_ => None,
		};
		let others = self
			.processes()
			.filter_map(crate::process::put::Arg::sandbox)
			.filter(move |id| Some(*id) != sandbox);
		let sandboxes = sandbox
			.into_iter()
			.chain(others)
			.cloned()
			.map(Affinity::Sandbox);

		// Include each process put and any child list it replaces.
		let processes = self.processes().flat_map(|process| {
			let id = Affinity::Process(process.id.clone());
			let children = process
				.children
				.is_some()
				.then(|| Affinity::Parent(process.id.clone()));
			std::iter::once(id).chain(children)
		});

		// Include writes that also change the process, its scheduler request, or its account entry.
		let ids: &[_] = match self {
			Self::DeleteSchedulerProcess(arg) => std::slice::from_ref(&arg.process),
			Self::PutAccountProcess(arg) => std::slice::from_ref(&arg.process),
			Self::TouchProcesses(arg) => &arg.ids,
			_ => &[],
		};
		parent
			.into_iter()
			.chain(sandboxes)
			.chain(processes)
			.chain(ids.iter().cloned().map(Affinity::Process))
	}
}

impl Write {
	/// Get the name of this write's kind.
	#[must_use]
	pub fn kind(&self) -> &'static str {
		match self {
			Self::DeleteCapture(_) => "delete_capture",
			Self::DeleteCheckout(_) => "delete_checkout",
			Self::DeleteDelegations(_) => "delete_delegations",
			Self::DeleteGroup(_) => "delete_group",
			Self::DeleteGroupMember(_) => "delete_group_member",
			Self::DeleteOrganization(_) => "delete_organization",
			Self::DeleteOrganizationMember(_) => "delete_organization_member",
			Self::DeletePermission(_) => "delete_permission",
			Self::DeleteRunnerPush(_) => "delete_runner_push",
			Self::DeleteSandbox(_) => "delete_sandbox",
			Self::DeleteSchedulerProcess(_) => "delete_scheduler_process",
			Self::DeleteSchedulerSandbox(_) => "delete_scheduler_sandbox",
			Self::DeleteSecret(_) => "delete_secret",
			Self::DeleteTag(_) => "delete_tag",
			Self::DeleteUser(_) => "delete_user",
			Self::EnqueueCapture(_) => "enqueue_capture",
			Self::PutAccountObject(_) => "put_account_object",
			Self::PutAccountProcess(_) => "put_account_process",
			Self::PutCheckout(_) => "put_checkout",
			Self::PutDelegation(_) => "put_delegation",
			Self::PutGroup(_) => "put_group",
			Self::PutGroupMember(_) => "put_group_member",
			Self::PutIndexer(_) => "put_indexer",
			Self::PutObject(_) => "put_object",
			Self::PutOrganization(_) => "put_organization",
			Self::PutOrganizationMember(_) => "put_organization_member",
			Self::PutPermission(_) => "put_permission",
			Self::PutProcess(_) => "put_process",
			Self::PutRunner(_) => "put_runner",
			Self::PutRunnerScheduler(_) => "put_runner_scheduler",
			Self::PutRunnerPush(_) => "put_runner_push",
			Self::PutSandbox(_) => "put_sandbox",
			Self::PutScheduler(_) => "put_scheduler",
			Self::PutSchedulerSandbox(_) => "put_scheduler_sandbox",
			Self::PutSecret(_) => "put_secret",
			Self::PutTag(_) => "put_tag",
			Self::PutUser(_) => "put_user",
			Self::TouchCheckouts(_) => "touch_checkouts",
			Self::TouchObjects(_) => "touch_objects",
			Self::TouchProcesses(_) => "touch_processes",
			Self::UpdateIndexer(_) => "update_indexer",
		}
	}
}

impl Write {
	/// Get whether this write returns an output.
	#[must_use]
	pub fn has_output(&self) -> bool {
		matches!(
			self,
			Self::TouchCheckouts(_) | Self::TouchObjects(_) | Self::TouchProcesses(_)
		)
	}
}

impl Write {
	/// Get the process that grants authority and the other process that receives it, for a delegation or a capture from one process to another.
	#[must_use]
	pub fn process_grant(&self) -> Option<(tg::process::Id, tg::process::Id)> {
		match self {
			Self::EnqueueCapture(arg) => arg.process_grant(),
			Self::PutDelegation(arg) => arg.process_grant(),
			_ => None,
		}
	}
}

impl Write {
	/// Get every process that this write puts, in order, which are the parent that the process's put carries and then the process.
	pub fn processes(&self) -> impl Iterator<Item = &crate::process::put::Arg> {
		self.process()
			.into_iter()
			.flat_map(crate::process::put::Arg::puts)
	}

	/// Get the process that this write puts, either directly or carried by a sandbox.
	#[must_use]
	pub fn process(&self) -> Option<&crate::process::put::Arg> {
		match self {
			Self::PutProcess(arg) => Some(arg),
			Self::PutSandbox(arg) => arg.process.as_deref(),
			_ => None,
		}
	}
}

impl Affinity {
	/// Hash the affinity with 64-bit FNV-1a over its ID's string, which is the same on every server and in every process and version.
	#[must_use]
	pub fn stable_hash(&self) -> u64 {
		let id = match self {
			Self::Parent(id) | Self::Process(id) => id.to_string(),
			Self::Sandbox(id) => id.to_string(),
		};
		let mut hash = 0xcbf2_9ce4_8422_2325_u64;
		for byte in id.bytes() {
			hash ^= u64::from(byte);
			hash = hash.wrapping_mul(0x0100_0000_01b3);
		}
		hash
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn process_touches_and_account_entries_share_process_affinity() {
		let first = tg::process::Id::new();
		let second = tg::process::Id::new();
		let touch = crate::process::touch::Arg {
			account: None,
			data: false,
			ids: vec![first.clone(), second.clone()],
			permissions: None,
			put_account: false,
			time_to_touch: std::time::Duration::ZERO,
			touched_at: 0,
		};
		let account = crate::usage::storage::put::ProcessArg {
			account: crate::usage::Account::User(tg::user::Id::new()),
			process: second.clone(),
			touched_at: 0,
		};
		let touch = Write::TouchProcesses(Box::new(touch));
		let account = Write::PutAccountProcess(Box::new(account));
		assert!(
			touch
				.affinities()
				.eq([Affinity::Process(first), Affinity::Process(second.clone())])
		);
		assert!(account.affinities().eq([Affinity::Process(second)]));
	}

	#[test]
	fn scheduler_writes_and_sandbox_deletes_share_sandbox_affinity() {
		let id = tg::sandbox::Id::new();
		let put = crate::scheduler::sandbox::put::Arg {
			boot: 0,
			request: Vec::new(),
			sandbox: id.clone(),
			scheduler: tg::scheduler::Id::new(),
		};
		let delete = crate::scheduler::sandbox::delete::Arg {
			boot: 0,
			sandbox: id.clone(),
		};
		let sandbox = crate::sandbox::delete::Arg { id: id.clone() };
		for write in [
			Write::PutSchedulerSandbox(Box::new(put)),
			Write::DeleteSchedulerSandbox(Box::new(delete)),
			Write::DeleteSandbox(Box::new(sandbox)),
		] {
			assert!(write.affinities().eq([Affinity::Sandbox(id.clone())]));
		}
	}

	#[test]
	fn touches_and_registry_writes_roundtrip() {
		// Create the writes.
		let indexer = tg::indexer::Id::new();
		let object = tg::object::Id::from(tg::blob::Id::new(b"object"));
		let process = tg::process::Id::new();
		let scheduler = tg::scheduler::Id::new();
		let arg = Arg {
			writes: vec![
				crate::Write::DeleteCapture(Box::new(crate::capture::delete::Arg {
					id: vec![1; 16],
					partition: 3,
				})),
				crate::Write::PutIndexer(Box::new(crate::indexer::put::Arg {
					indexer: crate::indexer::Indexer::new(indexer.clone()),
				})),
				crate::Write::PutScheduler(Box::new(crate::scheduler::put::Arg {
					scheduler: crate::scheduler::Scheduler::new(scheduler.clone()),
				})),
				crate::Write::TouchCheckouts(Box::new(crate::checkout::touch::Arg {
					ids: vec![object.clone().into()],
					time_to_touch: std::time::Duration::from_secs(1),
					touched_at: 2,
				})),
				crate::Write::TouchObjects(Box::new(crate::object::touch::Arg {
					account: None,
					ids: vec![object.clone()],
					permissions: None,
					time_to_touch: std::time::Duration::from_secs(1),
					touched_at: 2,
				})),
				crate::Write::TouchProcesses(Box::new(crate::process::touch::Arg {
					account: None,
					data: true,
					ids: vec![process.clone()],
					permissions: None,
					put_account: false,
					time_to_touch: std::time::Duration::from_secs(1),
					touched_at: 2,
				})),
				crate::Write::UpdateIndexer(Box::new(crate::indexer::update::Arg {
					id: indexer.clone(),
					value: crate::indexer::update::Value::IndexReadSequence(7),
				})),
			],
		};

		// Serialize and deserialize the arg.
		let bytes = arg.serialize().unwrap();
		let arg = Arg::deserialize(&bytes).unwrap();

		// Verify the deserialized writes.
		assert_eq!(arg.priority(), Priority::Normal);
		let crate::Write::DeleteCapture(delete) = &arg.writes[0] else {
			panic!();
		};
		assert_eq!((delete.id.as_slice(), delete.partition), (&[1; 16][..], 3));
		let crate::Write::PutIndexer(put) = &arg.writes[1] else {
			panic!();
		};
		assert_eq!(put.indexer.id, indexer);
		let crate::Write::PutScheduler(put) = &arg.writes[2] else {
			panic!();
		};
		assert_eq!(put.scheduler.id, scheduler);
		let crate::Write::TouchCheckouts(touch) = &arg.writes[3] else {
			panic!();
		};
		assert_eq!(touch.ids, vec![tg::Id::from(object.clone())]);
		let crate::Write::TouchObjects(touch) = &arg.writes[4] else {
			panic!();
		};
		assert_eq!(touch.ids, vec![object]);
		let crate::Write::TouchProcesses(touch) = &arg.writes[5] else {
			panic!();
		};
		assert_eq!((touch.ids.as_slice(), touch.data), (&[process][..], true));
		let crate::Write::UpdateIndexer(update) = &arg.writes[6] else {
			panic!();
		};
		assert!(matches!(
			update.value,
			crate::indexer::update::Value::IndexReadSequence(7)
		));
		assert!(arg.writes[3..6].iter().all(crate::Write::has_output));
		assert_eq!(
			Arg {
				writes: arg.writes[1..].to_vec()
			}
			.priority(),
			Priority::High
		);
		assert_eq!(
			Arg {
				writes: arg.writes[..1].to_vec()
			}
			.priority(),
			Priority::Low
		);
	}

	#[test]
	fn serialization_roundtrip() {
		// Create the writes.
		let group = tg::group::Id::new();
		let organization = tg::organization::Id::new();
		let sandbox = tg::sandbox::Id::new();
		let tag = tg::tag::Id::new();
		let user = tg::user::Id::new();
		let data = tg::sandbox::get::Output {
			data: tg::sandbox::Data {
				allocation: None,
				boot: 0,
				cpu: Some(2.into()),
				creator: tg::Principal::User(user.clone()),
				error: None,
				expires_at: None,
				hostname: Some("host".into()),
				id: sandbox.clone(),
				memory: Some(1024.into()),
				mounts: Vec::new(),
				network: Some(tg::sandbox::Network::Bridge(tg::sandbox::Bridge {
					ports: vec!["127.0.0.1:8080:80/udp".parse().unwrap()],
				})),
				owner: tg::Principal::Root,
				status: tg::sandbox::Status::Destroyed,
				stopped_at: None,
				storage: None,
				time_to_live: Some(std::time::Duration::new(60, 123)),
				time_to_stop: None,
				usage: Some(tg::sandbox::Usage {
					cpu: tg::sandbox::ResourceUsage {
						consumption: 123,
						reservation: 0,
					},
					memory: tg::sandbox::ResourceUsage {
						consumption: 456,
						reservation: 0,
					},
					storage: tg::sandbox::ResourceUsage::default(),
				}),
			},
			location: None,
		};
		let arg = Arg {
			writes: vec![
				crate::Write::DeleteCheckout(Box::new(crate::checkout::delete::Arg {
					id: tag.clone().into(),
				})),
				crate::Write::DeletePermission(Box::new(crate::permission::delete::Arg {
					permissions: tg::authorization::permission::Set::Group(
						tg::authorization::permission::group::Set::READ,
					),
					resource: group.clone().into(),
					source: crate::permission::Source::Grant,
					subject: tg::authorization::Subject::Root,
				})),
				crate::Write::DeleteGroup(Box::new(crate::group::delete::Arg {
					id: group.clone(),
				})),
				crate::Write::DeleteOrganization(Box::new(crate::organization::delete::Arg {
					id: organization.clone(),
				})),
				crate::Write::DeleteTag(Box::new(crate::tag::delete::Arg { id: tag })),
				crate::Write::DeleteUser(Box::new(crate::user::delete::Arg { id: user.clone() })),
				crate::Write::PutPermission(Box::new(crate::permission::put::Arg {
					created_at: 1,
					permissions: tg::authorization::permission::Set::Group(
						tg::authorization::permission::group::Set::READ,
					),
					resource: group.clone().into(),
					source: crate::permission::Source::Grant,
					subject: tg::authorization::Subject::Root,
					time_to_touch: Some(std::time::Duration::new(30, 456)),
					version: None,
				})),
				crate::Write::PutGroupMember(Box::new(crate::group::member::put::Arg {
					group,
					member: tg::group::Member::User(user.clone()),
				})),
				crate::Write::PutOrganizationMember(Box::new(
					crate::organization::member::put::Arg {
						member: tg::organization::Member::User(user),
						organization,
					},
				)),
				crate::Write::PutSandbox(Box::new(crate::sandbox::put::Arg {
					account: None,
					created_at: 1,
					data: Some(data),
					id: sandbox.clone(),
					location: None,
					permissions: Vec::new(),
					principal: tg::Principal::Sandbox(sandbox.clone()),
					process: None,
					processes: None,
					queue: None,
					runner: None,
					scheduler: None,
					sequence: 0,
					stopped_boot: None,
					stopped_usage: None,
					touched_at: 2,
				})),
			],
		};

		// Serialize and deserialize the arg.
		let bytes = arg.serialize().unwrap();
		let arg = Arg::deserialize(&bytes).unwrap();

		// Verify the deserialized writes.
		assert_eq!(arg.writes.len(), 10);
		let crate::Write::PutPermission(permission_arg) = &arg.writes[6] else {
			panic!();
		};
		assert_eq!(
			permission_arg.time_to_touch,
			Some(std::time::Duration::new(30, 456))
		);
		assert!(matches!(&arg.writes[7], crate::Write::PutGroupMember(_)));
		assert!(matches!(
			&arg.writes[8],
			crate::Write::PutOrganizationMember(_)
		));
		let crate::Write::PutSandbox(sandbox_arg) = &arg.writes[9] else {
			panic!();
		};
		let data = sandbox_arg.data.as_ref().unwrap();
		assert_eq!(data.data.cpu, Some(2.into()));
		assert_eq!(
			data.data.time_to_live,
			Some(std::time::Duration::new(60, 123))
		);
		assert_eq!(data.data.usage.as_ref().unwrap().cpu.consumption, 123);
		assert_eq!(data.data.usage.as_ref().unwrap().memory.consumption, 456);
		assert_eq!(data.data.network.as_ref().unwrap().ports().len(), 1);
	}
}
