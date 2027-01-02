use {
	super::super::{Index, Kind},
	foundationdb_tuple as fdbt,
	futures::TryStreamExt as _,
	num_traits::ToPrimitive as _,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
};

/// Get the options for an index in the cloud databases' cluster, or `None` if the cloud databases are not available.
pub(super) fn options() -> Option<crate::Options> {
	let cluster = tangram_tests_util::database::cluster()?;
	let options = options_with_cluster(cluster);
	Some(options)
}

fn options_with_cluster(cluster: std::path::PathBuf) -> crate::Options {
	crate::Options {
		cleaning_partition_total: 1,
		cluster,
		fragment_size: 16,
		instance: Some(format!(
			"index_process_test_{:032x}/",
			rand::random::<u128>()
		)),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		permissions_partition_total: 1,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		read_batch_size: 4,
		read_concurrency: 4,
		read_queue_size: 256,
		storage_and_metadata_partition_total: 1,
		storage_relation_batch_size: 8,
		transaction_size_limit: None,
		usage_aggregation_partition_total: 1,
		usage_propagation_partition_total: 1,
		verification: crate::VerificationConfig { concurrency: 1 },
		write_concurrency: 1,
		write_queue_size: 64 * 1024 * 1024,
		write_batches: tangram_index::write::Batches::default(),
	}
}

fn process_arg(id: &tg::process::Id, data: tg::process::Data) -> tangram_index::process::put::Arg {
	// Give unfinished data a boot, which the index requires of every unfinished process.
	let boot = (!data.status.is_finished()).then_some(0);
	let command = tg::command::Id::new(b"command");
	tangram_index::process::put::Arg {
		account: None,
		boot,
		cached: false,
		captures: tangram_index::capture::Captures::default(),
		children: None,
		command: Some(vec![command.clone().into()]),
		command_id: command.into(),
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
		sequence: 0,
		storage: tg::process::storage::Set::NODE,
		strict: false,
		time_to_touch: std::time::Duration::ZERO,
		touched_at: 0,
	}
}

/// The sandbox of the processes that the tests write.
fn sandbox_id() -> tg::sandbox::Id {
	"sbx_0006gwnhtrsdvah1bjsskmh8bczm".parse().unwrap()
}

fn process_data(
	id: &tg::process::Id,
	status: tg::process::Status,
	host: String,
) -> tg::process::Data {
	let finished = status.is_finished();
	tg::process::Data {
		cacheable: false,
		checksum: tg::process::Checksum::default(),
		command: tg::Either::Right(tg::command::Id::new(b"command")),
		created_at: 0,
		creator: tg::Principal::Root,
		debug: None,
		error: None,
		exit: finished.then_some(0),
		finished_at: finished.then_some(0),
		host,
		id: id.clone(),
		log: None,
		output: None,
		owner: tg::Principal::Root,
		retry: false,
		sandbox: Some(sandbox_id()),
		started_at: Some(0),
		status,
		stderr: tg::process::Stdio::default(),
		stdin: tg::process::Stdio::default(),
		stdout: tg::process::Stdio::default(),
		tty: None,
	}
}

async fn count_process_data_fragments(index: &Index, id: &tg::process::Id) -> usize {
	crate::run(&index.database, async |txn| {
		let key = crate::Key::Process(crate::process::Key::ProcessData(id.clone()));
		let fragments = index.subspace.subspace(&key);
		let range = foundationdb::RangeOption::from(&fragments);
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		Ok(ControlFlow::Break(entries.len()))
	})
	.await
	.unwrap()
}

async fn put_process(index: &Index, arg: tangram_index::process::put::Arg) {
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutProcess(Box::new(arg))],
	};
	index.write(arg).await.unwrap().unwrap();
}

/// Clean with a ttl of zero until the clean is done, and return the cleaned processes.
async fn clean_processes(index: &Index) -> Vec<tg::process::Id> {
	let mut processes = Vec::new();
	for _ in 0..100 {
		let arg = tangram_index::clean::Arg {
			batch_size: 100,
			max_object_touched_at: 0,
			max_process_touched_at: 0,
			max_sandbox_touched_at: 0,
			now: 0,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::ZERO,
			usage: None,
		};
		let output = index.clean(arg).await.unwrap();
		processes.extend(output.processes);
		if output.done {
			return processes;
		}
	}
	panic!("the clean did not finish");
}

/// Clean until the clean is done with the cutoff and the time to touch, and return the cleaned processes and the earliest unfinished cutoff.
async fn clean_with_cutoff(
	index: &Index,
	max_touched_at: i64,
	time_to_touch: u64,
) -> (Vec<tg::process::Id>, Option<i64>) {
	let mut processes = Vec::new();
	let mut unfinished_cutoff = None;
	for _ in 0..100 {
		let arg = tangram_index::clean::Arg {
			batch_size: 100,
			max_object_touched_at: max_touched_at,
			max_process_touched_at: max_touched_at,
			max_sandbox_touched_at: max_touched_at,
			now: max_touched_at,
			partition_end: 1,
			partition_start: 0,
			time_to_touch: std::time::Duration::from_secs(time_to_touch),
			usage: None,
		};
		let output = index.clean(arg).await.unwrap();
		processes.extend(output.processes);
		unfinished_cutoff = unfinished_cutoff.or(output.unfinished_cutoff);
		if output.done {
			return (processes, unfinished_cutoff);
		}
	}
	panic!("the clean did not finish");
}

/// Get the creation times and the IDs of the processes that the index lists as unfinished.
async fn unfinished_processes(index: &Index) -> Vec<(i64, tg::process::Id)> {
	crate::run(&index.database, async |txn| {
		let prefix = Index::pack(
			&index.subspace,
			&(Kind::UnfinishedProcess.to_i32().unwrap(),),
		);
		let range = foundationdb::RangeOption::from(&fdbt::Subspace::from_bytes(prefix));
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		let processes = entries
			.iter()
			.map(|entry| {
				let crate::Key::Process(crate::process::Key::UnfinishedProcess {
					created_at,
					process,
				}) = Index::unpack(&index.subspace, entry.key()).unwrap()
				else {
					panic!("expected an unfinished process key");
				};
				(created_at, process)
			})
			.collect();
		Ok(ControlFlow::Break(processes))
	})
	.await
	.unwrap()
}

/// Get every order of the numbers below the length.
fn permutations(length: usize) -> Vec<Vec<usize>> {
	if length == 0 {
		return vec![Vec::new()];
	}
	let mut output = Vec::new();
	for order in permutations(length - 1) {
		for position in 0..=order.len() {
			let mut order = order.clone();
			order.insert(position, length - 1);
			output.push(order);
		}
	}
	output
}

/// Create the queued, started, and finished writes of a process, with different creation times.
fn lifecycle_args(id: &tg::process::Id) -> [tangram_index::process::put::Arg; 3] {
	let mut queued = queued_process_arg(id, &sandbox_id());
	queued.data.as_mut().unwrap().created_at = 5;
	let mut data = process_data(id, tg::process::Status::Started, String::new());
	data.created_at = 3;
	let mut started = process_arg(id, data);
	started.sequence = 1;
	let mut data = process_data(id, tg::process::Status::Finished, String::new());
	data.created_at = 5;
	let mut finished = process_arg(id, data);
	finished.sequence = 2;
	[queued, started, finished]
}

async fn try_get_process(
	index: &Index,
	id: &tg::process::Id,
) -> Option<tangram_index::process::Process> {
	index
		.try_get_processes(std::slice::from_ref(id))
		.await
		.unwrap()
		.pop()
		.unwrap()
}

/// Run the storage and metadata updates until the queue is empty.
async fn drain(index: &Index) {
	for _ in 0..100 {
		let arg =
			crate::tests::update_arg(tangram_index::update::Kind::StorageAndMetadata, 1024, 0, 1);
		if index.update(arg).await.unwrap().count == 0 {
			return;
		}
	}
	panic!("the storage and metadata updates did not drain");
}

#[tokio::test]
async fn rewriting_process_data_replaces_its_fragments() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();

		// Put started process data that spans many fragments.
		let data = process_data(&id, tg::process::Status::Started, "host".repeat(100));
		put_process(index, process_arg(&id, data)).await;
		let started = count_process_data_fragments(index, &id).await;

		// Finish the process with shorter data.
		let data = process_data(&id, tg::process::Status::Finished, String::new());
		let bytes = tangram_index::process::data::serialize(&data).unwrap();
		put_process(index, process_arg(&id, data)).await;
		let finished = count_process_data_fragments(index, &id).await;

		// Verify that the stale fragments were removed and that the record and data agree.
		assert!(finished < started);
		assert_eq!(finished, bytes.len().div_ceil(16));
		let (process, stored) = index
			.try_get_processes_with_data(std::slice::from_ref(&id))
			.await
			.unwrap()
			.pop()
			.unwrap()
			.unwrap();
		assert_eq!(process.status, Some(tg::process::Status::Finished));
		assert_eq!(
			tangram_index::process::data::serialize(&stored.unwrap()).unwrap(),
			bytes
		);
	})
	.await;
}

fn creator_permission_arg(id: &tg::process::Id) -> tangram_index::permission::put::Arg {
	let permission = tg::authorization::Permission::Process(
		tg::authorization::permission::process::Permission::Parent,
	);
	tangram_index::permission::put::Arg {
		created_at: 0,
		permissions: permission.into(),
		resource: id.clone().into(),
		source: tangram_index::permission::Source::Direct {
			expires_at: Some(i64::MAX),
		},
		subject: tg::authorization::Subject::Public,
		time_to_touch: None,
		version: None,
	}
}

#[tokio::test]
async fn a_queued_record_that_arrives_after_the_process_started_puts_its_permissions() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();

		// Start the process.
		let data = process_data(&id, tg::process::Status::Started, String::new());
		put_process(index, process_arg(&id, data)).await;

		// Put a queued record that another principal rejects, and verify that it puts no permissions.
		let data = process_data(&id, tg::process::Status::Queued, String::new());
		let mut arg = process_arg(&id, data.clone());
		arg.permissions = vec![creator_permission_arg(&id)];
		arg.principal = tg::Principal::Root;
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(arg))],
		};
		assert!(index.write(arg).await.unwrap().is_err());
		let permission = tangram_index::permission::get::Arg {
			resource: id.clone().into(),
			subject: tg::authorization::Subject::Public,
		};
		let permissions = index
			.get_permissions(std::slice::from_ref(&permission))
			.await
			.unwrap();
		assert_eq!(permissions[0].permissions, Vec::new());

		// Put the queued record with the creator permission.
		let mut arg = process_arg(&id, data);
		arg.permissions = vec![creator_permission_arg(&id)];
		put_process(index, arg).await;

		// Verify that the process is still started and that the creator permission was put.
		let process = index
			.try_get_processes(std::slice::from_ref(&id))
			.await
			.unwrap()
			.pop()
			.unwrap()
			.unwrap();
		assert_eq!(process.status, Some(tg::process::Status::Started));
		let permissions = index
			.get_permissions(std::slice::from_ref(&permission))
			.await
			.unwrap();
		assert_eq!(
			permissions[0].permissions,
			vec![tg::authorization::Permission::Process(
				tg::authorization::permission::process::Permission::Parent
			)]
		);
	})
	.await;
}

#[tokio::test]
async fn cleaning_a_process_deletes_its_data() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let data = process_data(&id, tg::process::Status::Finished, "host".repeat(100));
		put_process(index, process_arg(&id, data)).await;
		assert!(count_process_data_fragments(index, &id).await > 1);

		// Clean until the process is deleted.
		for _ in 0..100 {
			let arg = tangram_index::clean::Arg {
				batch_size: 100,
				max_object_touched_at: i64::MAX,
				max_process_touched_at: i64::MAX,
				max_sandbox_touched_at: i64::MAX,
				now: i64::MAX,
				partition_end: 1,
				partition_start: 0,
				time_to_touch: std::time::Duration::ZERO,
				usage: None,
			};
			let output = index.clean(arg).await.unwrap();
			if output.done {
				break;
			}
		}

		// Verify that the process and its data are gone.
		let processes = index
			.try_get_processes(std::slice::from_ref(&id))
			.await
			.unwrap();
		assert!(processes[0].is_none());
		assert_eq!(count_process_data_fragments(index, &id).await, 0);
		let txn = index.database.create_trx().unwrap();
		for key in [
			crate::process::Key::ProcessSet(id.clone()),
			crate::process::Key::ProcessStorageAndMetadata(id.clone()),
		] {
			let key = Index::pack(&index.subspace, &crate::Key::Process(key));
			assert!(txn.get(&key, false).await.unwrap().is_none());
		}
	})
	.await;
}

#[tokio::test]
async fn an_unfinished_process_is_cleaned_only_after_it_finishes() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();

		// Verify that a clean keeps the started process.
		let data = process_data(&id, tg::process::Status::Started, String::new());
		put_process(index, process_arg(&id, data)).await;
		assert_eq!(clean_processes(index).await, Vec::new());
		assert!(try_get_process(index, &id).await.is_some());

		// Verify that a clean deletes the process after it finishes with the same touch time.
		let data = process_data(&id, tg::process::Status::Finished, String::new());
		put_process(index, process_arg(&id, data)).await;
		assert_eq!(clean_processes(index).await, vec![id.clone()]);
		assert!(try_get_process(index, &id).await.is_none());
	})
	.await;
}

#[tokio::test]
async fn a_finished_process_is_cleaned() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let data = process_data(&id, tg::process::Status::Finished, String::new());
		put_process(index, process_arg(&id, data)).await;
		assert_eq!(clean_processes(index).await, vec![id.clone()]);
		assert!(try_get_process(index, &id).await.is_none());
	})
	.await;
}

#[tokio::test]
async fn a_process_without_a_status_is_cleaned() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let data = process_data(&id, tg::process::Status::Finished, String::new());
		let mut arg = process_arg(&id, data);
		arg.data = None;
		put_process(index, arg).await;
		assert_eq!(try_get_process(index, &id).await.unwrap().status, None);
		assert_eq!(clean_processes(index).await, vec![id.clone()]);
		assert!(try_get_process(index, &id).await.is_none());
	})
	.await;
}

#[tokio::test]
async fn putting_a_process_without_data_keeps_its_cache_entry() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let command: tg::object::Id = tg::command::Id::new(b"command").into();
		let mut data = process_data(&id, tg::process::Status::Finished, String::new());
		data.cacheable = true;
		put_process(index, process_arg(&id, data.clone())).await;
		assert_eq!(
			index
				.try_get_cached_processes(&command)
				.await
				.unwrap()
				.len(),
			1
		);

		// Put the finished process again as another principal, which preserves the stored data.
		let mut arg = process_arg(&id, data);
		arg.principal = tg::Principal::Root;
		put_process(index, arg).await;

		// Verify that the process is still a cache candidate.
		let cached = index.try_get_cached_processes(&command).await.unwrap();
		assert_eq!(cached.len(), 1);
		assert_eq!(cached[0].1.id, id);
	})
	.await;
}

#[tokio::test]
async fn touching_a_process_with_data_returns_its_data() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let missing = tg::process::Id::new();
		let data = process_data(&id, tg::process::Status::Finished, "host".repeat(100));
		let bytes = tangram_index::process::data::serialize(&data).unwrap();
		put_process(index, process_arg(&id, data)).await;

		// Touch the process and a missing process with data.
		let output = index
			.touch_processes_with_data_with_account(
				&[id.clone(), missing],
				None,
				None,
				1,
				std::time::Duration::ZERO,
			)
			.await
			.unwrap();

		// Verify that the touched process is returned with its data and the missing process is absent.
		let (process, stored) = output[0].clone().unwrap();
		assert_eq!(process.touched_at, 1);
		assert_eq!(
			tangram_index::process::data::serialize(&stored.unwrap()).unwrap(),
			bytes
		);
		assert!(output[1].is_none());
	})
	.await;
}

#[test]
fn validate_the_fragment_size_against_the_value_limit() {
	let mut options = options_with_cluster("fdb.cluster".into());
	for fragment_size in [1, 100_000] {
		options.fragment_size = fragment_size;
		assert!(Index::validate_options(&options).is_ok());
	}
	for fragment_size in [0, 100_001] {
		options.fragment_size = fragment_size;
		assert!(Index::validate_options(&options).is_err());
	}
}

async fn count_delegations(index: &Index, subject: &tg::authorization::Subject) -> usize {
	crate::run(&index.database, async |txn| {
		let prefix = Index::pack(
			&index.subspace,
			&(
				Kind::DelegationSubject.to_i32().unwrap(),
				subject.to_string(),
			),
		);
		let range = foundationdb::RangeOption::from(&fdbt::Subspace::from_bytes(prefix));
		let result = txn
			.get_ranges_keyvalues(range, false)
			.try_collect::<Vec<_>>()
			.await;
		let entries = crate::retry!(result);
		Ok(ControlFlow::Break(entries.len()))
	})
	.await
	.unwrap()
}

#[tokio::test]
async fn a_finished_process_accepts_only_the_children_that_it_lists() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let parent = tg::process::Id::new();
		let listed = tg::process::Id::new();
		let unlisted = tg::process::Id::new();

		// Finish the parent with a list of children that includes only the listed child.
		let mut arg = process_arg(
			&parent,
			process_data(&parent, tg::process::Status::Finished, String::new()),
		);
		arg.children = Some(vec![tg::process::data::Child {
			cached: false,
			location: None,
			process: tg::Named::with_node(listed.clone()),
		}]);
		put_process(index, arg).await;

		// Start both children with the parent, and delegate the parent's authority to each.
		for child in [&listed, &unlisted] {
			let mut arg = process_arg(
				child,
				process_data(child, tg::process::Status::Started, String::new()),
			);
			arg.parent = Some(parent.clone());
			let delegation = tangram_index::delegation::put::Arg {
				expires_at: i64::MAX,
				resource: tg::command::Id::new(b"command").into(),
				source: tg::authorization::Subject::Process(parent.clone()),
				subject: tg::authorization::Subject::Process(child.clone()),
				version: None,
			};
			let arg = tangram_index::write::Arg {
				writes: vec![
					tangram_index::Write::PutProcess(Box::new(arg)),
					tangram_index::Write::PutDelegation(Box::new(delegation)),
				],
			};
			index.write(arg).await.unwrap().unwrap();
		}

		// Verify that the parent lists only the listed child, and that only the listed child received the parent's authority.
		let children = index
			.try_get_process_children(&parent, std::io::SeekFrom::Start(0), 10)
			.await
			.unwrap()
			.unwrap();
		let children = children
			.into_iter()
			.map(|child| child.process.node)
			.collect::<Vec<_>>();
		assert_eq!(children, vec![listed.clone()]);
		let subject = tg::authorization::Subject::Process(listed.clone());
		assert_eq!(count_delegations(index, &subject).await, 1);
		let subject = tg::authorization::Subject::Process(unlisted.clone());
		assert_eq!(count_delegations(index, &subject).await, 0);
		let processes = index
			.try_get_processes(std::slice::from_ref(&unlisted))
			.await
			.unwrap();
		assert!(processes[0].is_some());
	})
	.await;
}

#[tokio::test]
async fn a_put_links_a_child_to_the_parent_that_it_carries() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let parent = tg::process::Id::new();
		let child = tg::process::Id::new();

		// Put the child with a parent that is not indexed.
		put_process(index, child_arg(&child, &parent)).await;

		// Verify that the parent is indexed and lists the child.
		assert_eq!(
			process_status(index, &parent).await,
			Some(tg::process::Status::Started)
		);
		assert_eq!(process_children(index, &parent).await, vec![child]);
	})
	.await;
}

#[tokio::test]
async fn a_rejected_parent_put_does_not_reject_the_child_that_carries_it() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let parent = tg::process::Id::new();
		let child = tg::process::Id::new();
		let data = process_data(&parent, tg::process::Status::Started, String::new());
		put_process(index, process_arg(&parent, data)).await;

		// Put the child with a put of the parent that changes the parent's command.
		let mut arg = child_arg(&child, &parent);
		arg.parent_process.as_mut().unwrap().command_id = tg::command::Id::new(b"other").into();
		let writes = vec![tangram_index::Write::PutProcess(Box::new(arg))];
		assert!(write_all(index, writes).await.is_err());

		// Verify that the indexed parent lists the child.
		assert_eq!(process_children(index, &parent).await, vec![child]);
	})
	.await;
}

#[tokio::test]
async fn a_spawn_request_is_queued_only_if_its_process_is_accepted() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let sandbox = tg::sandbox::Id::new();
		let scheduler = tg::scheduler::Id::new();
		let accepted = tg::process::Id::new();
		let rejected = tg::process::Id::new();
		put_process(index, queued_process_arg(&rejected, &sandbox)).await;

		// Put a process with its spawn request.
		let queue = |id: &tg::process::Id| tangram_index::scheduler::process::put::Arg {
			process: id.clone(),
			request: b"request".to_vec(),
			scheduler: scheduler.clone(),
		};
		let mut arg = queued_process_arg(&accepted, &sandbox);
		arg.queue = Some(queue(&accepted));
		put_process(index, arg).await;

		// Put a spawn request with a process whose command changes.
		let mut arg = queued_process_arg(&rejected, &sandbox);
		arg.command_id = tg::command::Id::new(b"other").into();
		arg.queue = Some(queue(&rejected));
		let writes = vec![tangram_index::Write::PutProcess(Box::new(arg))];
		assert!(write_all(index, writes).await.is_err());

		// Verify that the scheduler's queue holds only the accepted process.
		let processes = index.get_scheduler_processes(&scheduler).await.unwrap();
		let processes = processes
			.into_iter()
			.map(|process| (process.id, process.request))
			.collect::<Vec<_>>();
		assert_eq!(processes, vec![(accepted, b"request".to_vec())]);
	})
	.await;
}

/// Create the arg that links a child to a started parent, whose put the arg carries.
fn child_arg(id: &tg::process::Id, parent: &tg::process::Id) -> tangram_index::process::put::Arg {
	let data = process_data(parent, tg::process::Status::Started, String::new());
	let parent_process = process_arg(parent, data);
	let data = process_data(id, tg::process::Status::Started, String::new());
	let mut arg = process_arg(id, data);
	arg.boot = None;
	arg.command = None;
	arg.data = None;
	arg.parent = Some(parent.clone());
	arg.parent_process = Some(Box::new(parent_process));

	arg
}

async fn process_children(index: &Index, id: &tg::process::Id) -> Vec<tg::process::Id> {
	let children = index
		.try_get_process_children(id, std::io::SeekFrom::Start(0), 10)
		.await
		.unwrap()
		.unwrap();
	children
		.into_iter()
		.map(|child| child.process.node)
		.collect()
}

#[tokio::test]
async fn a_write_cannot_change_the_creator_or_the_owner_of_a_process() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let user = tg::Principal::Process(tg::process::Id::new());

		// Start the process.
		let data = process_data(&id, tg::process::Status::Started, String::new());
		put_process(index, process_arg(&id, data.clone())).await;

		// Put the process's own data with another creator, and verify that the write is rejected.
		let mut changed = data.clone();
		changed.creator = user.clone();
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(process_arg(
				&id, changed,
			)))],
		};
		assert!(index.write(arg).await.unwrap().is_err());

		// Put the process's own data with another owner, and verify that the write is rejected.
		let mut changed = data.clone();
		changed.owner = user;
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(process_arg(
				&id, changed,
			)))],
		};
		assert!(index.write(arg).await.unwrap().is_err());

		// Put the process's own data with the same creator and owner, and verify that they are unchanged.
		put_process(index, process_arg(&id, data)).await;
		let process = index
			.try_get_processes(std::slice::from_ref(&id))
			.await
			.unwrap()
			.pop()
			.unwrap()
			.unwrap();
		assert_eq!(process.creator, tg::Principal::Root);
		assert_eq!(process.owner, tg::Principal::Root);
	})
	.await;
}

#[tokio::test]
async fn a_write_cannot_change_the_sandbox_of_a_process() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let sandbox = tg::sandbox::Id::new();

		// Queue the process in a sandbox.
		let mut data = process_data(&id, tg::process::Status::Queued, String::new());
		data.sandbox = Some(sandbox.clone());
		put_process(index, process_arg(&id, data.clone())).await;

		// Start the process in another sandbox, and verify that the write is rejected.
		let mut changed = data.clone();
		changed.sandbox = Some(tg::sandbox::Id::new());
		changed.status = tg::process::Status::Started;
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutProcess(Box::new(process_arg(
				&id, changed,
			)))],
		};
		assert!(index.write(arg).await.unwrap().is_err());

		// Start the process in its sandbox with a later number, and verify that the write is accepted.
		data.status = tg::process::Status::Started;
		let mut arg = process_arg(&id, data);
		arg.sequence = 1;
		put_process(index, arg).await;
		let process = index
			.try_get_processes(std::slice::from_ref(&id))
			.await
			.unwrap()
			.pop()
			.unwrap()
			.unwrap();
		assert_eq!(process.status, Some(tg::process::Status::Started));
		assert_eq!(process.sandbox, Some(sandbox));
	})
	.await;
}

fn sandbox_put_arg(
	id: &tg::sandbox::Id,
	boot: u64,
	status: tg::sandbox::Status,
) -> tangram_index::sandbox::put::Arg {
	let data = tg::sandbox::get::Output {
		data: tg::sandbox::Data {
			allocation: None,
			boot,
			cpu: None,
			creator: tg::Principal::Root,
			error: None,
			expires_at: None,
			hostname: None,
			id: id.clone(),
			memory: None,
			mounts: Vec::new(),
			network: None,
			owner: tg::Principal::Root,
			status,
			stopped_at: status.is_stopped().then_some(1),
			storage: None,
			time_to_live: None,
			time_to_stop: None,
			usage: None,
		},
		location: None,
	};
	tangram_index::sandbox::put::Arg {
		account: None,
		created_at: 1,
		data: Some(data),
		id: id.clone(),
		location: None,
		permissions: Vec::new(),
		principal: tg::Principal::Sandbox(id.clone()),
		process: None,
		processes: None,
		queue: None,
		runner: None,
		scheduler: None,
		sequence: 0,
		stopped_boot: None,
		stopped_usage: None,
		touched_at: 1,
	}
}

/// Create the arg of a queued process in a sandbox.
pub(super) fn queued_process_arg(
	id: &tg::process::Id,
	sandbox: &tg::sandbox::Id,
) -> tangram_index::process::put::Arg {
	let mut data = process_data(id, tg::process::Status::Queued, String::new());
	data.sandbox = Some(sandbox.clone());
	data.started_at = None;
	process_arg(id, data)
}

async fn process_status(index: &Index, id: &tg::process::Id) -> Option<tg::process::Status> {
	index
		.try_get_processes(std::slice::from_ref(id))
		.await
		.unwrap()
		.pop()
		.unwrap()
		.unwrap()
		.status
}

async fn write_all(index: &Index, writes: Vec<tangram_index::Write>) -> tg::Result<()> {
	let arg = tangram_index::write::Arg { writes };
	index.write(arg).await.unwrap().map(|_| ())
}

#[tokio::test]
async fn a_queued_process_of_a_boot_that_its_holder_ended_stays_queued() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		for boot in [0, 1] {
			// Record a sandbox whose holder ended boot 0 with the number three, and that started boot 1.
			let sandbox = tg::sandbox::Id::new();
			let id = tg::process::Id::new();
			let started = sandbox_put_arg(&sandbox, 0, tg::sandbox::Status::Started);
			let mut end = sandbox_put_arg(&sandbox, 0, tg::sandbox::Status::Stopped);
			end.sequence = 3;
			let next = sandbox_put_arg(&sandbox, 1, tg::sandbox::Status::Started);
			for arg in [started, end, next] {
				let write = tangram_index::Write::PutSandbox(Box::new(arg));
				write_all(index, vec![write]).await.unwrap();
			}

			// Put a queued process of the boot, and verify that it stays queued, because a live holder finishes its own processes.
			let mut arg = queued_process_arg(&id, &sandbox);
			arg.boot = Some(boot);
			let write = tangram_index::Write::PutProcess(Box::new(arg));
			write_all(index, vec![write]).await.unwrap();
			assert_eq!(
				process_status(index, &id).await,
				Some(tg::process::Status::Queued)
			);
		}
	})
	.await;
}

#[tokio::test]
async fn a_zero_end_fails_the_unfinished_processes_of_exactly_its_boot() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		// Record a sandbox at boot 0 with an unfinished and a finished process of the boot, and an unfinished process of the next boot.
		let sandbox = tg::sandbox::Id::new();
		let started = sandbox_put_arg(&sandbox, 0, tg::sandbox::Status::Started);
		let write = tangram_index::Write::PutSandbox(Box::new(started));
		write_all(index, vec![write]).await.unwrap();
		let unfinished = tg::process::Id::new();
		let finished = tg::process::Id::new();
		let other = tg::process::Id::new();
		let mut arg = queued_process_arg(&unfinished, &sandbox);
		arg.boot = Some(0);
		let mut writes = vec![tangram_index::Write::PutProcess(Box::new(arg))];
		let mut data = process_data(&finished, tg::process::Status::Finished, String::new());
		data.sandbox = Some(sandbox.clone());
		let mut arg = process_arg(&finished, data);
		arg.boot = Some(0);
		writes.push(tangram_index::Write::PutProcess(Box::new(arg)));
		let mut arg = queued_process_arg(&other, &sandbox);
		arg.boot = Some(1);
		writes.push(tangram_index::Write::PutProcess(Box::new(arg)));
		write_all(index, writes).await.unwrap();

		// End the boot with the number zero, and verify that only the unfinished process of the boot is finished.
		let end = sandbox_put_arg(&sandbox, 0, tg::sandbox::Status::Stopped);
		let write = tangram_index::Write::PutSandbox(Box::new(end));
		write_all(index, vec![write]).await.unwrap();
		assert_eq!(
			process_status(index, &unfinished).await,
			Some(tg::process::Status::Finished)
		);
		assert_eq!(
			process_status(index, &finished).await,
			Some(tg::process::Status::Finished)
		);
		assert_eq!(
			process_status(index, &other).await,
			Some(tg::process::Status::Queued)
		);
		let listed = unfinished_processes(index)
			.await
			.into_iter()
			.map(|(_, process)| process)
			.collect::<Vec<_>>();
		assert_eq!(listed, vec![other.clone()]);

		// Put a late queued process of the boot, and verify that it is finished, because its write is numbered at the boot's end.
		let late = tg::process::Id::new();
		let mut arg = queued_process_arg(&late, &sandbox);
		arg.boot = Some(0);
		let write = tangram_index::Write::PutProcess(Box::new(arg));
		write_all(index, vec![write]).await.unwrap();
		assert_eq!(
			process_status(index, &late).await,
			Some(tg::process::Status::Finished)
		);
		let listed = unfinished_processes(index)
			.await
			.into_iter()
			.map(|(_, process)| process)
			.collect::<Vec<_>>();
		assert_eq!(listed, vec![other]);
	})
	.await;
}

#[tokio::test]
async fn an_unfinished_process_is_listed_once_under_its_earliest_creation_time_in_every_order() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		for length in [2, 3] {
			for order in permutations(length) {
				// Apply the writes in the order.
				let id = tg::process::Id::new();
				let args = lifecycle_args(&id);
				for index_ in &order {
					put_process(index, args[*index_].clone()).await;
				}

				// Verify that the unstarted and started writes list the process once under the earliest creation time, and that the finish removes it.
				let listed = unfinished_processes(index)
					.await
					.into_iter()
					.filter(|(_, process)| *process == id)
					.collect::<Vec<_>>();
				let expected = if length == 2 {
					vec![(3, id.clone())]
				} else {
					Vec::new()
				};
				assert_eq!(
					listed, expected,
					"the order {order:?} listed the process wrongly"
				);
			}
		}
	})
	.await;
}

#[tokio::test]
async fn the_clean_keeps_what_was_touched_after_the_oldest_unfinished_process_was_created() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		// Put two unfinished processes and a finished process that was touched after both were created.
		let first = tg::process::Id::new();
		let mut arg = queued_process_arg(&first, &sandbox_id());
		arg.data.as_mut().unwrap().created_at = 100;
		put_process(index, arg).await;
		let second = tg::process::Id::new();
		let mut arg = queued_process_arg(&second, &sandbox_id());
		arg.data.as_mut().unwrap().created_at = 50;
		put_process(index, arg).await;
		let finished = tg::process::Id::new();
		let data = process_data(&finished, tg::process::Status::Finished, String::new());
		let mut arg = process_arg(&finished, data);
		arg.touched_at = 200;
		put_process(index, arg).await;

		// Verify that the oldest of several unfinished processes lowers the cutoff and keeps the finished process.
		let (processes, cutoff) = clean_with_cutoff(index, 1000, 10).await;
		assert_eq!(processes, Vec::new());
		assert_eq!(cutoff, Some(39));

		// Finish the oldest process, and verify that the remaining unfinished process sets the cutoff.
		let mut data = process_data(&second, tg::process::Status::Finished, String::new());
		data.created_at = 50;
		let mut arg = process_arg(&second, data);
		arg.sequence = 1;
		put_process(index, arg).await;
		let (processes, cutoff) = clean_with_cutoff(index, 1000, 10).await;
		assert_eq!(processes, vec![second.clone()]);
		assert_eq!(cutoff, Some(89));

		// Finish the last process, and verify that the clean uses the caller's cutoff and removes both finished processes.
		let mut data = process_data(&first, tg::process::Status::Finished, String::new());
		data.created_at = 100;
		let mut arg = process_arg(&first, data);
		arg.sequence = 1;
		put_process(index, arg).await;
		let (mut processes, cutoff) = clean_with_cutoff(index, 1000, 10).await;
		processes.sort();
		let mut expected = vec![first, finished];
		expected.sort();
		assert_eq!(processes, expected);
		assert_eq!(cutoff, None);
		assert_eq!(unfinished_processes(index).await, Vec::new());
	})
	.await;
}

#[tokio::test]
async fn a_process_queued_in_one_batch_with_its_children_and_objects_completes() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		// Create the objects of the processes.
		let leaf = super::directory(&[]);
		let command = super::directory(&[("leaf", leaf.id.clone())]);
		let output = super::directory(&[("output", leaf.id.clone())]);

		// Create a finished parent and its finished children, which share the objects.
		let parent = tg::process::Id::new();
		let children = (0..4).map(|_| tg::process::Id::new()).collect::<Vec<_>>();
		let arg = |id: &tg::process::Id, children: &[tg::process::Id]| {
			let data = process_data(id, tg::process::Status::Finished, String::new());
			let mut arg = process_arg(id, data);
			arg.children = Some(
				children
					.iter()
					.map(|child| tg::process::data::Child {
						cached: false,
						location: None,
						process: tg::Named::with_node(child.clone()),
					})
					.collect(),
			);
			arg.command = Some(vec![command.id.clone()]);
			arg.command_id = command.id.clone();
			arg.error = Some(tg::update::Update::Clear);
			arg.log = Some(tg::update::Update::Clear);
			arg.output = Some(tg::update::Update::Set(vec![output.id.clone()]));
			arg
		};

		// Put the objects and the processes in one write, so that every node is queued in one batch.
		let objects = [leaf, command.clone(), output.clone()]
			.into_iter()
			.map(|object| tangram_index::Write::PutObject(Box::new(object)));
		let processes = std::iter::once(arg(&parent, &children))
			.chain(children.iter().map(|child| arg(child, &[])))
			.map(|process| tangram_index::Write::PutProcess(Box::new(process)));
		let writes = objects.chain(processes).collect();
		let write = tangram_index::write::Arg { writes };
		index.write(write).await.unwrap().unwrap();

		// Drain the updates and verify that every process is complete.
		drain(index).await;
		for id in children.iter().chain([&parent]) {
			let process = try_get_process(index, id).await.unwrap();
			assert!(process.complete(), "the process {id} is incomplete");
		}
		let process = try_get_process(index, &parent).await.unwrap();
		assert_eq!(process.metadata.subtree.count, Some(5));
		assert_eq!(process.metadata.subtree.depth, Some(2));
		assert_eq!(process.metadata.node.command_objects.count, Some(2));
		assert_eq!(process.metadata.node.output_objects.count, Some(2));
	})
	.await;
}

#[tokio::test]
async fn checking_a_child_conflicts_only_with_changes_to_the_child_list() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let id = tg::process::Id::new();
		let child = tg::process::Id::new();
		put_process(
			index,
			process_arg(
				&id,
				process_data(&id, tg::process::Status::Started, String::new()),
			),
		)
		.await;
		let check = async || {
			let txn = index.database.create_trx().unwrap();
			let accepted = Index::try_get_process_accepts_child_with_transaction(
				&txn,
				&index.subspace,
				&id,
				&child,
			)
			.await
			.unwrap();
			assert!(matches!(accepted, ControlFlow::Break(Some(true))));
			// Give the reader a write so that FoundationDB checks its read conflict ranges.
			txn.set(&index.subspace.pack(&("probe",)), &[]);
			txn
		};
		let reader = check().await;
		let writer = index.database.create_trx().unwrap();
		let key = Index::pack(
			&index.subspace,
			&crate::Key::Process(crate::process::Key::ProcessStorageAndMetadata(id.clone())),
		);
		let mut derived = tangram_index::process::StorageAndMetadata::deserialize(
			&writer.get(&key, false).await.unwrap().unwrap(),
		)
		.unwrap();
		derived.metadata.subtree.depth = Some(1);
		writer.set(&key, &derived.serialize().unwrap());
		writer.commit().await.unwrap();
		reader.commit().await.unwrap();
		let reader = check().await;
		let mut finish = process_arg(
			&id,
			process_data(&id, tg::process::Status::Finished, String::new()),
		);
		finish.children = Some(vec![]);
		put_process(index, finish).await;
		let Err(error) = reader.commit().await else {
			panic!("the child check should have conflicted")
		};
		assert_eq!(error.code(), 1020);
	})
	.await;
}
