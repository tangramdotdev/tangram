use {super::super::Index, tangram_client::prelude::*};

#[tokio::test]
async fn sandbox_keys_resolve_by_boot() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let first = tg::scheduler::Id::new();
		let second = tg::scheduler::Id::new();
		let sandbox = tg::sandbox::Id::new();

		// A put records the request in the scheduler's queue and the scheduler as the sandbox's owner.
		write(index, put(&sandbox, 0, &first)).await;
		assert_eq!(queue(index, &first).await, vec![sandbox.clone()]);
		assert_eq!(owner(index, &sandbox).await, Some(first.clone()));

		// A put of a later boot moves the sandbox to the second scheduler, and an older put after it does not apply.
		write(index, put(&sandbox, 1, &second)).await;
		write(index, put(&sandbox, 0, &first)).await;
		assert_eq!(queue(index, &first).await, Vec::<tg::sandbox::Id>::new());
		assert_eq!(queue(index, &second).await, vec![sandbox.clone()]);

		// An older delete does not apply, and a delete of the boot removes both keys.
		write(index, delete(&sandbox, 0)).await;
		assert_eq!(owner(index, &sandbox).await, Some(second.clone()));
		write(index, delete(&sandbox, 1)).await;
		assert_eq!(queue(index, &second).await, Vec::<tg::sandbox::Id>::new());
		assert_eq!(owner(index, &sandbox).await, None);

		// A put of the boot after its delete does not apply.
		write(index, put(&sandbox, 1, &second)).await;
		assert_eq!(queue(index, &second).await, Vec::<tg::sandbox::Id>::new());

		// A delete that applies before its put wins.
		let other = tg::sandbox::Id::new();
		write(index, delete(&other, 0)).await;
		write(index, put(&other, 0, &first)).await;
		assert_eq!(owner(index, &other).await, None);
	})
	.await;
}

#[tokio::test]
async fn process_keys_resolve_in_any_order_and_a_clean_removes_a_delete_by_its_age() {
	let Some(options) = options() else {
		return;
	};
	super::run(&options, async |index| {
		let scheduler = tg::scheduler::Id::new();
		let sandbox = tg::sandbox::Id::new();

		// A put records the spawn in the scheduler's queue, a delete removes it, and the put applied again does not bring it back.
		let process = tg::process::Id::new();
		write(index, put_process(&process, &sandbox, &scheduler)).await;
		assert_eq!(processes(index, &scheduler).await, vec![process.clone()]);
		write(index, delete_process(&process, &sandbox, &scheduler, 5)).await;
		write(index, put_process(&process, &sandbox, &scheduler)).await;
		assert_eq!(
			processes(index, &scheduler).await,
			Vec::<tg::process::Id>::new()
		);

		// A clean before the delete's age keeps the record, so that a put does not apply.
		clean(index, 4).await;
		write(index, put_process(&process, &sandbox, &scheduler)).await;
		assert_eq!(
			processes(index, &scheduler).await,
			Vec::<tg::process::Id>::new()
		);

		// A clean at the delete's age removes the record.
		clean(index, 5).await;
		write(index, put_process(&process, &sandbox, &scheduler)).await;
		assert_eq!(processes(index, &scheduler).await, vec![process]);
	})
	.await;
}

fn options() -> Option<crate::Options> {
	let cluster = tangram_tests_util::database::cluster()?;
	let options = crate::Options {
		cleaning_partition_total: 1,
		cluster,
		fragment_size: 16,
		instance: Some(format!(
			"index_scheduler_test_{:032x}/",
			rand::random::<u128>()
		)),
		max_process_depth: None,
		object_permission_time_to_touch: std::time::Duration::ZERO,
		permissions_partition_total: 1,
		process_permission_time_to_touch: std::time::Duration::ZERO,
		read_batch_size: 4,
		read_concurrency: 64,
		read_queue_size: 256,
		storage_and_metadata_partition_total: 1,
		storage_relation_batch_size: 8,
		transaction_size_limit: None,
		usage_aggregation_partition_total: 1,
		usage_propagation_partition_total: 1,
		verification: crate::VerificationConfig { concurrency: 64 },
		write_concurrency: 1,
		write_queue_size: 64 * 1024 * 1024,
		write_batches: tangram_index::write::Batches::default(),
	};

	Some(options)
}

fn put(
	sandbox: &tg::sandbox::Id,
	boot: u64,
	scheduler: &tg::scheduler::Id,
) -> tangram_index::Write {
	let arg = tangram_index::scheduler::sandbox::put::Arg {
		boot,
		request: b"request".to_vec(),
		sandbox: sandbox.clone(),
		scheduler: scheduler.clone(),
	};
	tangram_index::Write::PutSchedulerSandbox(Box::new(arg))
}

fn delete(sandbox: &tg::sandbox::Id, boot: u64) -> tangram_index::Write {
	let arg = tangram_index::scheduler::sandbox::delete::Arg {
		boot,
		sandbox: sandbox.clone(),
	};
	tangram_index::Write::DeleteSchedulerSandbox(Box::new(arg))
}

async fn write(index: &Index, write: tangram_index::Write) {
	let arg = tangram_index::write::Arg {
		writes: vec![write],
	};
	index.write(arg).await.unwrap().unwrap();
}

async fn queue(index: &Index, scheduler: &tg::scheduler::Id) -> Vec<tg::sandbox::Id> {
	let sandboxes = index.get_scheduler_sandboxes(scheduler).await.unwrap();
	sandboxes.into_iter().map(|sandbox| sandbox.id).collect()
}

async fn owner(index: &Index, sandbox: &tg::sandbox::Id) -> Option<tg::scheduler::Id> {
	index.try_get_sandbox_scheduler(sandbox).await.unwrap()
}

fn put_process(
	process: &tg::process::Id,
	sandbox: &tg::sandbox::Id,
	scheduler: &tg::scheduler::Id,
) -> tangram_index::Write {
	let queue = tangram_index::scheduler::process::put::Arg {
		process: process.clone(),
		request: b"request".to_vec(),
		scheduler: scheduler.clone(),
	};
	let mut arg = super::process::queued_process_arg(process, sandbox);
	arg.queue = Some(queue);
	tangram_index::Write::PutProcess(Box::new(arg))
}

fn delete_process(
	process: &tg::process::Id,
	sandbox: &tg::sandbox::Id,
	scheduler: &tg::scheduler::Id,
	deleted_at: i64,
) -> tangram_index::Write {
	let arg = tangram_index::scheduler::process::delete::Arg {
		deleted_at,
		process: process.clone(),
		sandbox: sandbox.clone(),
		scheduler: scheduler.clone(),
	};
	tangram_index::Write::DeleteSchedulerProcess(Box::new(arg))
}

async fn processes(index: &Index, scheduler: &tg::scheduler::Id) -> Vec<tg::process::Id> {
	let processes = index.get_scheduler_processes(scheduler).await.unwrap();
	processes.into_iter().map(|process| process.id).collect()
}

async fn clean(index: &Index, max_process_touched_at: i64) {
	let arg = tangram_index::clean::Arg {
		batch_size: 100,
		max_object_touched_at: i64::MIN,
		max_process_touched_at,
		max_sandbox_touched_at: i64::MIN,
		now: i64::MIN,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::ZERO,
		usage: None,
	};
	index.clean(arg).await.unwrap();
}
