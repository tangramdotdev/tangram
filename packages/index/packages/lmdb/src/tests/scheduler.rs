use tangram_client::prelude::*;

#[tokio::test]
async fn registration() {
	let (_directory, index) = super::new_index();
	let id = tg::scheduler::Id::new();
	let scheduler = tangram_index::scheduler::Scheduler::new(id.clone());
	let arg = tangram_index::scheduler::put::Arg {
		scheduler: scheduler.clone(),
	};
	index.put_scheduler(arg).await.unwrap();
	let arg = tangram_index::scheduler::put::Arg {
		scheduler: scheduler.clone(),
	};
	index.put_scheduler(arg).await.unwrap();

	let arg = tangram_index::scheduler::get::Arg { id };
	let output = index.try_get_scheduler(arg).await.unwrap().unwrap();
	assert_eq!(output, scheduler);
	assert_eq!(index.get_schedulers().await.unwrap(), vec![scheduler]);
}

#[tokio::test]
async fn sandbox_keys_resolve_by_boot() {
	let (_directory, index) = super::new_index();
	let first = tg::scheduler::Id::new();
	let second = tg::scheduler::Id::new();
	let sandbox = tg::sandbox::Id::new();

	// A put records the request in the scheduler's queue and the scheduler as the sandbox's owner.
	write(&index, put(&sandbox, 0, &first)).await;
	assert_eq!(queue(&index, &first).await, vec![sandbox.clone()]);
	assert_eq!(owner(&index, &sandbox).await, Some(first.clone()));

	// A put of a later boot moves the sandbox to the second scheduler, and an older put after it does not apply.
	write(&index, put(&sandbox, 1, &second)).await;
	write(&index, put(&sandbox, 0, &first)).await;
	assert_eq!(queue(&index, &first).await, Vec::<tg::sandbox::Id>::new());
	assert_eq!(queue(&index, &second).await, vec![sandbox.clone()]);
	assert_eq!(owner(&index, &sandbox).await, Some(second.clone()));

	// An older delete does not apply, and a delete of the boot removes both keys.
	write(&index, delete(&sandbox, 0)).await;
	assert_eq!(owner(&index, &sandbox).await, Some(second.clone()));
	write(&index, delete(&sandbox, 1)).await;
	assert_eq!(queue(&index, &second).await, Vec::<tg::sandbox::Id>::new());
	assert_eq!(owner(&index, &sandbox).await, None);

	// A put of the boot after its delete does not apply, and a put of a later boot does.
	write(&index, put(&sandbox, 1, &second)).await;
	assert_eq!(queue(&index, &second).await, Vec::<tg::sandbox::Id>::new());
	write(&index, put(&sandbox, 2, &second)).await;
	assert_eq!(owner(&index, &sandbox).await, Some(second.clone()));

	// A delete that applies before its put wins.
	let other = tg::sandbox::Id::new();
	write(&index, delete(&other, 0)).await;
	write(&index, put(&other, 0, &first)).await;
	assert_eq!(queue(&index, &first).await, Vec::<tg::sandbox::Id>::new());
	assert_eq!(owner(&index, &other).await, None);
}

#[tokio::test]
async fn a_sandbox_delete_removes_its_scheduler_keys() {
	let (_directory, index) = super::new_index();
	let scheduler = tg::scheduler::Id::new();
	let sandbox = tg::sandbox::Id::new();
	write(&index, put(&sandbox, 0, &scheduler)).await;
	let arg = tangram_index::sandbox::delete::Arg {
		id: sandbox.clone(),
	};
	write(&index, tangram_index::Write::DeleteSandbox(Box::new(arg))).await;
	assert_eq!(
		queue(&index, &scheduler).await,
		Vec::<tg::sandbox::Id>::new()
	);
	assert_eq!(owner(&index, &sandbox).await, None);
}

#[tokio::test]
async fn process_keys_resolve_in_any_order() {
	let (_directory, index) = super::new_index();
	let scheduler = tg::scheduler::Id::new();
	let sandbox = tg::sandbox::Id::new();

	// A put records the spawn in the scheduler's queue, a delete removes it, and the put applied again does not bring it back.
	let process = tg::process::Id::new();
	write(&index, put_process(&process, &sandbox, &scheduler)).await;
	assert_eq!(processes(&index, &scheduler).await, vec![process.clone()]);
	write(&index, delete_process(&process, &sandbox, &scheduler, 1)).await;
	write(&index, put_process(&process, &sandbox, &scheduler)).await;
	assert_eq!(
		processes(&index, &scheduler).await,
		Vec::<tg::process::Id>::new()
	);

	// A delete that applies before its put wins, also when the put is applied again.
	let other = tg::process::Id::new();
	write(&index, delete_process(&other, &sandbox, &scheduler, 1)).await;
	write(&index, put_process(&other, &sandbox, &scheduler)).await;
	write(&index, put_process(&other, &sandbox, &scheduler)).await;
	assert_eq!(
		processes(&index, &scheduler).await,
		Vec::<tg::process::Id>::new()
	);
}

#[tokio::test]
async fn a_clean_removes_the_record_of_a_process_delete_by_its_age() {
	let (_directory, index) = super::new_index();
	let scheduler = tg::scheduler::Id::new();
	let sandbox = tg::sandbox::Id::new();
	let process = tg::process::Id::new();
	write(&index, delete_process(&process, &sandbox, &scheduler, 5)).await;

	// A clean before the delete's age keeps the record, so that a put does not apply.
	clean(&index, 4).await;
	write(&index, put_process(&process, &sandbox, &scheduler)).await;
	assert_eq!(
		processes(&index, &scheduler).await,
		Vec::<tg::process::Id>::new()
	);

	// A clean at the delete's age removes the record.
	clean(&index, 5).await;
	write(&index, put_process(&process, &sandbox, &scheduler)).await;
	assert_eq!(processes(&index, &scheduler).await, vec![process]);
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

async fn write(index: &crate::Index, write: tangram_index::Write) {
	let arg = tangram_index::write::Arg {
		writes: vec![write],
	};
	index.write(arg).await.unwrap().unwrap();
}

async fn queue(index: &crate::Index, scheduler: &tg::scheduler::Id) -> Vec<tg::sandbox::Id> {
	let sandboxes = index.get_scheduler_sandboxes(scheduler).await.unwrap();
	sandboxes.into_iter().map(|sandbox| sandbox.id).collect()
}

async fn owner(index: &crate::Index, sandbox: &tg::sandbox::Id) -> Option<tg::scheduler::Id> {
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

async fn processes(index: &crate::Index, scheduler: &tg::scheduler::Id) -> Vec<tg::process::Id> {
	let processes = index.get_scheduler_processes(scheduler).await.unwrap();
	processes.into_iter().map(|process| process.id).collect()
}

async fn clean(index: &crate::Index, max_process_touched_at: i64) {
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
