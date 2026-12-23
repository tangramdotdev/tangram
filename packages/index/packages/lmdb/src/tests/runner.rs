use {super::new_index, tangram_client::prelude::*};

#[tokio::test]
async fn a_runner_belongs_to_the_scheduler_that_it_first_connects_to() {
	let (_directory, index) = new_index();
	let first = tangram_index::runner::put::SchedulerArg {
		id: tg::runner::Id::new(),
		scheduler: tg::scheduler::Id::new(),
	};
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutRunnerScheduler(Box::new(
			first.clone(),
		))],
	};
	index.write(arg).await.unwrap().unwrap();

	let sync = index
		.try_get_runner_scheduler(&first.id)
		.await
		.unwrap()
		.unwrap()
		.sync;

	// A binding to another scheduler is rejected, and one with the same scheduler is accepted.
	let other = tangram_index::runner::put::SchedulerArg {
		scheduler: tg::scheduler::Id::new(),
		..first.clone()
	};
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutRunnerScheduler(Box::new(other))],
	};
	assert!(index.write(arg).await.unwrap().is_err());
	let arg = tangram_index::write::Arg {
		writes: vec![tangram_index::Write::PutRunnerScheduler(Box::new(
			first.clone(),
		))],
	};
	index.write(arg).await.unwrap().unwrap();
	let runner = index
		.try_get_runner_scheduler(&first.id)
		.await
		.unwrap()
		.unwrap();
	assert_eq!(runner.scheduler, Some(first.scheduler));
	assert_eq!(runner.sync, sync);
}

#[tokio::test]
async fn a_scheduler_lists_its_runners() {
	let (_directory, index) = new_index();
	let first = tg::scheduler::Id::new();
	let second = tg::scheduler::Id::new();
	let runner = tg::runner::Id::new();
	for _ in 0..2 {
		let arg = tangram_index::runner::put::SchedulerArg {
			id: runner.clone(),
			scheduler: first.clone(),
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutRunnerScheduler(Box::new(arg))],
		};
		index.write(arg).await.unwrap().unwrap();
	}
	assert_eq!(
		index.get_scheduler_runners(&first).await.unwrap(),
		vec![runner]
	);
	let runners = index.get_scheduler_runners(&second).await.unwrap();
	assert_eq!(runners.len(), 0);
}

#[tokio::test]
async fn runner_pushes_order_by_priority_and_sequence() {
	let (_directory, index) = new_index();
	let runner = tg::runner::Id::new();
	let other = tg::runner::Id::new();
	let location = tg::Location::Remote(tg::location::Remote {
		name: "default".to_owned(),
		region: None,
	});
	let make_push = |created_at: i64| tangram_index::runner::push::Push {
		principal: None,
		created_at,
		nonce: tg::Nonce::new(),
		location: location.clone(),
		objects: Vec::new(),
	};
	let entries = [
		(
			tangram_index::runner::push::Priority::ShortcutCommand,
			0,
			10,
		),
		(
			tangram_index::runner::push::Priority::ShortcutOutcome,
			1,
			20,
		),
		(
			tangram_index::runner::push::Priority::ScheduledOutcome,
			2,
			30,
		),
		(
			tangram_index::runner::push::Priority::ScheduledCommand,
			3,
			40,
		),
		(
			tangram_index::runner::push::Priority::ScheduledOutcome,
			4,
			50,
		),
	];
	for (priority, sequence, created_at) in entries {
		let arg = tangram_index::runner::push::put::Arg {
			priority,
			push: make_push(created_at),
			runner: runner.clone(),
			sequence,
		};
		index.put_runner_push(arg).await.unwrap();
	}
	let other_arg = tangram_index::runner::push::put::Arg {
		priority: tangram_index::runner::push::Priority::ScheduledCommand,
		push: make_push(5),
		runner: other.clone(),
		sequence: 0,
	};
	index.put_runner_push(other_arg).await.unwrap();

	let loaded = index.get_runner_pushes(&runner).await.unwrap();
	let order = loaded
		.iter()
		.map(|entry| (entry.priority, entry.sequence))
		.collect::<Vec<_>>();
	assert_eq!(
		order,
		vec![
			(tangram_index::runner::push::Priority::ScheduledCommand, 3),
			(tangram_index::runner::push::Priority::ScheduledOutcome, 2),
			(tangram_index::runner::push::Priority::ScheduledOutcome, 4),
			(tangram_index::runner::push::Priority::ShortcutOutcome, 1),
			(tangram_index::runner::push::Priority::ShortcutCommand, 0),
		]
	);

	// Deleting a push removes it from the runner's queue.
	let arg = tangram_index::runner::push::delete::Arg {
		priority: tangram_index::runner::push::Priority::ScheduledOutcome,
		runner: runner.clone(),
		sequence: 2,
	};
	index.delete_runner_push(arg).await.unwrap();
	let loaded = index.get_runner_pushes(&runner).await.unwrap();
	let order = loaded
		.iter()
		.map(|entry| (entry.priority, entry.sequence))
		.collect::<Vec<_>>();
	assert_eq!(
		order,
		vec![
			(tangram_index::runner::push::Priority::ScheduledCommand, 3),
			(tangram_index::runner::push::Priority::ScheduledOutcome, 4),
			(tangram_index::runner::push::Priority::ShortcutOutcome, 1),
			(tangram_index::runner::push::Priority::ShortcutCommand, 0),
		]
	);
}

#[tokio::test]
async fn clean_respects_oldest_pending_runner_push() {
	let (_directory, index) = new_index();
	let runner = tg::runner::Id::new();
	let arg = tangram_index::runner::push::put::Arg {
		priority: tangram_index::runner::push::Priority::ShortcutOutcome,
		push: tangram_index::runner::push::Push {
			principal: None,
			created_at: 100,
			nonce: tg::Nonce::new(),
			location: tg::Location::Remote(tg::location::Remote {
				name: "default".to_owned(),
				region: None,
			}),
			objects: Vec::new(),
		},
		runner: runner.clone(),
		sequence: 0,
	};
	index.put_runner_push(arg).await.unwrap();

	let clean_arg = tangram_index::clean::Arg {
		batch_size: 16,
		max_object_touched_at: 200,
		max_process_touched_at: 200,
		max_sandbox_touched_at: 200,
		now: 200,
		partition_end: 1,
		partition_start: 0,
		time_to_touch: std::time::Duration::from_secs(10),
		usage: None,
	};
	let output = index.clean(clean_arg.clone()).await.unwrap();
	assert_eq!(output.unfinished_cutoff, Some(89));

	let delete_arg = tangram_index::runner::push::delete::Arg {
		priority: tangram_index::runner::push::Priority::ShortcutOutcome,
		runner,
		sequence: 0,
	};
	index.delete_runner_push(delete_arg).await.unwrap();

	let output = index.clean(clean_arg).await.unwrap();
	assert_eq!(output.unfinished_cutoff, None);
}

#[tokio::test]
async fn detached_sandboxes_are_local_to_the_runner() {
	let (_directory, index) = new_index();
	let id = tg::runner::Id::new();
	let sandbox = tg::sandbox::Id::new();
	let entry = tangram_index::runner::DetachedSandbox {
		boot: 3,
		id: sandbox.clone(),
		state: vec![1, 2, 3],
	};
	for detached_sandboxes in [vec![entry], Vec::new()] {
		let runner = tangram_index::runner::Runner { detached_sandboxes };
		let arg = tangram_index::runner::put::Arg {
			id: id.clone(),
			runner: runner.clone(),
		};
		let arg = tangram_index::write::Arg {
			writes: vec![tangram_index::Write::PutRunner(Box::new(arg))],
		};
		index.write(arg).await.unwrap().unwrap();
		let saved = index.try_get_runner(&id).await.unwrap().unwrap();
		assert_eq!(
			saved.detached_sandboxes.len(),
			runner.detached_sandboxes.len()
		);
		if let Some(entry) = saved.detached_sandboxes.first() {
			assert_eq!(entry.id, sandbox);
			assert_eq!(entry.boot, 3);
			assert_eq!(entry.state, [1, 2, 3]);
		}
		assert!(index.try_get_runner_scheduler(&id).await.unwrap().is_none());
	}
}
