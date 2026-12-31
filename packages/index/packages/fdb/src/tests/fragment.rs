use {
	super::super::{Index, Kind},
	foundationdb as fdb,
	std::ops::ControlFlow,
	tangram_client::prelude::*,
	tangram_index::{Write, runner, scheduler},
};

#[tokio::test]
async fn recover_replace_and_delete_large_scheduler_requests() {
	let Some(mut options) = super::process::options() else {
		return;
	};
	options.fragment_size = 10_000;
	super::run(&options, async |index| {
		let scheduler = tg::scheduler::Id::new();
		let sandbox = tg::sandbox::Id::new();
		let process = tg::process::Id::new();
		let put = |request: &[u8]| {
			let boot = scheduler::sandbox::put::Arg {
				boot: 0,
				request: request.to_vec(),
				sandbox: sandbox.clone(),
				scheduler: scheduler.clone(),
			};
			let queue = scheduler::process::put::Arg {
				process: process.clone(),
				request: request.to_vec(),
				scheduler: scheduler.clone(),
			};
			let mut spawn = super::process::queued_process_arg(&process, &sandbox);
			spawn.queue = Some(queue);
			tangram_index::write::Arg {
				writes: vec![
					Write::PutSchedulerSandbox(Box::new(boot)),
					Write::PutProcess(Box::new(spawn)),
				],
			}
		};

		// Recover each request after replacing it with a shorter fragmented value, a single fragment, and an empty value.
		for size in [450_000, 100_001, 10_000, 0, 100_001] {
			let request = (0..251).cycle().take(size).collect::<Vec<_>>();
			index.write(put(&request)).await.unwrap().unwrap();
			let boots = index.get_scheduler_sandboxes(&scheduler).await.unwrap();
			assert_eq!(boots.len(), 1);
			assert_eq!(boots[0].id, sandbox);
			assert_eq!(boots[0].request, request);
			let spawns = index.get_scheduler_processes(&scheduler).await.unwrap();
			assert_eq!(spawns.len(), 1);
			assert_eq!(spawns[0].id, process);
			assert_eq!(spawns[0].request, request);
		}

		// Remove the queued requests and verify that a delayed put cannot restore their fragments.
		let boot = scheduler::sandbox::delete::Arg {
			boot: 0,
			sandbox: sandbox.clone(),
		};
		let spawn = scheduler::process::delete::Arg {
			deleted_at: 1,
			process: process.clone(),
			sandbox: sandbox.clone(),
			scheduler: scheduler.clone(),
		};
		let arg = tangram_index::write::Arg {
			writes: vec![
				Write::DeleteSchedulerSandbox(Box::new(boot)),
				Write::DeleteSchedulerProcess(Box::new(spawn)),
			],
		};
		index.write(arg).await.unwrap().unwrap();
		index.write(put(&vec![1; 100_001])).await.unwrap().unwrap();
		assert!(
			index
				.get_scheduler_sandboxes(&scheduler)
				.await
				.unwrap()
				.is_empty()
		);
		assert!(
			index
				.get_scheduler_processes(&scheduler)
				.await
				.unwrap()
				.is_empty()
		);
		assert_no_fragments(
			index,
			&[Kind::SchedulerSandboxData, Kind::SchedulerProcessData],
		)
		.await;
	})
	.await;
}

#[tokio::test]
async fn recover_large_runner_records_and_pushes() {
	let Some(mut options) = super::process::options() else {
		return;
	};
	options.fragment_size = 10_000;
	super::run(&options, async |index| {
		// Recover the detached sandbox and replace the runner's record.
		let id = tg::runner::Id::new();
		let detached = runner::DetachedSandbox {
			boot: 0,
			id: tg::sandbox::Id::new(),
			state: vec![3; 100_001],
		};
		for detached_sandboxes in [vec![detached.clone()], vec![]] {
			let runner = runner::Runner { detached_sandboxes };
			let put = runner::put::Arg {
				id: id.clone(),
				runner: runner.clone(),
			};
			let arg = tangram_index::write::Arg {
				writes: vec![Write::PutRunner(Box::new(put))],
			};
			index.write(arg).await.unwrap().unwrap();
			let stored = index.try_get_runner(&id).await.unwrap().unwrap();
			assert_eq!(
				stored.detached_sandboxes.len(),
				runner.detached_sandboxes.len()
			);
			if let Some(sandbox) = stored.detached_sandboxes.first() {
				assert_eq!(sandbox.state, detached.state);
			}
		}

		// Recover a fragmented push next to a small push in sequence order.
		let priority = runner::push::Priority::ScheduledCommand;
		let object = tg::node::Arg::with_node(super::directory(&[]).id);
		for (sequence, count, created_at) in [(2, 4_000, 1), (2, 1, 2), (1, 4_000, 3)] {
			let push = runner::push::Push {
				created_at,
				location: tg::Location::Local(tg::location::Local::default()),
				nonce: tg::Nonce::new(),
				objects: vec![object.clone(); count],
				principal: None,
			};
			let arg = runner::push::put::Arg {
				priority,
				push,
				runner: id.clone(),
				sequence,
			};
			index.put_runner_push(arg).await.unwrap();
		}
		let pushes = index.get_runner_pushes(&id).await.unwrap();
		assert_eq!(pushes.len(), 2);
		assert_eq!(pushes[0].sequence, 1);
		assert_eq!(pushes[0].push.objects.len(), 4_000);
		assert_eq!(pushes[1].sequence, 2);
		assert_eq!(pushes[1].push.objects.len(), 1);
		let arg = runner::push::delete::Arg {
			priority,
			runner: id.clone(),
			sequence: 1,
		};
		index.delete_runner_push(arg).await.unwrap();
		let pushes = index.get_runner_pushes(&id).await.unwrap();
		assert_eq!(pushes.len(), 1);
		assert_eq!(pushes[0].sequence, 2);
		let arg = runner::push::delete::Arg {
			priority,
			runner: id.clone(),
			sequence: 2,
		};
		index.delete_runner_push(arg).await.unwrap();
		assert_no_fragments(
			index,
			&[
				Kind::RunnerPushData,
				Kind::RunnerPushCreatedAt,
				Kind::RunnerPush,
			],
		)
		.await;
	})
	.await;
}

pub(super) async fn assert_no_fragments(index: &Index, kinds: &[Kind]) {
	crate::run(&index.database, async |txn| {
		for kind in kinds {
			let prefix = index.subspace.subspace(&(*kind,));
			let range = fdb::RangeOption {
				limit: Some(1),
				..fdb::RangeOption::from(&prefix)
			};
			let result = txn.get_range(&range, 1, false).await;
			let entries = crate::retry!(result);
			assert!(entries.is_empty());
		}
		Ok(ControlFlow::Break(()))
	})
	.await
	.unwrap();
}
