use {
	std::{
		cmp::{Ordering, Reverse},
		collections::{BTreeMap, BinaryHeap},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_index::runner::push::Priority,
	tangram_server_core::{
		Server, Session,
		sync::{Direction, Root, Roots, Submission},
	},
	tokio::sync::{mpsc, oneshot},
	tracing::Instrument as _,
};

#[cfg(test)]
mod tests;

#[derive(Clone)]
pub struct Queue {
	inner: Arc<Inner>,
}

struct Inner {
	concurrency: Option<usize>,
	state: Mutex<State>,
	tasks: tangram_futures::task::Set<()>,
}

struct State {
	active: usize,
	connections: BTreeMap<tg::Location, mpsc::Sender<Submission>>,
	next_sequence: u64,
	pending: BinaryHeap<Reverse<Pending>>,
	runner: Option<tg::runner::Id>,
	server: Option<Server>,
	shared: BinaryHeap<Reverse<Pending>>,
	stopped: bool,
}

struct Pending {
	kind: Kind,
	priority: Priority,
	sequence: u64,
}

enum Kind {
	AttachCommand(AttachCommand),
	Persisted(Persisted),
	ScheduledCommand(ScheduledCommand),
}

struct AttachCommand {
	done: oneshot::Sender<tg::Result<()>>,
	location: tg::Location,
	nonce: tg::process::Nonce,
	objects: Vec<tg::Referent<tg::object::Id>>,
	session: Session,
}

struct Persisted {
	done: Option<oneshot::Sender<tg::Result<()>>>,
	push: tangram_index::runner::push::Push,
	session: Option<Session>,
}

struct ScheduledCommand {
	header: oneshot::Sender<tg::Result<Vec<tg::Referent<tg::Id>>>>,
	location: tg::Location,
	objects: Vec<tg::Referent<tg::object::Id>>,
	session: Session,
}

impl Queue {
	#[must_use]
	pub fn new(concurrency: Option<usize>) -> Self {
		let state = State {
			active: 0,
			connections: BTreeMap::new(),
			next_sequence: 0,
			pending: BinaryHeap::new(),
			runner: None,
			server: None,
			shared: BinaryHeap::new(),
			stopped: false,
		};
		let inner = Inner {
			concurrency,
			state: Mutex::new(state),
			tasks: tangram_futures::task::Set::default(),
		};
		Self {
			inner: Arc::new(inner),
		}
	}

	/// Load persisted pushes from the index and start dispatching them.
	pub async fn start(&self, server: &Server, runner: tg::runner::Id) -> tg::Result<()> {
		let entries = server.index.get_runner_pushes(&runner).await?;
		let mut max_sequence = None::<u64>;
		{
			let mut state = self.inner.state.lock().unwrap();
			state.runner = Some(runner);
			state.server = Some(server.clone());
			for entry in entries {
				max_sequence =
					Some(max_sequence.map_or(entry.sequence, |max| max.max(entry.sequence)));
				let persisted = Persisted {
					done: None,
					push: entry.push,
					session: None,
				};
				let pending = Pending {
					kind: Kind::Persisted(persisted),
					priority: entry.priority,
					sequence: entry.sequence,
				};
				state.enqueue(pending);
			}
			state.next_sequence = max_sequence.map_or(0, |max| max.saturating_add(1));
		}
		self.dispatch();

		Ok(())
	}

	/// Stop dispatching and abort in-flight push workers without deleting their persisted index entries, so that they resume when the runner starts again.
	pub async fn stop(&self) {
		{
			let mut state = self.inner.state.lock().unwrap();
			state.stopped = true;
			state.pending.clear();
			state.shared.clear();
			state.connections.clear();
			state.runner = None;
			state.server = None;
		}
		self.inner.tasks.abort_all();
		let results = self.inner.tasks.wait().await;
		for result in results {
			if let Err(error) = result
				&& !error.is_cancelled()
			{
				tracing::error!(?error, "a runner push task panicked");
			}
		}
	}

	pub fn abort(&self) {
		{
			let mut state = self.inner.state.lock().unwrap();
			state.stopped = true;
			state.pending.clear();
			state.shared.clear();
			state.connections.clear();
			state.runner = None;
			state.server = None;
		}
		self.inner.tasks.abort_all();
	}

	/// Persist and enqueue a process push (command or outcome) at the given priority, returning a receiver that resolves when the push completes.
	pub async fn enqueue_process_push(
		&self,
		session: &Session,
		priority: Priority,
		join: tg::sync::Join,
		location: tg::Location,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> tg::Result<oneshot::Receiver<tg::Result<()>>> {
		let (done_sender, done_receiver) = oneshot::channel();
		let (runner, sequence, server) = {
			let mut state = self.inner.state.lock().unwrap();
			let runner = state
				.runner
				.clone()
				.ok_or_else(|| tg::error!("the runner push queue has not been started"))?;
			let server = state
				.server
				.clone()
				.ok_or_else(|| tg::error!("the runner push queue has not been started"))?;
			let sequence = state.next_sequence;
			state.next_sequence = state.next_sequence.saturating_add(1);
			(runner, sequence, server)
		};
		let join = if let Some(id) = Self::destination_runner(session, &location) {
			tg::sync::Join::Runner(id)
		} else {
			join
		};
		let principal =
			matches!(join, tg::sync::Join::Runner(_)).then(|| session.context.principal.clone());
		let push = tangram_index::runner::push::Push {
			created_at: server.clock.unix_timestamp(),
			join,
			location,
			objects,
			principal,
		};
		let arg = tangram_index::runner::push::put::Arg {
			priority,
			push: push.clone(),
			runner,
			sequence,
		};
		server.index.put_runner_push(arg).await?;

		let mut session = session.clone();
		session.context.stopper = None;
		let persisted = Persisted {
			done: Some(done_sender),
			push,
			session: Some(session),
		};
		let pending = Pending {
			kind: Kind::Persisted(persisted),
			priority,
			sequence,
		};
		{
			let mut state = self.inner.state.lock().unwrap();
			if state.stopped {
				return Ok(done_receiver);
			}
			state.enqueue(pending);
		}
		self.dispatch();

		Ok(done_receiver)
	}

	/// Enqueue a scheduled command push at highest priority, returning the destination nodes with their tokens for the sync once the push opens and persists to the index.
	pub async fn push_scheduled_command(
		&self,
		session: &Session,
		location: tg::Location,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> tg::Result<Vec<tg::Referent<tg::Id>>> {
		if let Some(runner) = Self::destination_runner(session, &location) {
			self.enqueue_process_push(
				session,
				Priority::ScheduledCommand,
				tg::sync::Join::Runner(runner),
				location,
				objects,
			)
			.await?;
			return Ok(Vec::new());
		}
		let (header_sender, header_receiver) = oneshot::channel();
		let mut session = session.clone();
		session.context.stopper = None;
		{
			let mut state = self.inner.state.lock().unwrap();
			if state.stopped {
				return Err(tg::error!("the runner is stopping"));
			}
			let sequence = state.next_sequence;
			state.next_sequence = state.next_sequence.saturating_add(1);
			let command = ScheduledCommand {
				header: header_sender,
				location,
				objects,
				session,
			};
			let pending = Pending {
				kind: Kind::ScheduledCommand(command),
				priority: Priority::ScheduledCommand,
				sequence,
			};
			state.enqueue(pending);
		}
		self.dispatch();
		let nodes = header_receiver
			.await
			.map_err(|_| tg::error!("the scheduled command push was cancelled"))??;

		Ok(nodes)
	}

	/// Enqueue an attach command push at highest priority, returning a receiver that resolves when the push completes.
	pub fn push_attach_command(
		&self,
		session: &Session,
		location: tg::Location,
		nonce: tg::process::Nonce,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> oneshot::Receiver<tg::Result<()>> {
		let (done_sender, done_receiver) = oneshot::channel();
		let mut session = session.clone();
		session.context.stopper = None;
		{
			let mut state = self.inner.state.lock().unwrap();
			if state.stopped {
				done_sender
					.send(Err(tg::error!("the runner is stopping")))
					.ok();
				return done_receiver;
			}
			let sequence = state.next_sequence;
			state.next_sequence = state.next_sequence.saturating_add(1);
			let command = AttachCommand {
				done: done_sender,
				location,
				nonce,
				objects,
				session,
			};
			let pending = Pending {
				kind: Kind::AttachCommand(command),
				priority: Priority::ScheduledCommand,
				sequence,
			};
			state.enqueue(pending);
		}
		self.dispatch();

		done_receiver
	}

	fn dispatch(&self) {
		let mut state = self.inner.state.lock().unwrap();
		if state.stopped {
			return;
		}
		let Some(server) = state.server.clone() else {
			return;
		};
		let Some(runner) = state.runner.clone() else {
			return;
		};
		// The shared sync bounds node transfers. Only separate pushes occupy a worker.
		while let Some((item, shared)) = state.next(self.inner.concurrency) {
			if !shared {
				state.active += 1;
			}
			let queue = self.clone();
			let server = server.clone();
			let runner = runner.clone();
			let mut task = self.inner.tasks.spawn(move |_| {
				async move {
					let _guard = std::mem::DropGuard::new((), {
						let queue = queue.clone();
						move |()| {
							if !shared {
								queue.finish_worker();
							}
						}
					});
					queue.run_item(&server, &runner, item).await;
				}
				.in_current_span()
			});
			task.detach();
		}
	}

	fn finish_worker(&self) {
		{
			let mut state = self.inner.state.lock().unwrap();
			state.active = state.active.saturating_sub(1);
		}
		self.dispatch();
	}

	fn is_stopped(&self) -> bool {
		self.inner.state.lock().unwrap().stopped
	}

	fn resumed_session(server: &Server, runner: &tg::runner::Id) -> Session {
		let principal = if server.config.runner.id.is_some() {
			tg::Principal::Runner(runner.clone())
		} else {
			tg::Principal::Root
		};
		let context = tangram_server_core::context::Context {
			principal,
			token: server.config.runner.token.clone(),
			..tangram_server_core::context::Context::root()
		};
		server.session(&context)
	}

	async fn run_item(&self, server: &Server, runner: &tg::runner::Id, item: Pending) {
		let Pending {
			kind,
			priority,
			sequence,
		} = item;
		match kind {
			Kind::AttachCommand(command) => {
				self.run_attach_command(server, runner, priority, sequence, command)
					.await;
			},
			Kind::Persisted(persisted) => {
				self.run_persisted(server, runner, priority, sequence, persisted)
					.await;
			},
			Kind::ScheduledCommand(command) => {
				self.run_scheduled_command(server, runner, priority, sequence, command)
					.await;
			},
		}
	}

	async fn run_persisted(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
		priority: Priority,
		sequence: u64,
		persisted: Persisted,
	) {
		let Persisted {
			done,
			push,
			session,
		} = persisted;
		let session = session.unwrap_or_else(|| Self::resumed_session(server, runner));
		let location = push.location.clone();
		let result = if let tg::sync::Join::Runner(id) = &push.join {
			if id != runner {
				return;
			}
			self.submit(server, runner, priority, &push).await
		} else {
			Self::execute_persisted_push(&session, &push).await
		};
		if let Err(error) = &result {
			if server.shutdown.borrow().is_some() || self.is_stopped() {
				return;
			}
			tracing::error!(error = %error.trace(), ?priority, sequence, "failed to push runner objects");
			if matches!(push.join, tg::sync::Join::Runner(_)) {
				if let Some(done) = done {
					done.send(result).ok();
				}
				return;
			}
		}
		if let tg::Location::Remote(remote) = &location
			&& matches!(push.join, tg::sync::Join::Sync(_))
		{
			server
				.components
				.remote
				.invalidate_remote_cache(&session, &remote.name)
				.await;
		}
		let delete_arg = tangram_index::runner::push::delete::Arg {
			priority,
			runner: runner.clone(),
			sequence,
		};
		if let Err(error) = server.index.delete_runner_push(delete_arg).await {
			tracing::error!(error = %error.trace(), ?priority, sequence, "failed to delete the runner push");
		}
		if let Some(done) = done {
			done.send(result).ok();
		}
	}

	fn destination_runner(session: &Session, location: &tg::Location) -> Option<tg::runner::Id> {
		let config = &session.server.config.runner;
		if !session.context.principal.is_process() {
			return None;
		}
		match location {
			tg::Location::Remote(remote) if config.remote.as_ref() == Some(&remote.name) => {
				config.id.clone()
			},
			_ => None,
		}
	}

	fn submissions(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
		location: &tg::Location,
	) -> tg::Result<mpsc::Sender<Submission>> {
		let mut state = self.inner.state.lock().unwrap();
		if state.stopped {
			return Err(tg::error!("the runner is stopping"));
		}
		if let Some(sender) = state.connections.get(location)
			&& !sender.is_closed()
		{
			return Ok(sender.clone());
		}
		let (sender, submissions) = mpsc::channel(server.config.sync.push_channel_capacity.max(1));
		state.connections.insert(location.clone(), sender.clone());
		let session = Self::resumed_session(server, runner);
		let roots = Roots {
			direction: Direction::Push(runner.clone()),
			location: location.clone(),
			submissions,
		};
		let mut task = self.inner.tasks.spawn(move |_| async move {
			if let Err(error) = session
				.server
				.components
				.push
				.push_or_pull_roots(&session, roots)
				.await
			{
				tangram_server_core::checkpoint!(session.server, "push.attempt.failed").await;
				tracing::warn!(error = %error.trace(), "the runner sync disconnected");
			}
		});
		task.detach();
		Ok(sender)
	}

	async fn submit(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
		priority: Priority,
		push: &tangram_index::runner::push::Push,
	) -> tg::Result<()> {
		let Some(principal @ tg::Principal::Process(process)) = &push.principal else {
			return Err(tg::error!("missing the process principal"));
		};
		let kind = match priority {
			Priority::ScheduledCommand => tg::sync::PushKind::ScheduledCommand,
			Priority::ScheduledOutcome => tg::sync::PushKind::ScheduledOutcome,
			Priority::ShortcutCommand => tg::sync::PushKind::ShortcutCommand,
			Priority::ShortcutOutcome => tg::sync::PushKind::ShortcutOutcome,
		};
		let sync = tg::sync::Id::with_runner(runner);
		match priority {
			Priority::ScheduledCommand | Priority::ShortcutCommand => {
				tangram_server_core::checkpoint!(server, "runner.process.command.sync.started", sync = %sync).await;
			},
			Priority::ScheduledOutcome | Priority::ShortcutOutcome => {
				tangram_server_core::checkpoint!(server, "runner.process.outcome.sync.started", process = %process, sync = %sync).await;
			},
		}
		Self::submit_roots(&push.objects, principal, kind, || {
			self.submissions(server, runner, &push.location)
		})
		.await?;
		match priority {
			Priority::ScheduledCommand => {
				tangram_server_core::checkpoint!(server, "process.spawn.command.push.finished")
					.await;
			},
			Priority::ShortcutCommand => {
				tangram_server_core::checkpoint!(server, "runner.process.command.sync.finished")
					.await;
			},
			Priority::ScheduledOutcome | Priority::ShortcutOutcome => {
				tangram_server_core::checkpoint!(server, "runner.process.outcome.sync.finished", process = %process).await;
			},
		}
		Ok(())
	}

	// Retry each root independently, including when a disconnect drops the completion sender.
	async fn submit_roots(
		objects: &[tg::Referent<tg::object::Id>],
		principal: &tg::Principal,
		kind: tg::sync::PushKind,
		submissions: impl Fn() -> tg::Result<mpsc::Sender<Submission>>,
	) -> tg::Result<()> {
		let retry = tangram_futures::retry::Options::default();
		let futures = objects.iter().map(|node| async {
			let mut attempt = 0;
			loop {
				let sender = submissions()?;
				let root = Root {
					availability: tg::object::Availability { subtree: true },
					kind: Some(kind),
					node: node.clone(),
					principal: principal.clone(),
					priority: tg::sync::Priority::Normal,
					public: false,
				};
				let (completion, result) = oneshot::channel();
				let submission = Submission { completion, root };
				if sender.send(submission).await.is_ok() {
					match result.await {
						Ok(Ok(())) => return Ok::<_, tg::Error>(()),
						Ok(Err(error)) => tracing::warn!(error = %error.trace(), object = %node.node,"failed to push the runner object"),
						Err(_) => {},
					}
				}
				let delay = tangram_futures::retry::delay_for_attempt(attempt,&retry);
				attempt += 1;
				tokio::time::sleep(delay).await;
			}
		});
		futures::future::try_join_all(futures).await?;
		Ok(())
	}

	async fn execute_persisted_push(
		session: &Session,
		push: &tangram_index::runner::push::Push,
	) -> tg::Result<()> {
		match &push.join {
			tg::sync::Join::Process(tg::sync::join::Process {
				id,
				kind: tg::sync::join::Kind::Command,
			}) => {
				let sync = tg::sync::Id::with_process(id, tg::sync::join::Kind::Command);
				tangram_server_core::checkpoint!(
					session.server,
					"runner.process.command.sync.started",
					sync = %sync
				)
				.await;
			},
			tg::sync::Join::Process(tg::sync::join::Process {
				id,
				kind: tg::sync::join::Kind::Outcome,
			}) => {
				let sync = tg::sync::Id::with_process(id, tg::sync::join::Kind::Outcome);
				tangram_server_core::checkpoint!(
					session.server,
					"runner.process.outcome.sync.started",
					process = %id,
					sync = %sync
				)
				.await;
			},
			tg::sync::Join::Runner(_) | tg::sync::Join::Attach(_) | tg::sync::Join::Sync(_) => {},
		}
		if !push.objects.is_empty() {
			let nodes = push
				.objects
				.iter()
				.cloned()
				.map(|object| object.map(Into::into))
				.collect();
			let (join, sync) = match &push.join {
				tg::sync::Join::Sync(sync) => (None, Some(sync.clone())),
				join => (Some(join.clone()), None),
			};
			let arg = tangram_server_core::process::PushProcessObjectsArg {
				eager: false,
				join,
				location: push.location.clone(),
				nodes,
				sync,
			};
			let output = session
				.server
				.components
				.process
				.push_process_objects(session, arg)
				.await?;
			output
				.task
				.wait()
				.await
				.map_err(|error| tg::error!(!error, "the runner push task panicked"))??;
		}
		match &push.join {
			tg::sync::Join::Process(tg::sync::join::Process {
				kind: tg::sync::join::Kind::Command,
				..
			}) => {
				tangram_server_core::checkpoint!(
					session.server,
					"runner.process.command.sync.finished"
				)
				.await;
			},
			tg::sync::Join::Process(tg::sync::join::Process {
				id,
				kind: tg::sync::join::Kind::Outcome,
			}) => {
				tangram_server_core::checkpoint!(
					session.server,
					"runner.process.outcome.sync.finished",
					process = %id
				)
				.await;
			},
			tg::sync::Join::Runner(_) | tg::sync::Join::Attach(_) | tg::sync::Join::Sync(_) => {},
		}

		Ok(())
	}

	async fn run_scheduled_command(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
		priority: Priority,
		sequence: u64,
		command: ScheduledCommand,
	) {
		let ScheduledCommand {
			header,
			location,
			objects,
			session,
		} = command;
		if header.is_closed() {
			return;
		}
		let nodes = objects
			.iter()
			.cloned()
			.map(|object| object.map(Into::into))
			.collect();
		let arg = tangram_server_core::process::PushProcessObjectsArg {
			eager: false,
			join: None,
			location: location.clone(),
			nodes,
			sync: None,
		};
		let output = match server
			.components
			.process
			.push_process_objects(&session, arg)
			.await
		{
			Ok(output) => output,
			Err(error) => {
				header.send(Err(error)).ok();
				return;
			},
		};

		// Persist the sync with local-keyed tokens so that a restart resumes into the same sync.
		let mut persisted_sync = output.sync.clone();
		persisted_sync.options.tokens = persisted_sync.options.tokens.for_location(&location);
		let push = tangram_index::runner::push::Push {
			principal: None,
			created_at: server.clock.unix_timestamp(),
			join: tg::sync::Join::Sync(persisted_sync),
			location: location.clone(),
			objects,
		};
		let put_arg = tangram_index::runner::push::put::Arg {
			priority,
			push,
			runner: runner.clone(),
			sequence,
		};
		if let Err(error) = server.index.put_runner_push(put_arg).await {
			output.task.abort();
			header.send(Err(error)).ok();
			return;
		}

		// Deliver the destination node tokens to the caller before completing the transfer.
		if header.send(Ok(output.nodes)).is_err() {
			output.task.abort();
			let delete_arg = tangram_index::runner::push::delete::Arg {
				priority,
				runner: runner.clone(),
				sequence,
			};
			server.index.delete_runner_push(delete_arg).await.ok();
			return;
		}

		let result = output
			.task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the command push task panicked"))
			.and_then(|result| result);
		match result {
			Ok(()) => {
				tangram_server_core::checkpoint!(server, "process.spawn.command.push.finished")
					.await;
			},
			Err(error) => {
				if server.shutdown.borrow().is_some() || self.is_stopped() {
					return;
				}
				tracing::error!(error = %error.trace(), "failed to push the process command");
			},
		}
		if let tg::Location::Remote(remote) = &location {
			server
				.components
				.remote
				.invalidate_remote_cache(&session, &remote.name)
				.await;
		}
		let delete_arg = tangram_index::runner::push::delete::Arg {
			priority,
			runner: runner.clone(),
			sequence,
		};
		if let Err(error) = server.index.delete_runner_push(delete_arg).await {
			tracing::error!(error = %error.trace(), ?priority, sequence, "failed to delete the runner push");
		}
	}

	async fn run_attach_command(
		&self,
		server: &Server,
		runner: &tg::runner::Id,
		priority: Priority,
		sequence: u64,
		command: AttachCommand,
	) {
		let AttachCommand {
			done,
			location,
			nonce,
			objects,
			session,
		} = command;
		tangram_server_core::checkpoint!(server, "process.attach.command.push.started").await;
		let nodes = objects
			.iter()
			.cloned()
			.map(|object| object.map(Into::into))
			.collect();
		let arg = tangram_server_core::process::PushProcessObjectsArg {
			eager: false,
			join: Some(tg::sync::Join::Attach(nonce)),
			location: location.clone(),
			nodes,
			sync: None,
		};
		let output = match server
			.components
			.process
			.push_process_objects(&session, arg)
			.await
		{
			Ok(output) => output,
			Err(error) => {
				tracing::error!(error = %error.trace(), "failed to push the process command");
				done.send(Err(error)).ok();
				return;
			},
		};

		// Persist the sync with local-keyed tokens so that a restart resumes into the same sync.
		let mut persisted_sync = output.sync.clone();
		persisted_sync.options.tokens = persisted_sync.options.tokens.for_location(&location);
		let push = tangram_index::runner::push::Push {
			principal: None,
			created_at: server.clock.unix_timestamp(),
			join: tg::sync::Join::Sync(persisted_sync),
			location: location.clone(),
			objects,
		};
		let put_arg = tangram_index::runner::push::put::Arg {
			priority,
			push,
			runner: runner.clone(),
			sequence,
		};
		if let Err(error) = server.index.put_runner_push(put_arg).await {
			output.task.abort();
			tracing::error!(error = %error.trace(), "failed to persist the attach command push");
			done.send(Err(error)).ok();
			return;
		}

		let result = output
			.task
			.wait()
			.await
			.map_err(|error| tg::error!(!error, "the command push task panicked"))
			.and_then(|result| result);
		match &result {
			Ok(()) => {
				tangram_server_core::checkpoint!(server, "process.attach.command.push.finished")
					.await;
			},
			Err(error) => {
				if server.shutdown.borrow().is_some() || self.is_stopped() {
					return;
				}
				tracing::error!(error = %error.trace(), "failed to push the process command");
			},
		}
		if let tg::Location::Remote(remote) = &location {
			server
				.components
				.remote
				.invalidate_remote_cache(&session, &remote.name)
				.await;
		}
		let delete_arg = tangram_index::runner::push::delete::Arg {
			priority,
			runner: runner.clone(),
			sequence,
		};
		if let Err(error) = server.index.delete_runner_push(delete_arg).await {
			tracing::error!(error = %error.trace(), ?priority, sequence, "failed to delete the runner push");
		}
		done.send(result).ok();
	}
}

impl State {
	fn enqueue(&mut self, item: Pending) {
		if matches!(&item.kind,Kind::Persisted(entry) if matches!(entry.push.join,tg::sync::Join::Runner(_)))
		{
			self.shared.push(Reverse(item));
		} else {
			self.pending.push(Reverse(item));
		}
	}

	// A saturated worker pool must not block submissions to an open sync.
	fn next(&mut self, concurrency: Option<usize>) -> Option<(Pending, bool)> {
		if concurrency.is_none_or(|limit| self.active < limit)
			&& self.pending.peek() > self.shared.peek()
		{
			self.pending.pop().map(|Reverse(item)| (item, false))
		} else {
			self.shared.pop().map(|Reverse(item)| (item, true))
		}
	}
}

impl Eq for Pending {}

impl Ord for Pending {
	fn cmp(&self, other: &Self) -> Ordering {
		self.priority
			.cmp(&other.priority)
			.then_with(|| self.sequence.cmp(&other.sequence))
	}
}

impl PartialEq for Pending {
	fn eq(&self, other: &Self) -> bool {
		self.priority == other.priority && self.sequence == other.sequence
	}
}

impl PartialOrd for Pending {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}
