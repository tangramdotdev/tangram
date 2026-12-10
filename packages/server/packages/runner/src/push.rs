use {
	std::{
		cmp::{Ordering, Reverse},
		collections::{BTreeMap, BinaryHeap},
		sync::{Arc, Mutex},
	},
	tangram_client::prelude::*,
	tangram_index::runner::push::Priority,
	tangram_server_core::{Server, Session},
	tokio::sync::oneshot,
	tracing::Instrument as _,
};

mod connection;
#[cfg(test)]
mod tests;

#[derive(Clone)]
pub struct Queue {
	inner: Arc<Inner>,
}

struct Inner {
	state: Mutex<State>,
	tasks: tangram_futures::task::Set<()>,
}

struct State {
	connections: BTreeMap<tg::Location, Arc<self::connection::Connection>>,
	next_sequence: u64,
	pending: BinaryHeap<Reverse<Pending>>,
	runner: Option<tg::runner::Id>,
	server: Option<Server>,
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

impl Queue {
	#[must_use]
	pub fn new() -> Self {
		let state = State {
			connections: BTreeMap::new(),
			next_sequence: 0,
			pending: BinaryHeap::new(),
			runner: None,
			server: None,
			stopped: false,
		};
		let inner = Inner {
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
		let mut runner_entries = Vec::new();
		{
			let mut state = self.inner.state.lock().unwrap();
			state.runner = Some(runner);
			state.server = Some(server.clone());
			for entry in entries {
				max_sequence =
					Some(max_sequence.map_or(entry.sequence, |max| max.max(entry.sequence)));
				if matches!(entry.push.join, tg::sync::Join::Runner(_)) {
					runner_entries.push(self::connection::Entry {
						done: None,
						priority: entry.priority,
						push: entry.push,
						sequence: entry.sequence,
						session: None,
						started: false,
					});
				} else {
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
					state.pending.push(Reverse(pending));
				}
			}
			state.next_sequence = max_sequence.map_or(0, |max| max.saturating_add(1));
		}
		for entry in runner_entries {
			self.enqueue_runner_entry(entry);
		}
		self.dispatch();

		Ok(())
	}

	/// Stop dispatching and abort in-flight push workers without deleting their persisted index entries, so that they resume when the runner starts again.
	pub async fn stop(&self) {
		{
			let mut state = self.inner.state.lock().unwrap();
			state.stopped = true;
			for connection in state.connections.values() {
				connection.stop();
			}
			state.connections.clear();
			state.pending.clear();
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
			for connection in state.connections.values() {
				connection.stop();
			}
			state.connections.clear();
			state.pending.clear();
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
		process: Option<tg::process::Id>,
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
		let is_runner_join = matches!(join, tg::sync::Join::Runner(_));
		let push = tangram_index::runner::push::Push {
			created_at: server.clock.unix_timestamp(),
			join,
			location,
			objects,
			principal: Some(session.context.principal.clone()),
			process,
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
		if is_runner_join {
			let entry = self::connection::Entry {
				done: Some(done_sender),
				priority,
				push,
				sequence,
				session: Some(session),
				started: false,
			};
			self.enqueue_runner_entry(entry);
			return Ok(done_receiver);
		}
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
			state.pending.push(Reverse(pending));
		}
		self.dispatch();

		Ok(done_receiver)
	}

	/// Persist and enqueue a scheduled command push onto the single runner sync at highest priority.
	pub async fn enqueue_scheduled_command(
		&self,
		session: &Session,
		location: tg::Location,
		objects: Vec<tg::Referent<tg::object::Id>>,
	) -> tg::Result<()> {
		let runner = self
			.inner
			.state
			.lock()
			.unwrap()
			.runner
			.clone()
			.ok_or_else(|| tg::error!("the runner push queue has not been started"))?;
		let join = tg::sync::Join::Runner(runner);
		let _receiver = self
			.enqueue_process_push(
				session,
				Priority::ScheduledCommand,
				join,
				location,
				objects,
				None,
			)
			.await?;

		Ok(())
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
			state.pending.push(Reverse(pending));
		}
		self.dispatch();

		done_receiver
	}

	fn enqueue_runner_entry(&self, entry: self::connection::Entry) {
		let connection = {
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
			let location = entry.push.location.clone();
			if let Some(connection) = state.connections.get(&location) {
				connection.clone()
			} else {
				let connection =
					self::connection::Connection::new(server, runner, location.clone());
				state.connections.insert(location, connection.clone());
				let runner_connection = connection.clone();
				let mut task = self.inner.tasks.spawn(move |_| {
					async move {
						runner_connection.run().await;
					}
					.in_current_span()
				});
				task.detach();
				connection
			}
		};
		connection.enqueue(entry);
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
		while let Some(Reverse(item)) = state.pending.pop() {
			let queue = self.clone();
			let server = server.clone();
			let runner = runner.clone();
			let mut task = self.inner.tasks.spawn(move |_| {
				async move {
					queue.run_item(&server, &runner, item).await;
				}
				.in_current_span()
			});
			task.detach();
		}
	}

	fn is_stopped(&self) -> bool {
		self.inner.state.lock().unwrap().stopped
	}

	pub(super) fn resumed_session(server: &Server, runner: &tg::runner::Id) -> Session {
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
		let result = Self::execute_persisted_push(&session, &push).await;
		if let Err(error) = &result {
			if server.shutdown.borrow().is_some() || self.is_stopped() {
				return;
			}
			tracing::error!(error = %error.trace(), ?priority, sequence, "failed to push runner objects");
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

	async fn execute_persisted_push(
		session: &Session,
		push: &tangram_index::runner::push::Push,
	) -> tg::Result<()> {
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

		Ok(())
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
			created_at: server.clock.unix_timestamp(),
			join: tg::sync::Join::Sync(persisted_sync),
			location: location.clone(),
			objects,
			principal: Some(session.context.principal.clone()),
			process: None,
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
