use {
	crate::prelude::*,
	futures::{
		Stream, StreamExt as _, TryStreamExt as _, future,
		stream::{self, BoxStream},
	},
	std::{
		collections::BTreeMap,
		future::Future,
		os::unix::process::ExitStatusExt as _,
		path::{Path, PathBuf},
		sync::{Arc, Mutex, RwLock},
		time::Duration,
	},
	tangram_futures::stream::TryExt as _,
	tangram_http::{request::builder::Ext as _, response::Ext as _},
	tangram_util::serde::{is_default, is_false},
};

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Arg {
	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Option::is_none")]
	pub cache_location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub cached: Option<bool>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub checksum: Option<tg::Checksum>,

	#[tangram_serialize(id = 3)]
	pub command: tg::Either<CommandArg, tg::node::Arg<tg::command::Id>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub debug: Option<tg::process::Debug>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::location::Arg>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 16, skip_serializing_if = "is_default")]
	pub name: tg::Name,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub parent: Option<tg::process::Id>,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "is_false")]
	pub public: bool,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 8, skip_serializing_if = "is_false")]
	pub retry: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 9, skip_serializing_if = "Option::is_none")]
	pub sandbox: Option<tg::Either<tg::sandbox::create::Arg, tg::sandbox::Id>>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 10, skip_serializing_if = "Option::is_none")]
	pub scheduler: Option<tg::scheduler::Id>,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 11, skip_serializing_if = "is_default")]
	pub stderr: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 12, skip_serializing_if = "is_default")]
	pub stdin: tg::process::Stdio,

	#[deser(default, skip_serializing_if = is_default)]
	#[serde(default, skip_serializing_if = "is_default")]
	#[tangram_serialize(default, id = 13, skip_serializing_if = "is_default")]
	pub stdout: tg::process::Stdio,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 14, skip_serializing_if = "Option::is_none")]
	pub tty: Option<tg::Either<bool, tg::process::Tty>>,

	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 15, skip_serializing_if = "is_false")]
	pub wait: bool,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
#[deser(deny_unknown_fields)]
#[serde(deny_unknown_fields)]
pub struct CommandArg {
	/// Paths for the objects referenced by this command, excluding each target.
	#[deser(default, skip_serializing_if = BTreeMap::is_empty)]
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 7, skip_serializing_if = "BTreeMap::is_empty")]
	pub ancestors: BTreeMap<tg::object::Id, Vec<tg::Id>>,

	#[deser(default, skip_serializing_if = Vec::is_empty)]
	#[serde(default, skip_serializing_if = "Vec::is_empty")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "Vec::is_empty")]
	pub args: Vec<tg::command::data::Value>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub cwd: Option<PathBuf>,

	#[deser(default, skip_serializing_if = BTreeMap::is_empty)]
	#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "BTreeMap::is_empty")]
	pub env: BTreeMap<String, tg::command::data::Value>,

	#[tangram_serialize(id = 3)]
	pub executable: tg::command::data::Executable,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 4, skip_serializing_if = "Option::is_none")]
	pub host: Option<String>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub stdin: Option<tg::blob::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub user: Option<String>,
}

#[derive(
	Clone,
	Debug,
	deser::Deserialize,
	deser::Serialize,
	serde::Deserialize,
	serde::Serialize,
	tangram_serialize::Deserialize,
	tangram_serialize::Serialize,
)]
pub struct Output {
	#[deser(default, skip_serializing_if = is_false)]
	#[serde(default, skip_serializing_if = "is_false")]
	#[tangram_serialize(default, id = 0, skip_serializing_if = "is_false")]
	pub cached: bool,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 6, skip_serializing_if = "Option::is_none")]
	pub command: Option<tg::command::Id>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 1, skip_serializing_if = "Option::is_none")]
	pub lease: Option<tg::process::Lease>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 2, skip_serializing_if = "Option::is_none")]
	pub location: Option<tg::Location>,

	#[deser(default, skip_serializing_if = Option::is_none)]
	#[serde(default, skip_serializing_if = "Option::is_none")]
	#[tangram_serialize(default, id = 5, skip_serializing_if = "Option::is_none")]
	pub outcome: Option<tg::process::outcome::Data>,

	#[tangram_serialize(id = 3)]
	pub process: tg::Either<u32, tg::process::Id>,
}

pub(super) struct PrepareUnsandboxedCommandOutput {
	pub args: Vec<String>,
	pub cwd: Option<PathBuf>,
	pub env: BTreeMap<String, String>,
	pub executable: PathBuf,
	pub output_path: PathBuf,
	pub temp: tangram_util::fs::Temp,
}

#[derive(Clone, Debug, Default)]
pub struct Options {
	pub mode: tg::process::attach::Mode,
}

pub fn command_objects(
	command: &tg::Either<CommandArg, tg::node::Arg<tg::command::Id>>,
) -> tg::Result<Vec<tg::node::Arg<tg::object::Id>>> {
	let objects = match command {
		tg::Either::Left(command) => {
			let builder = tg::command::Builder::try_with_spawn_arg(command.clone())?;
			builder
				.object_paths()
				.into_iter()
				.map(|(id, path)| tg::node::Arg::new(id, path))
				.collect()
		},
		tg::Either::Right(command) => vec![command.clone().map(Into::into)],
	};
	Ok(objects)
}

pub async fn spawn(arg: tg::process::Arg, options: Options) -> tg::Result<tg::Process> {
	let instance = tg::instance()?;
	spawn_with_instance(instance, arg, options).await
}

pub async fn spawn_with_instance<I>(
	instance: &I,
	arg: tg::process::Arg,
	options: Options,
) -> tg::Result<tg::Process>
where
	I: tg::Instance,
{
	tg::Process::<tg::Value>::spawn_with_instance(instance, arg, options).await
}

pub(crate) async fn spawn_arg_with_instance<I>(
	instance: &I,
	arg: tg::process::Arg,
) -> tg::Result<tg::process::spawn::Arg>
where
	I: tg::Instance,
{
	let sandbox = normalize_sandbox(&arg)?;
	let sandboxed = sandbox.is_some();

	let host = arg.host;
	let executable = arg.executable;
	let checksum = arg.checksum;
	let (process_stdin, command_stdin) = match arg.stdin {
		tg::process::Stdio::Blob(blob) => {
			(tg::process::Stdio::Inherit, Some(tg::Blob::with_id(blob)))
		},
		stdin => (stdin, None),
	};
	let stdout = arg.stdout;
	let stderr = arg.stderr;
	let tty = arg.tty;

	let mut command_has_cwd = false;
	let mut builder = match arg.command {
		Some(tg::Either::Left(command)) => {
			command_has_cwd = command.cwd.is_some();
			tg::command::Builder::try_with_spawn_arg(command)?
		},
		Some(tg::Either::Right(command)) => {
			let object = command.object_with_instance(instance).await?;
			command_has_cwd = object.cwd.is_some();
			tg::command::Builder::with_object(&object)
		},
		None => tg::Command::builder(),
	};

	let args = arg.args.into_iter().map(tg::command::Value::String);
	builder = builder.args(args);

	if let Some(cwd) = arg.cwd {
		builder = builder.cwd(cwd);
	} else if !sandboxed && !command_has_cwd {
		let cwd = std::env::current_dir()
			.map_err(|error| tg::error!(!error, "failed to get the current directory"))?;
		builder = builder.cwd(cwd);
	}

	let mut env = builder.take_env();
	if !sandboxed {
		let mut inherited = tg::process::env()?
			.into_iter()
			.map(|(key, value)| (key, tg::command::Value::String(value)))
			.collect::<BTreeMap<_, _>>();
		inherited.extend(env);
		env = inherited;
	}
	for (key, value) in arg.env {
		if let Ok(mutation) = value.try_unwrap_mutation_ref() {
			let current = env.remove(&key);
			let value_mode = matches!(current, Some(tg::command::Value::Value(_)));
			let mut values = tg::value::Map::new();
			if let Some(current) = current {
				values.insert(key.clone(), current.into_value());
			}
			mutation.apply(&mut values, &key)?;
			if let Some(value) = values.remove(&key) {
				let value = if value_mode {
					tg::command::Value::Value(value)
				} else {
					tg::command::Value::String(value)
				};
				env.insert(key, value);
			}
		} else {
			let value = tg::command::Value::String(value);
			env.insert(key, value);
		}
	}
	builder = builder.env(env);

	if let Some(executable) = executable {
		builder = builder.executable(executable);
	}
	if let Some(host) = host {
		builder = builder.host(host);
	} else if !sandboxed {
		builder = builder.host(tg::host::current());
	}
	if let Some(user) = arg.user {
		builder = builder.user(user);
	}
	if let Some(command_stdin) = command_stdin {
		builder = builder.stdin(command_stdin);
	}

	let objects = builder
		.objects()
		.into_iter()
		.map(tg::Value::Object)
		.collect();
	let objects = tg::Value::Array(objects);
	objects.store_with_instance(instance).await?;
	let command_arg = builder.build_spawn_arg()?;
	let command = tg::Either::Left(command_arg);

	let spawn_arg = tg::process::spawn::Arg {
		cache_location: arg.cache_location,
		cached: arg.cached,
		checksum,
		command,
		debug: normalize_debug(arg.debug),
		location: arg.location,
		name: arg.name,
		parent: None,
		public: arg.public,
		retry: arg.retry,
		sandbox,
		scheduler: None,
		stderr,
		stdin: process_stdin,
		stdout,
		tty,
		wait: arg.wait,
	};

	Ok(spawn_arg)
}

impl<O: 'static> tg::Process<O> {
	pub async fn spawn(arg: tg::process::Arg, options: Options) -> tg::Result<tg::Process<O>>
	where
		O: 'static,
	{
		let instance = tg::instance()?;
		Self::spawn_with_instance(instance, arg, options).await
	}

	pub async fn spawn_with_instance<I>(
		instance: &I,
		arg: tg::process::Arg,
		options: Options,
	) -> tg::Result<tg::Process<O>>
	where
		I: tg::Instance,
	{
		Self::spawn_with_progress_with_instance(instance, arg, options, |stream| async move {
			stream
				.try_last()
				.await?
				.and_then(|event| event.try_unwrap_output().ok())
				.ok_or_else(|| tg::error!("expected the stream to contain an output event"))
		})
		.await
	}

	pub async fn spawn_with_progress<F, Fut>(
		arg: tg::process::Arg,
		options: Options,
		progress: F,
	) -> tg::Result<tg::Process<O>>
	where
		F: FnOnce(
			BoxStream<'static, tg::Result<tg::progress::Event<tg::process::spawn::Output>>>,
		) -> Fut,
		Fut: Future<Output = tg::Result<tg::process::spawn::Output>>,
	{
		let instance = tg::instance()?;
		Self::spawn_with_progress_with_instance(instance, arg, options, progress).await
	}

	pub async fn spawn_with_progress_with_instance<I, F, Fut>(
		instance: &I,
		arg: tg::process::Arg,
		options: Options,
		progress: F,
	) -> tg::Result<tg::Process<O>>
	where
		I: tg::Instance,
		F: FnOnce(
			BoxStream<'static, tg::Result<tg::progress::Event<tg::process::spawn::Output>>>,
		) -> Fut,
		Fut: Future<Output = tg::Result<tg::process::spawn::Output>>,
	{
		Self::attach_spawn_with_progress_with_instance(instance, arg, options.mode, progress).await
	}

	pub(super) async fn spawn_inner_with_instance<I, F, Fut>(
		instance: &I,
		mut arg: tg::process::spawn::Arg,
		options: Options,
		progress: F,
	) -> tg::Result<tg::Process<O>>
	where
		I: tg::Instance,
		F: FnOnce(
			BoxStream<'static, tg::Result<tg::progress::Event<tg::process::spawn::Output>>>,
		) -> Fut,
		Fut: Future<Output = tg::Result<tg::process::spawn::Output>>,
	{
		let instance = instance.clone();
		let sandboxed = arg.sandbox.is_some();
		if !sandboxed {
			let process = Self::spawn_unsandboxed(&instance, arg).await?;
			let output = tg::process::spawn::Output {
				cached: process.cached().unwrap_or(false),
				command: None,
				lease: process.lease().copied(),
				location: process
					.location()
					.and_then(|location| location.to_location()),
				outcome: None,
				process: process.id().cloned(),
			};
			let stream = stream::once(future::ok(tg::progress::Event::Output(output))).boxed();
			progress(stream).await?;
			return Ok(process);
		}
		let provide_stderr = matches!(
			arg.stderr,
			tg::process::Stdio::Pipe | tg::process::Stdio::Tty
		);
		let provide_stdin = matches!(
			arg.stdin,
			tg::process::Stdio::Pipe | tg::process::Stdio::Tty
		);
		let provide_stdout = matches!(
			arg.stdout,
			tg::process::Stdio::Pipe | tg::process::Stdio::Tty
		);
		let no_tty = matches!(arg.tty, Some(tg::Either::Left(false)));
		let stdin_is_tty = tangram_util::tty::is_tty(libc::STDIN_FILENO);
		let stdin_is_foreground_controlling_tty =
			tangram_util::tty::is_foreground_controlling_tty(libc::STDIN_FILENO);
		let stdout_is_foreground_controlling_tty =
			tangram_util::tty::is_foreground_controlling_tty(libc::STDOUT_FILENO);
		let stderr_is_foreground_controlling_tty =
			tangram_util::tty::is_foreground_controlling_tty(libc::STDERR_FILENO);
		let resolve_inherited_stdio =
			|stdio: &mut tg::process::Stdio,
			 foreground_tty: bool,
			 background: tg::process::Stdio| {
				if !sandboxed || !stdio.is_inherit() {
					return None;
				}
				let resolved = if !no_tty && foreground_tty {
					tg::process::Stdio::Tty
				} else {
					background
				};
				*stdio = resolved.clone();
				match resolved {
					tg::process::Stdio::Pipe | tg::process::Stdio::Tty => Some(resolved),
					tg::process::Stdio::Null => None,
					_ => unreachable!(),
				}
			};
		let mut tty = match arg.tty.take() {
			Some(tg::Either::Left(true)) => tangram_util::tty::get_controlling_tty_size()
				.map(|size| tg::process::tty::Size {
					cols: size.cols,
					rows: size.rows,
				})
				.map(|size| tg::process::Tty { size }),
			Some(tg::Either::Right(tty)) => Some(tty),
			_ => None,
		};
		let stdin = resolve_inherited_stdio(
			&mut arg.stdin,
			stdin_is_foreground_controlling_tty,
			if stdin_is_tty {
				tg::process::Stdio::Null
			} else {
				tg::process::Stdio::Pipe
			},
		);
		let stdout = resolve_inherited_stdio(
			&mut arg.stdout,
			stdout_is_foreground_controlling_tty,
			tg::process::Stdio::Pipe,
		);
		let stderr = resolve_inherited_stdio(
			&mut arg.stderr,
			stderr_is_foreground_controlling_tty,
			tg::process::Stdio::Pipe,
		);
		let raw = matches!(stdin, Some(tg::process::Stdio::Tty));
		if tty.is_none()
			&& (stdin.as_ref().is_some_and(tg::process::Stdio::is_tty)
				|| stdout.as_ref().is_some_and(tg::process::Stdio::is_tty)
				|| stderr.as_ref().is_some_and(tg::process::Stdio::is_tty))
		{
			tty = tangram_util::tty::get_controlling_tty_size()
				.map(|size| tg::process::tty::Size {
					cols: size.cols,
					rows: size.rows,
				})
				.map(|size| tg::process::Tty { size });
		}
		let local_tty = tty.is_some()
			&& (stdin_is_foreground_controlling_tty
				|| stdout_is_foreground_controlling_tty
				|| stderr_is_foreground_controlling_tty);
		arg.tty = tty.map(tg::Either::Right);
		if arg.stdin.is_tty() || arg.stdout.is_tty() || arg.stderr.is_tty() {
			match &mut arg.command {
				tg::Either::Left(command) => {
					add_tty_env_data(&mut command.env);
				},
				tg::Either::Right(id) => {
					let command =
						tg::Command::with_id_and_ancestors(id.node.clone(), &id.ancestors);
					let mut object = command
						.object_with_instance(&instance)
						.await
						.map_err(|error| tg::error!(!error, "failed to load the command"))?
						.as_ref()
						.clone();
					if add_tty_env(&mut object.env) {
						let command =
							tg::command::Builder::with_object(&object).build_spawn_arg()?;
						arg.command = tg::Either::Left(command);
					}
				},
			}
		}
		// Name the attach with a nonce, and start the stdio task with it and the attach's location, so that the stdio requests open concurrently with the attach and route to its server.
		let location = arg.location.take();
		let stdio = stdin.is_some() || stdout.is_some() || stderr.is_some() || local_tty;
		let nonce = stdio.then(tg::Nonce::new);
		let (raw_sender, raw_receiver) = tokio::sync::oneshot::channel();
		let stdio_task = nonce.map(|nonce| {
			let instance = tg::instance::dynamic::Instance::new(instance.clone());
			let location = location.clone();
			let stdin = stdin.clone();
			let stdout = stdout.clone();
			let stderr = stderr.clone();
			tangram_futures::task::Shared::spawn(move |_| async move {
				let arg = super::stdio::StdioTaskArg {
					instance,
					location,
					nonce,
					raw: raw.then_some(raw_receiver),
					stderr,
					stdin,
					stdout,
					tty: local_tty,
				};
				super::stdio::stdio_task(arg).await
			})
		});

		// Declare the streams that the stdio task reads and writes, so that the runner of a scheduled process opens them when the process starts.
		let open = [
			(&stdin, tg::process::stdio::Stream::Stdin),
			(&stdout, tg::process::stdio::Stream::Stdout),
			(&stderr, tg::process::stdio::Stream::Stderr),
		]
		.into_iter()
		.filter(|(stdio, _)| {
			nonce.is_some()
				&& matches!(
					stdio,
					Some(tg::process::Stdio::Pipe | tg::process::Stdio::Tty)
				)
		})
		.map(|(_, stream)| stream)
		.collect();

		// Attach.
		let name = arg.name.clone();
		let arg = tg::process::attach::Arg {
			lease: None,
			location,
			mode: options.mode,
			nonce,
			open,
			process: tg::Either::Left(Box::new(arg)),
			push: false,
		};
		let (connection, stream) = tg::process::attach::Connection::open(&instance, arg).await?;
		let output = progress(stream).await?;
		raw_sender.send(()).ok();
		let connection = (options.mode == tg::process::attach::Mode::Run).then_some(connection);
		let outcome = output
			.outcome
			.map(tg::process::Outcome::try_from_data)
			.transpose()?;
		let id = output
			.process
			.as_ref()
			.right()
			.cloned()
			.ok_or_else(|| tg::error!("expected a sandboxed process id"))?;
		let location = output.location.clone();
		let stderr = if provide_stderr {
			super::stdio::Reader::from_process(tg::process::stdio::Stream::Stderr)
		} else {
			super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stderr)
		};
		let stdin = if provide_stdin {
			super::stdio::Writer::from_process(tg::process::stdio::Stream::Stdin)
		} else {
			super::stdio::Writer::unavailable(tg::process::stdio::Stream::Stdin)
		};
		let stdout = if provide_stdout {
			super::stdio::Reader::from_process(tg::process::stdio::Stream::Stdout)
		} else {
			super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stdout)
		};
		let instance = (output.lease.is_some() && outcome.is_none())
			.then(|| tg::instance::dynamic::Instance::new(instance.clone()));
		let owned = std::sync::atomic::AtomicBool::new(instance.is_some());

		let inner = Arc::new(super::handle::Inner {
			cached: Some(output.cached),
			connection,
			id: tg::Either::Right(id),
			instance,
			lease: output.lease,
			location: Arc::new(RwLock::new(location.map(Into::into))),
			name,
			outcome: Mutex::new(outcome),
			owned,
			state: RwLock::new(None),
			stderr,
			stdin,
			stdio_task,
			stdout,
			task: None,
		});
		let process = Self(inner, std::marker::PhantomData);
		process.stdin().set_process(Arc::downgrade(&process.0));
		process.stdout().set_process(Arc::downgrade(&process.0));
		process.stderr().set_process(Arc::downgrade(&process.0));
		Ok(process)
	}

	pub(super) async fn prepare_unsandboxed_command<I>(
		instance: &I,
		arg: &tg::process::spawn::Arg,
		output_path: Option<PathBuf>,
	) -> tg::Result<PrepareUnsandboxedCommandOutput>
	where
		I: tg::Instance,
	{
		if arg.tty.is_some() {
			return Err(tg::error!("tty is not supported for unsandboxed processes"));
		}
		if arg.stdin.is_blob() {
			return Err(tg::error!(
				"blob stdin is not supported for unsandboxed processes"
			));
		}

		let mut command = match &arg.command {
			tg::Either::Left(command) => command.clone(),
			tg::Either::Right(id) => {
				let command = tg::Command::with_id_and_ancestors(id.node.clone(), &id.ancestors);
				let object = command
					.object_with_instance(instance)
					.await
					.map_err(|error| tg::error!(!error, "failed to load the command"))?;
				tg::command::Builder::with_object(&object).build_spawn_arg()?
			},
		};
		let ancestors = std::mem::take(&mut command.ancestors);
		let host = command
			.host
			.take()
			.unwrap_or_else(|| tg::host::current().to_owned());
		let command = tg::command::Data::with_spawn_arg(command, host);
		if command.stdin.is_some() {
			return Err(tg::error!(
				"command stdin blobs are not supported for unsandboxed processes"
			));
		}
		if command.user.is_some() {
			return Err(tg::error!(
				"setting a user is not supported for unsandboxed processes"
			));
		}

		let temp = tangram_util::fs::Temp::new()
			.map_err(|error| tg::error!(!error, "failed to create a temp directory"))?;
		tokio::fs::create_dir(temp.path())
			.await
			.map_err(|error| tg::error!(!error, "failed to create a temp directory"))?;
		let output_path = output_path.unwrap_or_else(|| temp.path().join("output"));
		let artifacts = checkout_artifacts(instance, &command, &ancestors).await?;
		let secrets =
			tg::secret::Values::read_with_instance(instance, command.rendered_secrets()).await?;
		let mut env = render_env(instance, &command.env, &artifacts, &secrets, &output_path)?;
		let engine =
			std::env::var("TANGRAM_JAVASCRIPT_ENGINE").unwrap_or_else(|_| "auto".to_owned());
		env.insert("TANGRAM_JAVASCRIPT_ENGINE".to_owned(), engine);
		if let Some(debug) = arg.debug.as_ref() {
			env.insert("TANGRAM_JAVASCRIPT_DEBUG".to_owned(), "true".to_owned());
			if let Some(addr) = debug.addr {
				env.insert("TANGRAM_JAVASCRIPT_DEBUG_ADDR".to_owned(), addr.to_string());
			}
			if debug.mode != tg::process::debug::Mode::Normal {
				env.insert(
					"TANGRAM_JAVASCRIPT_DEBUG_MODE".to_owned(),
					debug.mode.to_string(),
				);
			}
		}
		let (executable, args) = render_command(&command, &artifacts, &secrets, &output_path)?;
		let cwd = command.cwd.clone();

		let output = PrepareUnsandboxedCommandOutput {
			args,
			cwd,
			env,
			executable,
			output_path,
			temp,
		};

		Ok(output)
	}

	async fn spawn_unsandboxed<I>(
		instance: &I,
		arg: tg::process::spawn::Arg,
	) -> tg::Result<tg::Process<O>>
	where
		I: tg::Instance,
	{
		let prepared = Self::prepare_unsandboxed_command(instance, &arg, None).await?;

		let executable = resolve_executable(&prepared.executable, &prepared.env)?;
		let mut command_ = tokio::process::Command::new(&executable);
		command_.args(&prepared.args);
		command_.env_clear();
		command_.envs(&prepared.env);
		if let Some(cwd) = &prepared.cwd {
			command_.current_dir(cwd);
		}
		command_.stdin(convert_stdio(
			&arg.stdin,
			tg::process::stdio::Stream::Stdin,
		)?);
		command_.kill_on_drop(true);
		command_.stdout(convert_stdio(
			&arg.stdout,
			tg::process::stdio::Stream::Stdout,
		)?);
		command_.stderr(convert_stdio(
			&arg.stderr,
			tg::process::stdio::Stream::Stderr,
		)?);
		let interrupt = tangram_util::interrupt::Guard::new()
			.map_err(|error| tg::error!(!error, "failed to defer the terminal interrupt"))?;

		let mut child = command_.spawn().map_err(|error| {
			tg::error!(
				!error,
				executable = %prepared.executable.display(),
				"failed to spawn the process"
			)
		})?;
		let pid = child
			.id()
			.ok_or_else(|| tg::error!("failed to get the process id"))?;
		let stderr = if arg.stderr.is_pipe() {
			child.stderr.take().map_or_else(
				|| super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stderr),
				super::stdio::Reader::from_stderr,
			)
		} else {
			super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stderr)
		};
		let stdin = if arg.stdin.is_pipe() {
			child.stdin.take().map_or_else(
				|| super::stdio::Writer::unavailable(tg::process::stdio::Stream::Stdin),
				super::stdio::Writer::from_stdin,
			)
		} else {
			super::stdio::Writer::unavailable(tg::process::stdio::Stream::Stdin)
		};
		let stdout = if arg.stdout.is_pipe() {
			child.stdout.take().map_or_else(
				|| super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stdout),
				super::stdio::Reader::from_stdout,
			)
		} else {
			super::stdio::Reader::unavailable(tg::process::stdio::Stream::Stdout)
		};

		let task = tangram_futures::task::Shared::spawn({
			let instance = instance.clone();
			let output_path = prepared.output_path;
			let stdin = stdin.clone();
			let temp = prepared.temp;
			move |_| async move {
				Self::wait_unsandboxed(instance, child, stdin, output_path, temp, interrupt).await
			}
		});

		let inner = Arc::new(super::handle::Inner {
			cached: Some(false),
			connection: None,
			id: tg::Either::Left(pid),
			instance: None,
			lease: None,
			location: Arc::new(RwLock::new(None)),
			name: arg.name,
			outcome: Mutex::new(None),
			owned: std::sync::atomic::AtomicBool::new(true),
			state: RwLock::new(None),
			stderr,
			stdin,
			stdio_task: None,
			stdout,
			task: Some(task),
		});
		let process = Self(inner, std::marker::PhantomData);

		Ok(process)
	}

	async fn wait_unsandboxed<I>(
		instance: I,
		mut child: tokio::process::Child,
		mut stdin: super::stdio::Writer,
		output_path: PathBuf,
		_temp: tangram_util::fs::Temp,
		interrupt: Option<tangram_util::interrupt::Guard>,
	) -> tg::Result<tg::process::outcome::Data>
	where
		I: tg::Instance,
	{
		let status = child.wait().await;
		drop(interrupt);

		// Close stdin and let the output readers close their pipes after draining them.
		stdin.close_with_instance(&instance).await?;
		let status =
			status.map_err(|error| tg::error!(!error, "failed to wait for the process"))?;
		let exit = exit_status_to_code(status)?;
		let mut outcome = tg::process::outcome::Data {
			checksum: None,
			error: None,
			exit,
			output: None,
		};

		let exists = tokio::fs::try_exists(&output_path)
			.await
			.map_err(|error| tg::error!(!error, "failed to determine if the output path exists"))?;

		let outcome_bytes = if exists {
			tg::file::xattrs::read_outcome(&output_path)?
		} else {
			None
		};
		let has_outcome = outcome_bytes.is_some();
		if let Some(bytes) = outcome_bytes {
			let data = deser_json::from_slice::<tg::process::outcome::Data>(&bytes)
				.map_err(|error| tg::error!(!error, "failed to parse the outcome xattr"))?;
			outcome.checksum = data.checksum;
			outcome.error = data.error;
			outcome.output = data.output;
		} else if exists {
			let output_bytes = tg::file::xattrs::read_output(&output_path)
				.map_err(|error| tg::error!(!error, "failed to read the output xattr"))?;
			if let Some(bytes) = output_bytes {
				let tgon = String::from_utf8(bytes)
					.map_err(|error| tg::error!(!error, "failed to decode the output xattr"))?;
				outcome.output = Some(
					tgon.parse::<tg::Value>()
						.map_err(|error| tg::error!(!error, "failed to parse the output xattr"))?
						.to_data(),
				);
			}

			let error_bytes = tg::file::xattrs::read_error(&output_path)
				.map_err(|error| tg::error!(!error, "failed to read the error xattr"))?;

			if let Some(bytes) = error_bytes {
				let error = if let Ok(error) =
					deser_json::from_slice::<tg::Either<tg::error::Data, tg::error::Id>>(&bytes)
				{
					match error {
						tg::Either::Left(data) => tg::Error::try_from(data).map_err(|error| {
							tg::error!(!error, "failed to convert the error data")
						})?,
						tg::Either::Right(id) => tg::Error::with_id(id),
					}
				} else {
					let string = String::from_utf8(bytes)
						.map_err(|error| tg::error!(!error, "failed to decode the error xattr"))?;
					let id = string
						.parse()
						.map_err(|error| tg::error!(!error, "failed to parse the error xattr"))?;
					tg::Error::with_id(id)
				};
				outcome.error = Some(error.to_data_or_id());
			}
		}

		if outcome.checksum.is_none() && exists {
			let bytes = tg::file::xattrs::read_checksum(&output_path)
				.map_err(|error| tg::error!(!error, "failed to read the checksum xattr"))?;
			if let Some(bytes) = bytes {
				let checksum = String::from_utf8(bytes)
					.map_err(|error| tg::error!(!error, "failed to decode the checksum xattr"))?;
				let checksum = checksum
					.parse()
					.map_err(|error| tg::error!(!error, "failed to parse the checksum xattr"))?;
				outcome.checksum = Some(checksum);
			}
		}

		if !has_outcome && outcome.error.is_none() && outcome.output.is_none() && exists {
			// Check in the output and then remove it.
			let entry = tg::checkin::Arg {
				options: tg::checkin::Options {
					deterministic: true,
					ignore: false,
					lock: None,
					locked: true,
					root: true,
					watch: Some(false),
					..Default::default()
				},
				path: output_path.clone(),
				updates: Vec::new(),
			};
			let checkin = tg::checkin::checkin_with_instance(&instance, entry)
				.await
				.map_err(|error| tg::error!(!error, "failed to check in the output"))?;
			tangram_util::fs::remove(&output_path).await.map_err(
				|error| tg::error!(!error, path = %output_path.display(), "failed to remove the output"),
			)?;
			let artifact = tg::Artifact::with_id(checkin.artifact);
			outcome.output = Some(tg::Value::from(artifact).to_data());
		}

		Ok(outcome)
	}
}

impl tg::Session {
	pub async fn try_spawn_process(
		&self,
		arg: tg::process::spawn::Arg,
	) -> tg::Result<
		impl Stream<Item = tg::Result<tg::progress::Event<Option<tg::process::spawn::Output>>>>
		+ Send
		+ 'static
		+ use<>,
	> {
		let method = http::Method::POST;
		let uri = "/processes/spawn";
		let request = http::request::Builder::default()
			.method(method)
			.uri(uri)
			.header(http::header::ACCEPT, mime::TEXT_EVENT_STREAM.to_string())
			.header(
				http::header::CONTENT_TYPE,
				mime::APPLICATION_JSON.to_string(),
			)
			.json(arg)
			.map_err(|error| tg::error!(!error, "failed to serialize the arg"))?
			.unwrap();
		let response = self
			.send_with_retry(request)
			.await
			.map_err(|error| tg::error!(!error, "failed to send the request"))?;
		if !response.status().is_success() {
			let status = response.status();
			let error = response
				.json::<tg::Error>()
				.await
				.map_err(|error| tg::error!(!error, "failed to deserialize the error response"))?;
			let error = tg::error!(!error, status = %status, "the request failed");
			return Err(error);
		}
		let stream = response
			.sse()
			.map_err(|error| tg::error!(!error, "failed to read an event"))
			.and_then(|event| {
				future::ready(
					if event.event.as_deref().is_some_and(|event| event == "error") {
						match event.try_into() {
							Ok(error) | Err(error) => Err(error),
						}
					} else {
						event.try_into()
					},
				)
			});
		Ok(stream)
	}
}

async fn checkout_artifacts<I>(
	instance: &I,
	command: &tg::command::Data,
	ancestors: &BTreeMap<tg::object::Id, Vec<tg::Id>>,
) -> tg::Result<BTreeMap<tg::artifact::Id, PathBuf>>
where
	I: tg::Instance,
{
	let artifacts = command
		.objects()
		.into_iter()
		.filter_map(|object| tg::artifact::Id::try_from(object).ok())
		.collect::<Vec<_>>();
	let nodes = artifacts
		.iter()
		.map(|id| {
			let path = ancestors
				.get(&tg::object::Id::from(id.clone()))
				.cloned()
				.unwrap_or_default();
			tg::node::Arg::new(id.clone().into(), path)
		})
		.collect();
	let entry = tg::checkout::Arg {
		dependencies: true,
		extension: None,
		force: false,
		lock: None,
		nodes,
		path: None,
	};
	let paths = tg::checkout::checkout_with_instance(instance, entry)
		.await
		.map_err(|error| tg::error!(!error, "failed to check out the artifacts"))?;
	if paths.len() != artifacts.len() {
		return Err(tg::error!(
			actual = %paths.len(),
			expected = %artifacts.len(),
			"received an invalid number of checkout paths"
		));
	}
	let output = std::iter::zip(artifacts, paths).collect();

	Ok(output)
}

fn render_command(
	command: &tg::command::Data,
	artifacts: &BTreeMap<tg::artifact::Id, PathBuf>,
	secrets: &tg::secret::Values,
	output_path: &Path,
) -> tg::Result<(PathBuf, Vec<String>)> {
	let executable = render_executable(command, artifacts)?;
	let args = render_args(&command.args, artifacts, secrets, output_path)?;
	Ok((executable, args))
}

fn render_executable(
	command: &tg::command::Data,
	artifacts: &BTreeMap<tg::artifact::Id, PathBuf>,
) -> tg::Result<PathBuf> {
	if let Some(artifact) = &command.executable.artifact {
		let mut path = artifacts
			.get(artifact)
			.cloned()
			.ok_or_else(|| tg::error!("failed to find the executable artifact path"))?;
		if let Some(executable_path) = &command.executable.path {
			path.push(executable_path);
		}
		Ok(path)
	} else if let Some(path) = &command.executable.path {
		Ok(path.clone())
	} else {
		Err(tg::error!("invalid executable"))
	}
}

pub(super) fn resolve_executable(
	executable: &Path,
	env: &BTreeMap<String, String>,
) -> tg::Result<PathBuf> {
	if executable.is_absolute() || executable.components().count() > 1 {
		return Ok(executable.to_owned());
	}
	let path = env.get("PATH").ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})?;
	which(Path::new(path), executable).ok_or_else(|| {
		tg::error!(
			executable = %executable.display(),
			"failed to find the executable in PATH"
		)
	})
}

fn which(path: &Path, executable: &Path) -> Option<PathBuf> {
	if executable.is_absolute() {
		return Some(executable.to_owned());
	}
	for directory in std::env::split_paths(path) {
		let candidate = directory.join(executable);
		if candidate.is_file() {
			return Some(candidate);
		}
	}
	None
}

fn render_args(
	args: &[tg::command::data::Value],
	artifacts: &BTreeMap<tg::artifact::Id, PathBuf>,
	secrets: &tg::secret::Values,
	output_path: &Path,
) -> tg::Result<Vec<String>> {
	args.iter()
		.map(|arg| match arg {
			tg::command::data::Value::String(value) => {
				render_value_string(value, artifacts, secrets, output_path)
			},
			tg::command::data::Value::Value(value) => {
				let value = tg::Value::try_from_data(value.clone())?;
				Ok(value.to_string())
			},
		})
		.collect()
}

fn render_env<I>(
	instance: &I,
	env: &BTreeMap<String, tg::command::data::Value>,
	artifacts: &BTreeMap<tg::artifact::Id, PathBuf>,
	secrets: &tg::secret::Values,
	output_path: &Path,
) -> tg::Result<BTreeMap<String, String>>
where
	I: tg::Instance,
{
	for key in env.keys() {
		if key.starts_with(tg::process::env::PREFIX) {
			return Err(tg::error!(
				key = %key,
				"env vars prefixed with TANGRAM_ENV_ are reserved"
			));
		}
	}
	let mut output = env
		.iter()
		.map(|(key, value)| {
			let key = key.clone();
			let value = match value {
				tg::command::data::Value::String(value) => {
					render_value_string(value, artifacts, secrets, output_path)?
				},
				tg::command::data::Value::Value(value) => {
					tg::Value::try_from_data(value.clone())?.to_string()
				},
			};
			Ok::<_, tg::Error>((key, value))
		})
		.collect::<tg::Result<BTreeMap<_, _>>>()?;
	for (key, value) in env {
		let value = match value {
			tg::command::data::Value::String(tg::value::Data::String(_)) => continue,
			tg::command::data::Value::String(value) | tg::command::data::Value::Value(value) => {
				value
			},
		};
		let value = tg::Value::try_from_data(value.clone())?.to_string();
		output.insert(format!("{}{key}", tg::process::env::PREFIX), value);
	}
	for key in [
		"TANGRAM_CONFIG",
		"TANGRAM_DIRECTORY",
		"TANGRAM_JAVASCRIPT_DEBUG",
		"TANGRAM_JAVASCRIPT_DEBUG_ADDR",
		"TANGRAM_JAVASCRIPT_DEBUG_MODE",
		"TANGRAM_JAVASCRIPT_ENGINE",
		"TANGRAM_OUTPUT",
		"TANGRAM_START",
		"TANGRAM_TOKEN",
		"TANGRAM_TRACING",
		"TANGRAM_URL",
	] {
		output.remove(key);
	}
	output.insert(
		"TANGRAM_OUTPUT".to_owned(),
		output_path.to_string_lossy().into_owned(),
	);
	let arg = instance.arg();
	if let Some(token) = arg.token {
		output.insert("TANGRAM_TOKEN".to_owned(), token);
	}
	if let Some(url) = arg.url {
		output.insert("TANGRAM_URL".to_owned(), url.to_string());
	}
	Ok(output)
}

fn render_value_string(
	value: &tg::value::Data,
	artifacts: &BTreeMap<tg::artifact::Id, PathBuf>,
	secrets: &tg::secret::Values,
	output_path: &Path,
) -> tg::Result<String> {
	match value {
		tg::value::Data::String(string) => Ok(string.clone()),
		tg::value::Data::Object(object) if object.is_artifact() => {
			let artifact: tg::artifact::Id = object.clone().try_into().unwrap();
			Ok(artifacts
				.get(&artifact)
				.ok_or_else(|| tg::error!("failed to find the artifact path"))?
				.to_string_lossy()
				.into_owned())
		},
		tg::value::Data::Template(template) => template.try_render(|component| match component {
			tg::template::data::Component::String(string) => Ok(string.clone().into()),
			tg::template::data::Component::Artifact(artifact) => Ok(artifacts
				.get(artifact)
				.ok_or_else(|| tg::error!("failed to find the artifact path"))?
				.to_string_lossy()
				.into_owned()
				.into()),
			tg::template::data::Component::Placeholder(placeholder) => {
				if placeholder.name == "output" {
					Ok(output_path.to_string_lossy().into_owned().into())
				} else {
					Err(tg::error!(name = %placeholder.name, "invalid placeholder"))
				}
			},
			tg::template::data::Component::Secret(secret) => Ok(secrets
				.get(secret)
				.ok_or_else(
					|| tg::error!(secret = %secret.selector, "failed to find the secret's value"),
				)?
				.to_owned()
				.into()),
		}),
		tg::value::Data::Secret(secret) => Ok(secrets
			.get(secret)
			.ok_or_else(
				|| tg::error!(secret = %secret.selector, "failed to find the secret's value"),
			)?
			.to_owned()),
		tg::value::Data::Placeholder(placeholder) => {
			if placeholder.name == "output" {
				Ok(output_path.to_string_lossy().into_owned())
			} else {
				Err(tg::error!(name = %placeholder.name, "invalid placeholder"))
			}
		},
		_ => Ok(tg::Value::try_from_data(value.clone()).unwrap().to_string()),
	}
}

fn convert_stdio(
	stdio: &tg::process::Stdio,
	stream: tg::process::stdio::Stream,
) -> tg::Result<std::process::Stdio> {
	match stdio {
		tg::process::Stdio::Blob(_) => Err(tg::error!(
			stream = %stream,
			"blob stdio is not supported for unsandboxed processes"
		)),
		tg::process::Stdio::Inherit => Ok(std::process::Stdio::inherit()),
		tg::process::Stdio::Log => Err(tg::error!(
			stream = %stream,
			"log stdio is not supported for unsandboxed processes"
		)),
		tg::process::Stdio::Null => Ok(std::process::Stdio::null()),
		tg::process::Stdio::Pipe => Ok(std::process::Stdio::piped()),
		tg::process::Stdio::Tty => Err(tg::error!(
			stream = %stream,
			"tty stdio is not supported for unsandboxed processes"
		)),
	}
}

fn exit_status_to_code(status: std::process::ExitStatus) -> tg::Result<u8> {
	if let Some(code) = status.code() {
		return u8::try_from(code)
			.map_err(|error| tg::error!(!error, "failed to convert the exit code"));
	}
	if let Some(signal) = status.signal() {
		let code = signal
			.checked_add(128)
			.ok_or_else(|| tg::error!("failed to convert the signal"))?;
		return u8::try_from(code)
			.map_err(|error| tg::error!(!error, "failed to convert the signal"));
	}
	Err(tg::error!("failed to determine the exit status"))
}

fn normalize_sandbox(
	arg: &tg::process::Arg,
) -> tg::Result<Option<tg::Either<tg::sandbox::create::Arg, tg::sandbox::Id>>> {
	// Collect the sandbox settings.
	let has_cpu = arg.cpu.is_some();
	let cpu = arg.cpu;
	let has_memory = arg.memory.is_some();
	let memory = arg.memory;
	let mounts = arg.mounts.clone();
	let ports = arg.ports.clone();
	let has_network = arg.network.is_some();
	let has_owner = arg.owner.is_some();
	let has_ports = !ports.is_empty();

	// Normalize the network settings.
	let network = normalize_network(arg.network.clone(), ports.clone())?;

	// Determine whether to create or reuse a sandbox.
	let has_sandbox_fields =
		has_cpu || has_memory || !mounts.is_empty() || has_network || has_owner || has_ports;

	match arg.sandbox.clone() {
		Some(tg::process::SandboxArg::Bool(true)) => {
			let mut sandbox = tg::process::SandboxCreateArg::default();
			if let Some(cpu) = cpu {
				sandbox.cpu = Some(cpu);
			}
			if let Some(memory) = memory {
				sandbox.memory = Some(memory);
			}
			if !mounts.is_empty() {
				sandbox.mounts.extend(mounts);
			}
			if has_network || has_ports {
				sandbox.network = network.clone();
			}
			if let Some(owner) = arg.owner.clone() {
				sandbox.owner = Some(owner);
			}
			let sandbox = normalize_sandbox_create_arg(sandbox);
			Ok(Some(tg::Either::Left(sandbox)))
		},
		Some(tg::process::SandboxArg::Arg(mut sandbox)) => {
			if let Some(cpu) = cpu {
				sandbox.cpu = Some(cpu);
			}
			if let Some(memory) = memory {
				sandbox.memory = Some(memory);
			}
			if !mounts.is_empty() {
				sandbox.mounts.extend(mounts);
			}
			if has_network {
				sandbox.network = network.clone();
			} else if has_ports {
				sandbox.network = normalize_network(sandbox.network, ports)?;
			}
			if let Some(owner) = arg.owner.clone() {
				sandbox.owner = Some(owner);
			}
			let sandbox = normalize_sandbox_create_arg(sandbox);
			Ok(Some(tg::Either::Left(sandbox)))
		},
		Some(tg::process::SandboxArg::Id(sandbox)) => {
			if has_sandbox_fields {
				return Err(tg::error!(
					"cpu, memory, mounts, network, owner, and ports are not supported for existing sandboxes"
				));
			}
			Ok(Some(tg::Either::Right(sandbox)))
		},
		None | Some(tg::process::SandboxArg::Bool(false)) => {
			if !has_sandbox_fields {
				return Ok(None);
			}
			let sandbox = tg::sandbox::create::Arg {
				cpu,
				host: None,
				hostname: None,
				location: None,
				memory,
				mounts,
				network,
				owner: arg.owner.clone(),
				storage: None,
				time_to_live: Some(Duration::ZERO),
				time_to_stop: None,
				wait: false,
			};
			Ok(Some(tg::Either::Left(sandbox)))
		},
	}
}

fn normalize_sandbox_create_arg(
	sandbox: tg::process::SandboxCreateArg,
) -> tg::sandbox::create::Arg {
	tg::sandbox::create::Arg {
		cpu: sandbox.cpu,
		host: None,
		hostname: sandbox.hostname,
		location: sandbox.location,
		memory: sandbox.memory,
		mounts: sandbox.mounts,
		network: sandbox.network,
		owner: sandbox.owner,
		storage: sandbox.storage,
		time_to_live: match sandbox.time_to_live {
			None => Some(Duration::ZERO),
			Some(tg::process::SandboxExpiration::After(duration)) => Some(duration),
			Some(tg::process::SandboxExpiration::Disabled) => None,
		},
		time_to_stop: sandbox.time_to_stop,
		wait: false,
	}
}

fn normalize_network(
	network: Option<tg::sandbox::Network>,
	ports: Vec<tg::sandbox::Port>,
) -> tg::Result<Option<tg::sandbox::Network>> {
	if ports.is_empty() {
		return Ok(network);
	}
	match network {
		Some(tg::sandbox::Network::Host) => {
			Err(tg::error!("ports are not supported with host networking"))
		},
		Some(tg::sandbox::Network::Bridge(mut bridge)) => {
			bridge.ports.extend(ports);
			Ok(Some(tg::sandbox::Network::Bridge(bridge)))
		},
		Some(tg::sandbox::Network::Default) | None => {
			Ok(Some(tg::sandbox::Network::Bridge(tg::sandbox::Bridge {
				ports,
			})))
		},
	}
}

fn add_tty_env(env: &mut BTreeMap<String, tg::command::Value>) -> bool {
	let mut changed = false;
	for name in ["COLORTERM", "TERM"] {
		if env.contains_key(name) {
			continue;
		}
		let Ok(value) = std::env::var(name) else {
			continue;
		};
		env.insert(name.to_owned(), value.into());
		changed = true;
	}
	changed
}

fn add_tty_env_data(env: &mut BTreeMap<String, tg::command::data::Value>) -> bool {
	let mut changed = false;
	for name in ["COLORTERM", "TERM"] {
		if env.contains_key(name) {
			continue;
		}
		let Ok(value) = std::env::var(name) else {
			continue;
		};
		env.insert(name.to_owned(), tg::command::Value::from(value).to_data());
		changed = true;
	}
	changed
}

fn normalize_debug(
	debug: Option<tg::Either<bool, tg::process::Debug>>,
) -> Option<tg::process::Debug> {
	match debug {
		None | Some(tg::Either::Left(false)) => None,
		Some(tg::Either::Left(true)) => Some(tg::process::Debug::default()),
		Some(tg::Either::Right(debug)) => Some(debug),
	}
}
