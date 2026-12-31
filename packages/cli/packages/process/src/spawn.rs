use {
	futures::prelude::*,
	std::{net::ToSocketAddrs as _, path::PathBuf, time::Duration},
	tangram_cli_core::{Argument, Cli, print},
	tangram_client::prelude::*,
	tg::Client,
	usage_rs as usage,
};

/// Spawn a process.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub options: Options,

	#[usage(flatten)]
	pub print: print::Options,

	/// The reference to the command, artifact, or process.
	#[usage(double_dash = "automatic", value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Pass all arguments after the reference to the command.
	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

tangram_cli_core::fields!(cached, command, lease, location, outcome, process);

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	#[usage(arg_group)]
	pub arguments: Vec<Argument>,

	#[usage(flatten)]
	pub build: Build,

	/// Wait for the process to start.
	#[usage(long = "wait")]
	pub wait: bool,

	/// Set this flag to true to require a cached process. Set this flag to false to require a new process to be created. Omit this flag to use a cached process if possible, and create a new process if not.
	#[usage(
		default_missing = "true",
		long = "cached",
		require_equals = true,
		value_name = "BOOL"
	)]
	pub cached: Option<bool>,

	#[usage(flatten)]
	pub checkin: tangram_cli_checkin::Options,

	/// The output's expected checksum.
	#[usage(long = "checksum", value_name = "CHECKSUM")]
	pub checksum: Option<tg::Checksum>,

	/// Set the working directory for the process.
	#[usage(long = "cwd", short = 'C', value_name = "PATH")]
	pub cwd: Option<PathBuf>,

	#[usage(flatten)]
	pub debug: Debug,

	/// Set environment variables as strings.
	#[usage(long = "env-string", short = 'e', value_name = "ENV")]
	pub env_strings: Vec<String>,

	/// Set environment variables as values.
	#[usage(long = "env-value", short = 'E', value_name = "ENV")]
	pub env_values: Vec<String>,

	/// The executable to run. A directory without a root module falls back to bin/run.
	#[usage(long = "executable", short = 'x', value_name = "EXECUTABLE")]
	pub executable: Option<tg::command::data::Executable>,

	/// Set the host.
	#[usage(long = "host", value_name = "HOST")]
	pub host: Option<String>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	/// Grant temporary public read access to the process so that its result is reusable by anyone.
	#[usage(long = "public")]
	pub public: bool,

	/// Whether to retry failed processes.
	#[usage(long = "retry")]
	pub retry: bool,

	#[usage(flatten)]
	pub sandbox: Sandbox,

	/// Set the stderr mode.
	#[usage(long = "stderr", value_name = "STDIO")]
	pub stderr: Option<tg::process::Stdio>,

	/// Set the stdin mode.
	#[usage(long = "stdin", value_name = "STDIO")]
	pub stdin: Option<tg::process::Stdio>,

	/// Set the stdout mode.
	#[usage(long = "stdout", value_name = "STDIO")]
	pub stdout: Option<tg::process::Stdio>,

	#[usage(flatten)]
	pub tag: tangram_cli_tag::Tag,

	#[usage(flatten)]
	pub tty: Tty,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Build {
	#[usage(arg_group)]
	arguments: Vec<BuildArgument>,

	/// Require a cached build if true or a new build if false.
	#[usage(
		default_missing = "true",
		long = "build-cached",
		require_equals = true,
		value_name = "BOOL"
	)]
	cached: Option<bool>,

	/// Set the expected checksum of the build output.
	#[usage(long = "build-checksum", value_name = "CHECKSUM")]
	checksum: Option<tg::Checksum>,

	/// Set the working directory for the build.
	#[usage(long = "build-cwd", value_name = "PATH")]
	cwd: Option<PathBuf>,

	/// Build the specified target and run its output.
	#[usage(long = "build", short = 'b')]
	pub enabled: bool,

	/// Set build environment variables as strings.
	#[usage(long = "build-env-string", value_name = "ENV")]
	env_strings: Vec<String>,

	/// Set build environment variables as values.
	#[usage(long = "build-env-value", value_name = "ENV")]
	env_values: Vec<String>,

	/// Set the executable for the build.
	#[usage(long = "build-executable", value_name = "EXECUTABLE")]
	executable: Option<tg::command::data::Executable>,

	/// Set the host for the build.
	#[usage(long = "build-host", value_name = "HOST")]
	host: Option<String>,

	/// Build on the local server.
	#[usage(conflicts = "--build-location", long = "build-local")]
	local: bool,

	/// Override the location for the build.
	#[usage(long = "build-location", value_name = "LOCATION")]
	location: Option<tg::location::Arg>,

	/// Grant temporary public read access to the build process.
	#[usage(long = "build-public")]
	public: bool,

	/// Build on the default remote with --build-remote or a named remote with --build-remote=<name>.
	#[usage(
		conflicts = "--build-location",
		default_missing = "default",
		delimiter = ',',
		long = "build-remotes",
		require_equals = true,
		value_name = "REMOTES",
		visible_alias = "build-remote"
	)]
	remotes: Option<Vec<String>>,

	/// Retry a failed build.
	#[usage(long = "build-retry")]
	retry: bool,
}

#[derive(Clone, Debug, usage::ArgGroup)]
#[usage(multiple)]
enum BuildArgument {
	/// Set a build argument as a string.
	#[usage(allow_hyphen_values, long = "build-arg-string", value_name = "STRING")]
	String(String),

	/// Set a build argument as a value.
	#[usage(allow_hyphen_values, long = "build-arg-value", value_name = "VALUE")]
	Value(tg::Value),
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Debug {
	#[usage(
		env = "TANGRAM_JAVASCRIPT_DEBUG_ADDR",
		long = "debug-addr",
		value_name = "ADDR"
	)]
	addr: Option<std::net::SocketAddr>,

	#[usage(env = "TANGRAM_JAVASCRIPT_DEBUG", long = "debug")]
	enabled: bool,

	#[usage(
		default_missing = "127.0.0.1:9229",
		long = "inspect",
		require_equals = true,
		value_name = "ADDR",
		value_parser = parse_inspect_addr,
	)]
	inspect: Option<std::net::SocketAddr>,

	#[usage(
		default_missing = "127.0.0.1:9229",
		long = "inspect-brk",
		require_equals = true,
		value_name = "ADDR",
		value_parser = parse_inspect_addr,
	)]
	inspect_brk: Option<std::net::SocketAddr>,

	#[usage(
		default_missing = "127.0.0.1:9229",
		long = "inspect-wait",
		require_equals = true,
		value_name = "ADDR",
		value_parser = parse_inspect_addr,
	)]
	inspect_wait: Option<std::net::SocketAddr>,

	#[usage(
		env = "TANGRAM_JAVASCRIPT_DEBUG_MODE",
		long = "debug-mode",
		value_name = "MODE"
	)]
	mode: Option<tg::process::debug::Mode>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Sandbox {
	#[usage(flatten)]
	pub arg: tangram_cli_sandbox::Options,
	#[usage(
		default_missing = "true",
		long = "no-sandbox",
		overrides = "--sandbox",
		require_equals = true,
		value_name = "BOOL"
	)]
	disabled: Option<bool>,
	#[usage(flatten)]
	pub time_to_live: TimeToLive,
	#[usage(flatten)]
	pub time_to_stop: TimeToStop,
	/// Whether to sandbox the process, or an existing sandbox to use.
	#[usage(
		default_missing = "true",
		long = "sandbox",
		overrides = "--no-sandbox",
		require_equals = true,
		short = 's',
		value_name = "SANDBOX"
	)]
	value: Option<tg::Either<bool, tg::sandbox::Id>>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct TimeToLive {
	/// Keep the sandbox until it is destroyed.
	#[usage(
		alias = "no-ttl",
		long = "no-time-to-live",
		overrides = "--time-to-live"
	)]
	pub no_time_to_live: bool,

	/// The time that the sandbox may go unused before it is destroyed.
	#[usage(
		alias = "ttl",
		long = "time-to-live",
		overrides = "--no-time-to-live",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub time_to_live: Option<Duration>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct TimeToStop {
	/// Keep the sandbox running until it is stopped.
	#[usage(long = "no-time-to-stop", overrides = "--time-to-stop")]
	pub no_time_to_stop: bool,

	/// The time that the sandbox may run without processes before it is stopped.
	#[usage(
		long = "time-to-stop",
		overrides = "--no-time-to-stop",
		value_name = "DURATION",
		value_parser = humantime::parse_duration,
	)]
	pub time_to_stop: Option<Duration>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Tty {
	/// Whether to allocate a tty for the process. Optionally set the size as rows,cols.
	#[usage(
		default_missing = "true",
		long = "tty",
		overrides = "--no-tty",
		require_equals = true,
		value_name = "ROWS,COLS"
	)]
	pub(crate) tty: Option<tg::Either<bool, tg::process::tty::Size>>,

	#[usage(
		default_missing = "true",
		long = "no-tty",
		overrides = "--tty",
		require_equals = true,
		value_name = "BOOL"
	)]
	pub(crate) no_tty: Option<bool>,
}

pub(crate) struct InnerOutput {
	pub arg: tg::process::Arg,
	pub client: Client,
	pub location: Option<tg::location::Arg>,

	pub sandboxed: bool,
	pub tag: tangram_cli_tag::Tag,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	if matches!(args.options.sandbox.get(), Some(tg::Either::Left(false))) {
		return Err(tg::error!("a spawn must be sandboxed"));
	}
	if args.options.sandbox.get().is_none() {
		args.options.sandbox.set(Some(tg::Either::Left(true)));
	}

	match args.options.stdin {
		None => {
			args.options.stdin = Some(tg::process::Stdio::Null);
		},
		Some(tg::process::Stdio::Blob(_) | tg::process::Stdio::Null) => (),
		Some(_) => {
			return Err(tg::error!("invalid stdin for a spawn"));
		},
	}

	match args.options.stdout {
		None => {
			args.options.stdout = Some(tg::process::Stdio::Log);
		},
		Some(tg::process::Stdio::Log | tg::process::Stdio::Null) => (),
		Some(_) => {
			return Err(tg::error!("invalid stdout for a spawn"));
		},
	}

	match args.options.stderr {
		None => {
			args.options.stderr = Some(tg::process::Stdio::Log);
		},
		Some(tg::process::Stdio::Log) => (),
		Some(_) => {
			return Err(tg::error!("invalid stderr for a spawn"));
		},
	}

	let Some((process, output)) = spawn(
		cli,
		args.options,
		args.reference,
		args.trailing,
		tg::process::attach::Mode::Spawn,
	)
	.boxed()
	.await?
	else {
		return Ok(());
	};

	process.detach().await?;

	if args.print.selection.is_explicit() || args.print.format() == Some(print::Format::Table) {
		return cli.print_record(&output, args.print).await;
	}
	let print = print::StringOptions {
		json: args.print.format() == Some(print::Format::Json),
		raw: args.print.raw,
		style: args.print.style,
		..Default::default()
	};
	Cli::print_id(&output.process, &output, &print).await?;
	Ok(())
}

pub(crate) async fn spawn(
	cli: &mut Cli,
	options: Options,
	reference: Option<tg::Reference>,
	trailing: Vec<String>,
	mode: tg::process::attach::Mode,
) -> tg::Result<Option<(tg::Process, tg::process::spawn::Output)>> {
	let Some(InnerOutput {
		arg,
		client,
		location,
		sandboxed,
		tag,
	}) = spawn_inner(cli, options, reference, trailing).await?
	else {
		return Ok(None);
	};

	let options = tg::process::spawn::Options { mode };
	let mut response = None;
	let process = tg::Process::spawn_with_progress_with_instance(&client, arg, options, |stream| {
		cli.render_progress_stream_with_output(stream, |cli, output| {
			response = Some(output.clone());
			if cli.args.verbosity.verbose() && mode == tg::process::attach::Mode::Run && sandboxed {
				let message = crate::print::spawn(output);
				cli.print_info_message(&message);
			}
		})
	})
	.await
	.map_err(|error| tg::error!(!error, "failed to spawn the process"))?;

	// Tag the process if requested.
	let ancestors = tag.ancestors();
	let force = tag.force;
	if let Some(specifier) = tag.specifier {
		let id = process
			.id()
			.right()
			.cloned()
			.ok_or_else(|| tg::error!("a tag requires a sandboxed process"))?;
		let arg = tg::tag::put::Arg {
			ancestors,
			force,
			location: location.clone(),
			public: false,
			specifier: specifier.clone(),
			target: tg::node::Arg::with_node(id.into()),
		};
		client
			.put_tag(arg)
			.await
			.map_err(|error| tg::error!(!error, %specifier, "failed to tag the process"))?;
	}

	let output = response.ok_or_else(|| tg::error!("missing the spawn output"))?;
	Ok(Some((process, output)))
}

pub(crate) async fn spawn_inner(
	cli: &mut Cli,
	mut options: Options,
	reference: Option<tg::Reference>,
	trailing: Vec<String>,
) -> tg::Result<Option<InnerOutput>> {
	let client = cli.client().await?;
	let destination = options.location.to_location()?;
	let debug = options.debug.get();

	// Handle the build flag.
	let build = std::mem::take(&mut options.build);
	let reference = if let Some(spawn) = build.into_options(&options)? {
		let source = spawn.location.to_location()?;
		let build_args = crate::build::Args {
			options: crate::build::Options {
				spawn,
				..Default::default()
			},
			reference,
			trailing: vec![],
		};
		let output = Box::pin(crate::build::build_inner(
			cli,
			build_args,
			crate::run::Mode::BuildStage,
		))
		.await?;
		if matches!(output, crate::build::Output::Reported) {
			return Ok(None);
		}
		let output = output.into_value()?;
		let object = output
			.try_unwrap_object()
			.ok()
			.ok_or_else(|| tg::error!("expected the build to output an object"))?;
		let id = object.id();

		// Pull the output before running it elsewhere, since checkout only searches the default remote.
		if let Some(source) = source
			&& source.is_remote()
			&& destination.as_ref() != Some(&source)
		{
			let arg = tg::pull::Arg {
				nodes: vec![tg::node::Arg::with_node(id.clone().into())],
				source: Some(source),
				..Default::default()
			};
			let stream = client
				.pull(arg)
				.await
				.map_err(|error| tg::error!(!error, "failed to pull the build output"))?;
			cli.render_progress_stream(stream).await?;
		}

		Some(tg::Reference::with_object(id))
	} else {
		reference
	};

	// Determine whether to sandbox.
	let location = destination.map(tg::location::Arg::from);
	let sandbox = options.sandboxed();

	let mut executable = options.executable;
	let executable_path = match (&reference, &executable) {
		(Some(_), Some(executable)) if executable.artifact.is_none() => executable.path.clone(),
		_ => None,
	};
	if executable_path.is_some() {
		executable = None;
	}

	let reference = if let Some(reference) = reference {
		reference
	} else {
		tg::Reference::with_path(".".into())
	};

	if !sandbox && location.is_some() {
		return Err(tg::error!("a location is not supported without a sandbox"));
	}
	if !sandbox && !options.sandbox.arg.is_empty() {
		return Err(tg::error!(
			"sandbox options are not supported without a sandbox"
		));
	}

	// Get the reference.
	let mut reference = reference;
	let mut reference_options = reference.options().clone();
	reference_options.follow = true;
	reference.set_options(reference_options);
	let arg = tg::resolve::Arg {
		checkin: options.checkin.to_options(),
		..Default::default()
	};
	let referent = tangram_cli_reference::resolve_with_arg(cli, &reference, arg)
		.await?
		.referent;
	let (edge, mut name, module_options) = match referent.node.clone() {
		tg::referent::Node::Id(id) if id.kind() == tg::id::Kind::Process => {
			let id = tg::process::Id::try_from(id)?;
			let process = tg::Process::<tg::Value>::with_referent(referent.map(|_| id));
			let command = process.command_with_instance(&client).await?;
			let command = match command {
				tg::Either::Left(command) => {
					let arg = command.to_spawn_arg();
					tg::command::Builder::try_with_spawn_arg(arg)?.build()?
				},
				tg::Either::Right(command) => command,
			};
			let node = tg::graph::Edge::Object(tg::Object::Command(command));
			(
				node,
				process.name().clone(),
				tg::referent::Options::default(),
			)
		},
		_ => {
			let tg::Referent { node, mut options } = referent.into_graph_edge()?;
			let name = tg::Name {
				custom: options.name.take(),
				id: options.id.take(),
				path: options.path.take(),
				tag: options.tag.take(),
			};
			(node, name, options)
		},
	};

	// Set the args.
	let mut args_ = options
		.arguments
		.into_iter()
		.map(|argument| match argument {
			Argument::String(string) => tg::command::Value::from(string),
			Argument::Value(value) => tg::command::Value::Value(value),
		})
		.chain(trailing.into_iter().map(tg::command::Value::from))
		.collect::<Vec<_>>();

	// Create the command builder.
	let mut command_env = None;

	let mut command = match edge {
		tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),

		tg::graph::Edge::Object(tg::Object::Command(_)) if executable_path.is_some() => {
			return Err(tg::error!("expected an artifact for the executable path"));
		},

		tg::graph::Edge::Object(tg::Object::Command(command)) => {
			let object = command.object_with_instance(&client).await?;
			command_env = Some(object.env.clone());

			tg::command::Builder::with_object(&object)
		},

		_ if executable.is_some() => tg::Command::builder(),

		edge => {
			let artifact = match edge.clone() {
				tg::graph::Edge::Index(_) => return Err(tg::error!("missing graph")),
				tg::graph::Edge::Pointer(pointer) => tg::Artifact::with_pointer(pointer),
				tg::graph::Edge::Object(tg::Object::Directory(directory)) => directory.into(),
				tg::graph::Edge::Object(tg::Object::File(file)) => file.into(),
				tg::graph::Edge::Object(tg::Object::Symlink(symlink)) => symlink.into(),
				tg::graph::Edge::Object(_) => {
					return Err(tg::error!("expected a command or an artifact"));
				},
			};

			// Look for a module unless the caller selected an executable.
			let module = match &artifact {
				_ if executable_path.is_some() => None,

				tg::Artifact::Directory(directory) => {
					let file_name = tg::module::try_get_root_module_file_name_with_instance(
						&client,
						tg::Either::Left(directory),
					)
					.await
					.map_err(|error| tg::error!(!error, "failed to get the root module name"))?;
					if let Some(file_name) = file_name {
						let kind = tg::module::module_kind_for_path(file_name).unwrap();
						if let Some(path) = &mut name.path {
							*path = path.join(file_name);
						} else {
							name.path.replace(file_name.into());
						}
						let edge = directory
							.get_entry_edge_with_instance(&client, file_name)
							.await
							.map_err(|error| tg::error!(!error, "failed to get the root module"))?;
						Some((kind, edge.into()))
					} else {
						None
					}
				},

				tg::Artifact::File(file) => {
					let kind = name.path.as_deref().and_then(|path| {
						tg::module::module_kind_for_path(path)
							.ok()
							.or_else(|| tg::file::xattrs::read_module(path).ok().flatten())
					});
					let kind = if kind.is_some() {
						kind
					} else {
						file.module_with_instance(&client)
							.await
							.map_err(|error| tg::error!(!error, "failed to get the module kind"))?
					};
					kind.map(|kind| (kind, edge))
				},

				tg::Artifact::Symlink(_) => return Err(tg::error!("unimplemented")),
			};

			// Run the module or the executable.
			if let Some((kind, edge)) = module {
				let source = tg::module::Source::Edge(edge);
				let referent = tg::Referent::new(source, module_options);
				let module = tg::Module { kind, referent };
				let export = reference.export().unwrap_or("default").to_owned();
				tg::command::Builder::with_module(module, Some(export), std::mem::take(&mut args_))
			} else {
				let path = executable_path.or_else(|| {
					matches!(artifact, tg::Artifact::Directory(_)).then(|| "bin/run".into())
				});
				let executable = tg::command::Executable {
					artifact: Some(artifact),
					path,
				};
				tg::Command::builder().executable(executable)
			}
		},
	};
	if let Some(executable) = executable {
		command = command.executable(tg::command::Executable::try_from_data(executable)?);
		if let Some(host) = options.host.clone() {
			command = command.host(host);
		}
	} else if let Some(host) = options.host.clone() {
		command = command.host(host);
	}
	if let Some(tg::process::Stdio::Blob(blob)) = &options.stdin {
		command = command.stdin(Some(tg::Blob::with_id(blob.clone())));
	}

	command = command.args(args_);

	// Set the cwd.
	if let Some(cwd) = options.cwd {
		command = command.cwd(cwd);
	}

	// Set the env.
	let mut env = command_env.unwrap_or_default();
	for string in options.env_strings {
		let (key, value) = string
			.split_once('=')
			.ok_or_else(|| tg::error!("expected KEY=VALUE"))?;
		let key = key.to_owned();
		let value = value.to_owned().into();
		env.insert(key, value);
	}
	for string in options.env_values {
		let (key, value) = string
			.split_once('=')
			.ok_or_else(|| tg::error!("expected KEY=VALUE"))?;
		let key = key.to_owned();
		let value = value
			.parse::<tg::Value>()
			.map_err(|error| tg::error!(!error, "failed to parse the value"))?;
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
			env.insert(key, tg::command::Value::Value(value));
		}
	}
	command = command.env(env);

	// Create the command.
	let sandboxed = sandbox;
	let (command, command_stdin) = if sandboxed {
		let objects = command
			.objects()
			.into_iter()
			.map(tg::Value::Object)
			.collect();
		tg::Value::Array(objects)
			.store_with_instance(&client)
			.await?;
		let command = command.build_spawn_arg()?;
		let stdin = command.stdin.clone();
		(tg::Either::Left(command), stdin)
	} else {
		let command = command.build()?;
		let object = command.object_with_instance(&client).await?;
		let stdin = object.stdin.as_ref().map(tg::Blob::id);
		(tg::Either::Right(command), stdin)
	};

	// Determine if the network is enabled.
	let has_sandbox_arg = !options.sandbox.arg.is_empty()
		|| options.sandbox.time_to_live.time_to_live.is_some()
		|| options.sandbox.time_to_live.no_time_to_live
		|| options.sandbox.time_to_stop.time_to_stop.is_some()
		|| options.sandbox.time_to_stop.no_time_to_stop;
	let ports = options.sandbox.arg.ports.clone();
	let network = tangram_cli_sandbox::normalize_network(&options.sandbox.arg.network, ports)?;

	// Get the mounts.
	let mut mounts = Vec::new();
	for mount in &options.sandbox.arg.mounts {
		let source = tokio::fs::canonicalize(&mount.source)
			.await
			.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;
		mounts.push(tg::sandbox::Mount {
			readonly: mount.readonly,
			source,
			target: mount.target.clone(),
		});
	}
	let sandbox = if sandboxed {
		if let Some(tg::Either::Right(id)) = options.sandbox.get() {
			if has_sandbox_arg {
				return Err(tg::error!(
					"sandbox options are not supported for existing sandboxes"
				));
			}
			Some(tg::process::SandboxArg::Id(id))
		} else {
			let owner =
				tangram_cli_sandbox::resolve_owner(&client, &options.sandbox.arg.owner).await?;
			Some(tg::process::SandboxArg::Arg(
				tg::process::SandboxCreateArg {
					cpu: tangram_cli_sandbox::cpu(&options.sandbox.arg),
					hostname: options.sandbox.arg.hostname.clone(),
					location: None,
					memory: tangram_cli_sandbox::resource(
						options.sandbox.arg.memory_min,
						options.sandbox.arg.memory,
					),
					mounts,
					network,
					owner,
					storage: tangram_cli_sandbox::resource(
						options.sandbox.arg.storage_min,
						options.sandbox.arg.storage,
					),
					time_to_live: Some(options.sandbox.time_to_live.get().map_or(
						tg::process::SandboxExpiration::Disabled,
						tg::process::SandboxExpiration::After,
					)),
					time_to_stop: options.sandbox.time_to_stop.get(),
				},
			))
		}
	} else {
		None
	};

	// Get the tty.
	let tty = match (options.tty.tty.clone(), options.tty.no_tty) {
		(Some(tg::Either::Left(true)), _) => tangram_util::tty::get_controlling_tty_size()
			.map(|size| tg::process::tty::Size {
				cols: size.cols,
				rows: size.rows,
			})
			.map(|size| tg::Either::Right(tg::process::Tty { size })),
		(Some(tg::Either::Right(size)), _) => {
			let tty = tg::process::Tty { size };
			Some(tg::Either::Right(tty))
		},
		(Some(tg::Either::Left(false)), _) | (_, Some(true)) => Some(tg::Either::Left(false)),
		_ => None,
	};

	let stdin = match (options.stdin.clone(), command_stdin) {
		(None | Some(tg::process::Stdio::Null), Some(blob)) => tg::process::Stdio::Blob(blob),
		(Some(stdin), _) => stdin,
		(None, None) => tg::process::Stdio::default(),
	};

	let arg = tg::process::Arg {
		args: Vec::new(),
		cached: options.cached,
		checksum: options.checksum,
		command: Some(command),
		debug: debug.map(tg::Either::Right),
		location: location.clone(),
		name,
		public: options.public,
		retry: options.retry,
		sandbox,
		stderr: options.stderr.unwrap_or_default(),
		stdin,
		stdout: options.stdout.unwrap_or_default(),
		tty,
		wait: options.wait,
		..Default::default()
	};

	Ok(Some(InnerOutput {
		arg,
		client,
		location,
		sandboxed,
		tag: options.tag,
	}))
}

impl Options {
	/// Determine whether the process runs in a sandbox.
	pub(crate) fn sandboxed(&self) -> bool {
		match self.sandbox.get() {
			None => {
				self.cached.is_some_and(|v| v)
					|| self.checksum.is_some()
					|| !self.sandbox.arg.is_empty()
					|| self.location.get().is_some()
					|| matches!(
						self.tty.tty,
						Some(tg::Either::Left(true) | tg::Either::Right(_))
					)
			},
			Some(tg::Either::Left(true) | tg::Either::Right(_)) => true,
			Some(tg::Either::Left(false)) => false,
		}
	}
}

impl Build {
	fn into_options(self, run: &Options) -> tg::Result<Option<Options>> {
		let location =
			tangram_cli_core::location::Args::new(self.local, self.location, self.remotes);
		if !self.enabled {
			if !self.arguments.is_empty()
				|| self.cached.is_some()
				|| self.checksum.is_some()
				|| self.cwd.is_some()
				|| !self.env_strings.is_empty()
				|| !self.env_values.is_empty()
				|| self.executable.is_some()
				|| self.host.is_some()
				|| location.get().is_some()
				|| self.public
				|| self.retry
			{
				return Err(tg::error!("the --build-* flags require --build"));
			}
			return Ok(None);
		}

		let location = if location.get().is_some() {
			location
		} else {
			run.location.clone()
		};
		let arguments = self
			.arguments
			.into_iter()
			.map(|argument| match argument {
				BuildArgument::String(string) => Argument::String(string),
				BuildArgument::Value(value) => Argument::Value(value),
			})
			.collect();
		let options = Options {
			arguments,
			cached: self.cached,
			checkin: run.checkin.clone(),
			checksum: self.checksum,
			cwd: self.cwd,
			env_strings: self.env_strings,
			env_values: self.env_values,
			executable: self.executable,
			host: self.host,
			location,
			public: self.public,
			retry: self.retry,
			..Default::default()
		};

		Ok(Some(options))
	}
}

impl Debug {
	pub fn get(&self) -> Option<tg::process::Debug> {
		let mut debug = self.enabled.then(tg::process::Debug::default);
		if let Some(addr) = self.addr {
			debug.get_or_insert_with(tg::process::Debug::default).addr = Some(addr);
		}
		if let Some(mode) = self.mode {
			debug.get_or_insert_with(tg::process::Debug::default).mode = mode;
		}
		if let Some(addr) = self.inspect {
			let debug = debug.get_or_insert_with(tg::process::Debug::default);
			debug.addr = Some(addr);
			debug.mode = tg::process::debug::Mode::Normal;
		}
		if let Some(addr) = self.inspect_brk {
			let debug = debug.get_or_insert_with(tg::process::Debug::default);
			debug.addr = Some(addr);
			debug.mode = tg::process::debug::Mode::Break;
		}
		if let Some(addr) = self.inspect_wait {
			let debug = debug.get_or_insert_with(tg::process::Debug::default);
			debug.addr = Some(addr);
			debug.mode = tg::process::debug::Mode::Wait;
		}
		debug
	}
}

impl Sandbox {
	#[must_use]
	pub fn new(sandbox: Option<tg::Either<bool, tg::sandbox::Id>>) -> Self {
		Self {
			arg: tangram_cli_sandbox::Options::default(),
			disabled: None,
			time_to_live: TimeToLive::default(),
			time_to_stop: TimeToStop::default(),
			value: sandbox,
		}
	}

	#[must_use]
	pub fn get(&self) -> Option<tg::Either<bool, tg::sandbox::Id>> {
		self.value
			.clone()
			.or(self.disabled.map(|v| tg::Either::Left(!v)))
	}

	pub fn set(&mut self, sandbox: Option<tg::Either<bool, tg::sandbox::Id>>) {
		self.value = sandbox;
		self.disabled = None;
	}
}

impl TimeToLive {
	fn get(&self) -> Option<Duration> {
		if self.no_time_to_live {
			None
		} else {
			self.time_to_live.or(Some(Duration::ZERO))
		}
	}
}

impl TimeToStop {
	fn get(&self) -> Option<Duration> {
		if self.no_time_to_stop {
			None
		} else {
			self.time_to_stop
		}
	}
}

impl Tty {
	#[must_use]
	pub fn new_disabled() -> Self {
		Self {
			no_tty: Some(true),
			tty: None,
		}
	}
}

fn parse_inspect_addr(s: &str) -> Result<std::net::SocketAddr, String> {
	if let Ok(addr) = s.parse() {
		return Ok(addr);
	}
	if let Ok(port) = s.parse() {
		return Ok(std::net::SocketAddr::new(
			std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
			port,
		));
	}
	s.to_socket_addrs()
		.map_err(|_| format!("invalid inspect address `{s}`"))?
		.next()
		.ok_or_else(|| format!("invalid inspect address `{s}`"))
}
