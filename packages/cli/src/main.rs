#![recursion_limit = "256"]

use {
	futures::FutureExt as _, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage,
};

// Include the FoundationDB native library search path.
#[cfg(feature = "foundationdb")]
use tangram_fdb as _;

#[cfg(test)]
mod tests;

// A detached mount must be restored at its original address.
#[cfg(all(target_os = "linux", feature = "tsrs"))]
const _: () = {
	let mut arenas = tangram_cli_server::ARENA_RANGES;
	while let [arena, rest @ ..] = arenas {
		let mut buffers: &[_] = &tangram_vfs::fuse::BUFFER_RANGES;
		while let [buffer, tail @ ..] = buffers {
			assert!(
				arena.end <= buffer.start || buffer.end <= arena.start,
				"the tsrs arena overlaps a FUSE buffer range"
			);
			buffers = tail;
		}
		arenas = rest;
	}
};

#[derive(Debug, usage::Cli)]
#[usage(
	about = "Tangram is a build system and package manager.",
	after_help = "Run a process directly with tg <reference> [args]...",
	arg_required_else_help = true,
	bin = "tangram",
	completion,
	default_subcommand = "run",
	default_subcommand_flags,
	disable_help_subcommand = true,
	logo = include_str!("../packages/core/src/tangram.ascii"),
	unknown_flags = "error",
	version = version(),
	version_spec = "0.0.0",
	view("tgx", root = "run", globals),
)]
struct Args {
	#[usage(subcommand)]
	command: Command,

	#[usage(flatten)]
	global: tangram_cli_core::Args,
}

#[derive(Debug, usage::Subcommands)]
enum Command {
	Archive(tangram_cli_archive::Args),

	Availability(tangram_cli_availability::Args),

	#[usage(visible_alias = "b")]
	Build(tangram_cli_process::build::Args),

	#[usage(hide)]
	Builtin(tangram_cli_builtin::Args),

	Bundle(tangram_cli_bundle::Args),

	Cancel(tangram_cli_process::cancel::Args),

	Check(tangram_cli_check::Args),

	#[usage(hide)]
	Checkpoint(tangram_cli_checkpoint::Args),

	#[usage(visible_alias = "ci")]
	Checkin(tangram_cli_checkin::Args),

	#[usage(visible_alias = "co")]
	Checkout(tangram_cli_checkout::Args),

	Checksum(tangram_cli_checksum::Args),

	Clean(tangram_cli_clean::Args),

	#[usage(hide)]
	Clock(tangram_cli_clock::Args),

	Compress(tangram_cli_compress::Args),

	Decompress(tangram_cli_decompress::Args),

	#[usage(visible_alias = "doc")]
	Document(tangram_cli_document::Args),

	Download(tangram_cli_download::Args),

	#[usage(visible_alias = "env")]
	Environment(tangram_cli_shell::environment::Args),

	Exec(tangram_cli_process::exec::Args),

	Extract(tangram_cli_extract::Args),

	Format(tangram_cli_format::Args),

	Get(tangram_cli_get::Args),

	Grant(tangram_cli_grants::Args),

	Group(tangram_cli_group::Args),

	Health(tangram_cli_health::Args),

	#[usage(hide)]
	Id(tangram_cli_id::Args),

	Index(tangram_cli_index::Args),

	Init(tangram_cli_init::Args),

	Interface(tangram_cli_interface::Args),

	#[usage(visible_alias = "ls")]
	List(tangram_cli_list::Args),

	Login(tangram_cli_user::login::Args),

	Log(tangram_cli_process::stdio::read::Args),

	Logout(tangram_cli_user::logout::Args),

	Lsp(tangram_cli_lsp::Args),

	Match(tangram_cli_match::Args),

	Metadata(tangram_cli_metadata::Args),

	New(tangram_cli_new::Args),

	#[usage(visible_alias = "obj")]
	Object(tangram_cli_object::Args),

	#[usage(visible_alias = "org")]
	Organization(tangram_cli_organization::Args),

	Outdated(tangram_cli_outdated::Args),

	Output(tangram_cli_process::output::Args),

	#[usage(visible_alias = "pcs")]
	Process(tangram_cli_process::Args),

	Ps(tangram_cli_process::list::Args),

	Publish(tangram_cli_publish::Args),

	Pull(tangram_cli_pull::Args),

	Push(tangram_cli_push::Args),

	#[usage(visible_alias = "add")]
	Put(tangram_cli_put::Args),

	#[usage(visible_alias = "cat")]
	Read(tangram_cli_read::Args),

	Remote(tangram_cli_remote::Args),

	Resolve(tangram_cli_get::resolve::Args),

	Revoke(tangram_cli_grants::revoke::Args),

	#[cfg(any(feature = "quickjs", feature = "v8"))]
	Repl(tangram_cli_repl::Args),

	#[usage(visible_alias = "r")]
	Run(tangram_cli_process::run::Args),

	Runner(tangram_cli_runner::Args),

	#[usage(visible_alias = "sbx")]
	Sandbox(tangram_cli_sandbox::Args),

	Secret(tangram_cli_secret::Args),

	#[usage(name = "self")]
	Self_(tangram_cli_tangram::Args),

	Shell(tangram_cli_shell::Args),

	Serve(tangram_cli_server::run::Args),

	Server(tangram_cli_server::Args),

	#[usage(visible_alias = "kill")]
	Signal(tangram_cli_process::signal::Args),

	Spawn(tangram_cli_process::spawn::Args),

	Tag(tangram_cli_tag::Args),

	Token(tangram_cli_token::Args),

	Touch(tangram_cli_touch::Args),

	#[usage(hide)]
	Tree(tangram_cli_tree::Args),

	Update(tangram_cli_update::Args),

	User(tangram_cli_user::Args),

	Usage(tangram_cli_usage::Args),

	View(tangram_cli_view::Args),

	Wait(tangram_cli_wait::Args),

	Watch(tangram_cli_watch::Args),

	Whoami(tangram_cli_whoami::Args),

	Write(tangram_cli_write::Args),
}

fn main() -> std::process::ExitCode {
	// Parse the args.
	let mut args = Args::parse();

	// Reserve the arena before creating a runtime or initializing other libraries.
	let server = matches!(
		&args.command,
		Command::Serve(_)
			| Command::Server(tangram_cli_server::Args {
				command: tangram_cli_server::Command::Run(_),
				..
			})
	);
	if server && let Err(error) = tangram_cli_server::initialize_tsrs() {
		Cli::print_error_basic(error, false);
		return std::process::ExitCode::FAILURE;
	}

	// Apply the command defaults and environment.
	if let Command::Run(run) = &mut args.command
		&& let Some(program) = std::env::args_os().next()
		&& usage::argv::spec::view_for_program(Args::spec(), &program)
			.is_some_and(|view| view.id == "tgx")
	{
		run.options.spawn.build = true;
	}
	if let Err(error) = args.global.apply_env() {
		Cli::print_error_basic(error, false);
		return std::process::ExitCode::FAILURE;
	}

	// Take the notify socket from the environment, so that the server's child processes do not inherit it.
	if let Command::Serve(serve_args)
	| Command::Server(tangram_cli_server::Args {
		command: tangram_cli_server::Command::Run(serve_args),
		..
	}) = &mut args.command
	{
		serve_args.notify_socket =
			std::env::var_os("NOTIFY_SOCKET").filter(|socket| !socket.is_empty());
		// SAFETY: The process is single-threaded here, because no runtime has been created and no thread has been spawned.
		unsafe { std::env::remove_var("NOTIFY_SOCKET") };
	}

	// Run native sandbox commands before initializing the runtime.
	let result = match args.command {
		#[cfg(target_os = "linux")]
		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Configure(args),
		}) => tangram_cli_sandbox::configure::run(args),
		#[cfg(target_os = "linux")]
		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Init(args),
		}) if args.in_process => tangram_cli_sandbox::init::run(args),
		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Run(args),
		}) => tangram_cli_sandbox::run::run(args),
		#[cfg(target_os = "linux")]
		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Unshare(args),
		}) => tangram_cli_sandbox::unshare::run(&args),
		command => {
			let runtime = tokio::runtime::Builder::new_current_thread()
				.enable_all()
				.build()
				.unwrap();
			let exit = runtime.block_on(main_inner(args.global, command, server));
			drop(runtime);

			// Stop the network after the server and its runtime have dropped their database handles.
			#[cfg(feature = "foundationdb")]
			if server && let Err(error) = foundationdb::api::stop_network() {
				let error = tg::error!(!error, "failed to stop the foundationdb network");
				Cli::print_error_basic(error, false);
				return std::process::ExitCode::FAILURE;
			}

			return exit;
		},
	};

	match result {
		Ok(exit) => exit,
		Err(error) => {
			Cli::print_error_basic(error, false);
			std::process::ExitCode::FAILURE
		},
	}
}

async fn main_inner(
	args: tangram_cli_core::Args,
	command: Command,
	server: bool,
) -> std::process::ExitCode {
	// Create the CLI.
	let mut cli = Cli::new(args, version());

	// Handle internal commands.
	let command = match command {
		Command::Builtin(command_args) => {
			#[cfg(feature = "v8")]
			if let tangram_cli_builtin::Command::JavaScript(args) = &command_args.command
				&& (args.engine.is_auto() || args.engine.is_v_8())
			{
				tangram_cli_builtin::javascript::initialize_v8(0);
			}
			let result = tangram_cli_builtin::run(&mut cli, command_args).await;
			return finish_internal_command(&cli, result);
		},

		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Serve(command_args),
			..
		}) => {
			Cli::initialize_tracing(None, cli.args.tracing.as_ref(), None);
			let result = tangram_cli_sandbox::serve::run(command_args).await;
			return finish_internal_command(&cli, result);
		},

		Command::Sandbox(tangram_cli_sandbox::Args {
			command: tangram_cli_sandbox::Command::Init(command_args),
		}) => {
			Cli::initialize_tracing(None, cli.args.tracing.as_ref(), None);
			let result = tangram_cli_sandbox::init::run(command_args).map(|exit| {
				cli.exit = Some(exit);
			});
			return finish_internal_command(&cli, result);
		},

		command => command,
	};

	// Override args from the serve args.
	if let Command::Serve(serve_args)
	| Command::Server(tangram_cli_server::Args {
		command: tangram_cli_server::Command::Run(serve_args),
		..
	}) = &command
	{
		if let Some(config) = serve_args.config.clone() {
			cli.args.config = Some(config);
		}
		if let Some(directory) = serve_args.directory.clone() {
			cli.args.directory = Some(directory);
		}
		cli.args.remotes.overlay(&serve_args.remotes);
		if let Some(tracing) = serve_args.tracing.clone() {
			cli.args.tracing = Some(tracing);
		}
		if let Some(url) = serve_args.url.clone() {
			cli.args.url = Some(url);
		}
	}

	// Read the config.
	cli.config = match Cli::try_read_config(cli.args.config.as_deref()) {
		Ok(config) => config,
		Err(error) => {
			Cli::print_error_message("an error occurred");
			Cli::print_error_basic(error, false);
			return std::process::ExitCode::FAILURE;
		},
	};

	// Redirect the server's output to its log.
	if let Command::Serve(serve_args)
	| Command::Server(tangram_cli_server::Args {
		command: tangram_cli_server::Command::Run(serve_args),
		..
	}) = &command
	{
		let access = serve_args
			.access
			.unwrap_or_else(|| cli.server_config().access);
		if let Err(error) = cli.initialize_server_log(serve_args.log, access) {
			Cli::print_error_message("an error occurred");
			Cli::print_error_basic(error, false);
			return std::process::ExitCode::FAILURE;
		}
	}

	// Set the file descriptor limit.
	if server {
		Cli::set_file_descriptor_limit()
			.inspect_err(|_| {
				if !cli.args.quiet.get() {
					Cli::print_warning_message("failed to set the file descriptor limit");
				}
			})
			.ok();
	}

	// Initialize FoundationDB.
	#[cfg(feature = "foundationdb")]
	if server
		&& cli
			.config
			.as_ref()
			.and_then(|config| config.index.as_ref())
			.is_some_and(|index| matches!(index, tangram_cli_core::config::Index::Fdb(_)))
		&& let Err(error) = foundationdb::boot()
	{
		let error = tg::error!(!error, "failed to initialize foundationdb");
		Cli::print_error_message("an error occurred");
		Cli::print_error_basic(error, false);
		return std::process::ExitCode::FAILURE;
	}

	// Initialize miette.
	Cli::initialize_miette();

	// Initialize Rustls.
	let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

	// Initialize V8.
	#[cfg(feature = "v8")]
	let initialize_v8 = server || {
		#[cfg(feature = "v8")]
		{
			match &command {
				Command::Builtin(tangram_cli_builtin::Args {
					command: tangram_cli_builtin::Command::JavaScript(args),
				}) => args.engine.is_auto() || args.engine.is_v_8(),
				Command::Repl(args) => args.engine.is_auto() || args.engine.is_v_8(),
				_ => false,
			}
		}
		#[cfg(not(feature = "v8"))]
		{
			false
		}
	};
	#[cfg(feature = "v8")]
	if initialize_v8 {
		let thread_pool_size = cli
			.config
			.as_ref()
			.and_then(|config| config.v8_thread_pool_size)
			.unwrap_or(0);
		tangram_cli_builtin::javascript::initialize_v8(thread_pool_size);
	}

	// Initialize telemetry and tracing.
	let telemetry = Cli::initialize_telemetry(cli.config.as_ref());
	Cli::initialize_tracing(
		cli.config.as_ref(),
		cli.args.tracing.as_ref(),
		telemetry.as_ref(),
	);

	// Run the command.
	let result = run(&mut cli, command).await;

	// Handle the result.
	let exit = match result {
		Ok(()) => cli.exit.unwrap_or_default(),
		Err(error) => {
			Cli::print_error_message("an error occurred");

			cli.print_error(error).await;
			cli.exit.unwrap_or(std::process::ExitCode::FAILURE)
		},
	};

	// Drop the client.
	if let Some(client) = cli.client.take() {
		client.disconnect().await;
	}

	// Shut down telemetry.
	if let Some(telemetry) = telemetry {
		telemetry.shutdown().await;
	}

	exit
}

fn finish_internal_command(cli: &Cli, result: tg::Result<()>) -> std::process::ExitCode {
	match result {
		Ok(()) => cli.exit.unwrap_or_default(),
		Err(error) => {
			let internal = Cli::try_read_config(cli.args.config.as_deref())
				.ok()
				.flatten()
				.and_then(|config| config.error)
				.and_then(|error| error.internal_locations)
				.unwrap_or(false);
			Cli::print_error_basic(error, internal);
			std::process::ExitCode::FAILURE
		},
	}
}

// Run the command.
async fn run(cli: &mut Cli, command: Command) -> tg::Result<()> {
	match command {
		Command::Archive(args) => tangram_cli_archive::run(cli, args).boxed_local().await,

		Command::Availability(args) => tangram_cli_availability::run(cli, args).boxed_local().await,

		Command::Build(args) => {
			tangram_cli_process::build::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Builtin(args) => tangram_cli_builtin::run(cli, args).boxed_local().await,

		Command::Bundle(args) => tangram_cli_bundle::run(cli, args).boxed_local().await,

		Command::Cancel(args) => {
			tangram_cli_process::cancel::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Check(args) => tangram_cli_check::run(cli, args).boxed_local().await,

		Command::Checkpoint(args) => tangram_cli_checkpoint::run(cli, args).boxed_local().await,

		Command::Checkin(args) => tangram_cli_checkin::run(cli, args).boxed_local().await,

		Command::Checkout(args) => tangram_cli_checkout::run(cli, args).boxed_local().await,

		Command::Checksum(args) => tangram_cli_checksum::run(cli, args).boxed_local().await,

		Command::Clean(args) => tangram_cli_clean::run(cli, args).boxed_local().await,

		Command::Clock(args) => tangram_cli_clock::run(cli, args).boxed_local().await,

		Command::Compress(args) => tangram_cli_compress::run(cli, args).boxed_local().await,

		Command::Decompress(args) => tangram_cli_decompress::run(cli, args).boxed_local().await,

		Command::Document(args) => tangram_cli_document::run(cli, args).boxed_local().await,

		Command::Download(args) => tangram_cli_download::run(cli, args).boxed_local().await,

		Command::Environment(args) => {
			tangram_cli_shell::environment::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Exec(args) => {
			tangram_cli_process::exec::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Extract(args) => tangram_cli_extract::run(cli, args).boxed_local().await,

		Command::Format(args) => tangram_cli_format::run(cli, args).boxed_local().await,

		Command::Get(args) => tangram_cli_get::run(cli, args).boxed_local().await,

		Command::Grant(args) => tangram_cli_grants::run(cli, args).boxed_local().await,

		Command::Group(args) => tangram_cli_group::run(cli, args).boxed_local().await,

		Command::Health(args) => tangram_cli_health::run(cli, args).boxed_local().await,

		Command::Id(args) => tangram_cli_id::run(args).boxed_local().await,

		Command::Index(args) => tangram_cli_index::run(cli, args).boxed_local().await,

		Command::Init(args) => tangram_cli_init::run(args).boxed_local().await,

		Command::Interface(args) => tangram_cli_interface::run(cli, args).boxed_local().await,

		Command::List(args) => tangram_cli_list::run(cli, args).boxed_local().await,

		Command::Login(args) => tangram_cli_user::login::run(cli, args).boxed_local().await,

		Command::Log(args) => {
			tangram_cli_process::stdio::read::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Logout(args) => tangram_cli_user::logout::run(cli, args).boxed_local().await,

		Command::Lsp(args) => tangram_cli_lsp::run(cli, args).boxed_local().await,

		Command::Match(args) => tangram_cli_match::run(cli, args).boxed_local().await,

		Command::Metadata(args) => tangram_cli_metadata::run(cli, args).boxed_local().await,

		Command::New(args) => tangram_cli_new::run(args).boxed_local().await,

		Command::Object(args) => tangram_cli_object::run(cli, args).boxed_local().await,

		Command::Organization(args) => tangram_cli_organization::run(cli, args).boxed_local().await,

		Command::Outdated(args) => tangram_cli_outdated::run(cli, args).boxed_local().await,

		Command::Output(args) => {
			tangram_cli_process::output::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Process(args) => tangram_cli_process::run(cli, args).boxed_local().await,

		Command::Ps(args) => {
			tangram_cli_process::list::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Publish(args) => tangram_cli_publish::run(cli, args).boxed_local().await,

		Command::Pull(args) => tangram_cli_pull::run(cli, args).boxed_local().await,

		Command::Push(args) => tangram_cli_push::run(cli, args).boxed_local().await,

		Command::Put(args) => tangram_cli_put::run(cli, args).boxed_local().await,

		Command::Read(args) => tangram_cli_read::run(cli, args).boxed_local().await,

		Command::Remote(args) => tangram_cli_remote::run(cli, args).boxed_local().await,

		Command::Resolve(args) => tangram_cli_get::resolve::run(cli, args).boxed_local().await,

		Command::Revoke(args) => {
			tangram_cli_grants::revoke::run(cli, args)
				.boxed_local()
				.await
		},

		#[cfg(any(feature = "quickjs", feature = "v8"))]
		Command::Repl(args) => tangram_cli_repl::run(cli, args).boxed_local().await,

		Command::Run(args) => tangram_cli_process::run::run(cli, args).boxed_local().await,

		Command::Runner(args) => tangram_cli_runner::run(cli, args).boxed_local().await,

		Command::Sandbox(args) => tangram_cli_sandbox::run(cli, args).boxed_local().await,

		Command::Secret(args) => tangram_cli_secret::run(cli, args).boxed_local().await,

		Command::Self_(args) => tangram_cli_tangram::run(args).boxed_local().await,

		Command::Shell(args) => {
			tangram_cli_shell::run(args, |shell| {
				let mut script = Args::completion_script(shell);
				script.push_str(&Args::completion_script_for_alias("tg", shell));
				script
			})
			.boxed_local()
			.await
		},

		Command::Serve(args) => tangram_cli_server::run::run(cli, args).boxed_local().await,

		Command::Server(args) => tangram_cli_server::run(cli, args).boxed_local().await,

		Command::Signal(args) => {
			tangram_cli_process::signal::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Spawn(args) => {
			tangram_cli_process::spawn::run(cli, args)
				.boxed_local()
				.await
		},

		Command::Tag(args) => tangram_cli_tag::run(cli, args).boxed_local().await,

		Command::Touch(args) => tangram_cli_touch::run(cli, args).boxed_local().await,

		Command::Tree(args) => tangram_cli_tree::run(cli, args).boxed_local().await,

		Command::Update(args) => tangram_cli_update::run(cli, args).boxed_local().await,

		Command::Token(args) => tangram_cli_token::run(cli, args).boxed_local().await,
		Command::User(args) => tangram_cli_user::run(cli, args).boxed_local().await,

		Command::Usage(args) => tangram_cli_usage::run(cli, args).boxed_local().await,

		Command::View(args) => tangram_cli_view::run(cli, args).boxed_local().await,

		Command::Wait(args) => tangram_cli_wait::run(cli, args).boxed_local().await,

		Command::Watch(args) => tangram_cli_watch::run(cli, args).boxed_local().await,

		Command::Whoami(args) => tangram_cli_whoami::run(cli, args).boxed_local().await,

		Command::Write(args) => tangram_cli_write::run(cli, args).boxed_local().await,
	}
}

// Get the version with the commit hash, which only this crate reads, so that a change to the commit hash recompiles only this crate.
fn version() -> String {
	tangram_cli_core::version(option_env!("TANGRAM_CLI_COMMIT_HASH"))
}
