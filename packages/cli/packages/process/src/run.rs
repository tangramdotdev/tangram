use {
	std::path::PathBuf,
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tokio::signal::unix::{Signal, SignalKind, signal},
};

const DEFAULT_CHECKOUT_VALUE: &str = "\0";

/// Spawn and await a process.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub options: Options,

	/// The reference to the command, artifact, or process.
	#[arg(index = 1, value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Set arguments.
	#[arg(index = 2, trailing_var_arg = true)]
	pub trailing: Vec<String>,
}

#[derive(Clone, Debug, Default, clap::Args)]
#[group(skip)]
pub struct Options {
	/// Whether to check out the output.
	#[arg(
		default_missing_value = DEFAULT_CHECKOUT_VALUE,
		id = "run.checkout",
		long = "checkout",
		num_args = 0..=1,
		require_equals = true,
		short = 'c',
		value_name = "PATH",
		value_parser = checkout_parser(),
	)]
	pub checkout: Option<Checkout>,

	/// Whether to overwrite an existing file system object at the path.
	#[arg(
		id = "run.checkout_force",
		long = "checkout-force",
		requires = "run.checkout"
	)]
	pub checkout_force: bool,

	/// If this flag is set, then exit immediately instead of waiting for the process to finish.
	#[arg(id = "run.detach", long = "detach", short = 'd')]
	pub detach: bool,

	/// Echo the process's logged stdout and stderr to stdout and stderr while waiting for the process to finish.
	#[arg(conflicts_with = "run.detach", id = "run.echo", long = "echo")]
	pub echo: bool,

	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[command(flatten)]
	pub spawn: crate::spawn::Options,

	/// Print the full spawn output instead of just the process ID.
	#[arg(id = "run.verbose", long = "verbose", short = 'v')]
	pub verbose: bool,

	/// The view to display if the process's stdio is not attached.
	#[arg(id = "run.view", long = "view", value_name = "VIEW")]
	pub view: Option<View>,
}

#[derive(Clone, Debug)]
pub enum Checkout {
	Default,
	Path(PathBuf),
}

#[derive(
	Clone,
	Copy,
	Debug,
	clap::ValueEnum,
	derive_more::IsVariant,
	serde::Deserialize,
	serde::Serialize,
)]
#[serde(rename_all = "snake_case")]
pub enum View {
	None,
	Inline,
	Fullscreen,
}

/// The signals that tg run handles.
struct Signals {
	alarm: Signal,
	hangup: Signal,
	interrupt: Signal,
	quit: Signal,
	terminate: Signal,
	user_defined1: Signal,
	user_defined2: Signal,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let checkout = args.options.checkout.is_some();
	let detach = args.options.detach;
	let print = args.options.print.clone();
	let verbose = args.options.verbose;

	// Run.
	let output = run_inner(cli, args).await?;

	// Print the output.
	if detach && !verbose {
		let string = output
			.try_unwrap_string()
			.ok()
			.ok_or_else(|| tg::error!("expected a string"))?;
		let referent = string
			.parse::<tg::Referent<tg::Either<u32, tg::process::Id>>>()
			.map_err(|error| tg::error!(!error, "failed to parse the process referent"))?;
		Cli::print_referent(&referent, &print);
	} else if checkout {
		Cli::print_display(output);
	} else if (detach && verbose) || !output.is_null() {
		cli.print_value(&output, print, None).await?;
	}

	Ok(())
}

pub(crate) async fn run_inner(cli: &mut Cli, args: Args) -> tg::Result<tg::Value> {
	let client = cli.client().await?;

	let Args {
		mut options,
		reference,
		trailing,
	} = args;

	// If detach is set, then set stdio if necessary.
	if options.detach {
		match options.spawn.stdin {
			None => {
				options.spawn.stdin = Some(tg::process::Stdio::Null);
			},
			Some(tg::process::Stdio::Null) => (),
			Some(_) => {
				return Err(tg::error!("invalid stdin with detach"));
			},
		}
		match options.spawn.stdout {
			None => {
				options.spawn.stdout = Some(tg::process::Stdio::Log);
			},
			Some(tg::process::Stdio::Null | tg::process::Stdio::Log) => (),
			Some(_) => {
				return Err(tg::error!("invalid stdout with detach"));
			},
		}
		match options.spawn.stderr {
			None => {
				options.spawn.stderr = Some(tg::process::Stdio::Log);
			},
			Some(tg::process::Stdio::Null | tg::process::Stdio::Log) => (),
			Some(_) => {
				return Err(tg::error!("invalid stderr with detach"));
			},
		}
	}

	// Get the logged streams to echo, which a view cannot display alongside.
	let echo = if options.echo {
		if matches!(options.view, Some(View::Fullscreen | View::Inline)) {
			return Err(tg::error!("cannot echo the process's stdio with a view"));
		}
		[
			(
				tg::process::stdio::Stream::Stdout,
				options.spawn.stdout.as_ref(),
			),
			(
				tg::process::stdio::Stream::Stderr,
				options.spawn.stderr.as_ref(),
			),
		]
		.into_iter()
		.filter_map(|(stream, stdio)| {
			matches!(stdio, Some(tg::process::Stdio::Log)).then_some(stream)
		})
		.collect()
	} else {
		Vec::new()
	};

	// Determine the connection mode.
	let mode = if options.detach {
		tg::process::attach::Mode::Spawn
	} else {
		tg::process::attach::Mode::Run
	};

	// Install the signal handlers before spawning a sandboxed process that this run awaits without a viewer, because the process does not receive the signals that are sent to tg run.
	let mut signals = if !options.detach
		&& options.spawn.sandboxed()
		&& matches!(options.view, None | Some(View::None))
	{
		Some(Signals::new()?)
	} else {
		None
	};

	// Spawn the process. After a signal, finish spawning so that the signal can be forwarded or the lease released, and terminate with the signal if the spawn fails or another signal arrives.
	let print = (!options.detach).then(|| options.print.clone());
	let mut spawn_signal = None;
	let process = {
		let mut spawn_future = Box::pin(crate::spawn::spawn(
			cli,
			options.spawn,
			reference,
			trailing,
			print,
			mode,
		));
		match &mut signals {
			Some(signals) => tokio::select! {
				result = &mut spawn_future => result?,
				signal = signals.recv() => {
					let signal = signal?;
					spawn_signal = Some(signal);
					tokio::select! {
						result = spawn_future => result.unwrap_or_else(|error| {
							tracing::warn!(?error, "failed to spawn the process");
							terminate_with_signal(signal)
						}),
						received = signals.recv() => terminate_with_signal(received?),
					}
				},
			},
			None => spawn_future.await?,
		}
	};

	// If the detach flag is set, then return the process referent.
	if options.detach {
		process.node().detach().await?;
		if options.verbose {
			let output = tg::process::spawn::Output {
				cached: process.node().cached().unwrap_or(false),
				command: None,
				lease: process.node().lease().copied(),
				location: process
					.node()
					.location()
					.and_then(|location| location.to_location()),
				outcome: process.node().outcome_data(),
				process: process.node().id().cloned(),
				tokens: process.node().tokens(),
			};
			let value = serde_json::to_value(output)
				.map_err(|error| tg::error!(!error, "failed to serialize the output"))?
				.into();
			return Ok(value);
		}
		return Ok(process.node().to_referent().to_string().into());
	}

	// Spawn the view task if necessary.
	let (view_task, view_receiver, view_ready_receiver) = match options.view {
		None | Some(View::None) => (None, None, None),
		Some(view) => {
			let (exit_sender, exit_receiver) = tokio::sync::oneshot::channel();
			let (view_sender, view_receiver) = tokio::sync::oneshot::channel();
			let (view_ready_sender, view_ready_receiver) = tokio::sync::oneshot::channel();
			let client = client.clone();
			let root = process.clone().map(tangram_cli_viewer::Item::Process);
			let config = cli.viewer_config();
			let task = Task::spawn_blocking(move |stop| -> tg::Result<()> {
				let local_set = tokio::task::LocalSet::new();
				let runtime = tokio::runtime::Builder::new_current_thread()
					.enable_all()
					.build()
					.map_err(|error| tg::error!(!error, "failed to create the tokio runtime"))?;
				let _exit_sender = exit_sender;
				let outcome = local_set.block_on(&runtime, async move {
					let viewer_options = tangram_cli_viewer::Options {
						collapse_process_children: true,
						config,
						depth: None,
						expand_groups: false,
						expand_metadata: false,
						expand_objects: false,
						expand_organizations: false,
						expand_processes: true,
						expand_sandboxes: false,
						expand_tags: false,
						expand_users: false,
						expand_values: false,
						show_process_commands: false,
					};
					let mut viewer = tangram_cli_viewer::Viewer::new(
						&client,
						root,
						exit_receiver,
						viewer_options,
					)?;
					view_ready_sender.send(()).ok();
					let outcome = match view {
						View::Fullscreen => viewer.run_fullscreen(stop, true).await?,
						View::Inline => viewer.run_inline(stop, false).await?,
						View::None => unreachable!(),
					};

					Ok::<_, tg::Error>(outcome)
				})?;
				view_sender.send(outcome).ok();

				Ok(())
			});
			(Some(task), Some(view_receiver), Some(view_ready_receiver))
		},
	};
	if let Some(view_ready_receiver) = view_ready_receiver {
		view_ready_receiver.await.ok();
	}

	// Echo the logged streams while awaiting the process.
	let echo_task = (!echo.is_empty()).then(|| {
		let client = client.clone();
		let process = process.node().clone();
		tokio::spawn(async move { process.echo_with_instance(&client, echo).await })
	});

	// Await the process or a request to exit from the viewer.
	let mut wait_future = Box::pin(
		process
			.node()
			.wait_with_instance(&client, tg::process::wait::Options::default()),
	);
	let outcome = if let Some(mut view_receiver) = view_receiver {
		tokio::select! {
			result = &mut wait_future => result,
			result = &mut view_receiver => {
				match result {
					Err(_) | Ok(tangram_cli_viewer::Outcome::Finished) => wait_future.await,
					Ok(outcome) => {
						if let Some(view_task) = view_task {
							stop_view_task(view_task).await;
						}

						// Cancel the process and wait for it to stop, and terminate at once on a signal.
						let mut signals = Signals::new()?;
						tokio::select! {
							() = cancel_process(&client, process.node(), &mut wait_future) => (),
							signal = signals.recv() => terminate_with_signal(signal?),
						}
						terminate_on_signal(signals);

						match outcome {
							tangram_cli_viewer::Outcome::Finished => unreachable!(),
							tangram_cli_viewer::Outcome::Interrupt => {
								cli.exit.replace(130.into());
							},
							tangram_cli_viewer::Outcome::Quit => (),
							tangram_cli_viewer::Outcome::Terminate => {
								cli.exit.replace(143.into());
							},
						}
						return Ok(tg::Value::Null);
					},
				}
			},
		}
	} else if let Some(mut signals) = signals {
		// Await the process while handling each signal, starting with one that arrived while spawning the process.
		let mut signal = spawn_signal;
		let result = loop {
			if let Some(signal) = signal.take() {
				let released = tokio::select! {
					result = &mut wait_future => break result,
					result = signal_process(&client, process.node(), signal) => result,
				};
				let released = released.unwrap_or_else(|error| {
					tracing::warn!(?error, "failed to handle the signal");
					false
				});

				// If the lease is released, then exit with the code for the signal without awaiting the process.
				if released {
					terminate_on_signal(signals);
					if let Some(echo_task) = echo_task {
						echo_task.abort();
					}
					cli.exit.replace((128 + signal as u8).into());
					return Ok(tg::Value::Null);
				}
			}
			tokio::select! {
				result = &mut wait_future => break result,
				received = signals.recv() => {
					signal.replace(received?);
				},
			}
		};
		terminate_on_signal(signals);

		result
	} else {
		wait_future.await
	}
	.map_err(|error| tg::error!(!error, "failed to await the process"));

	// Stop and await the view task before handling a wait error, so that the viewer cannot keep the CLI running.
	if let Some(view_task) = view_task {
		stop_view_task(view_task).await;
	}

	// Finish echoing the logged streams, which end when the process finishes, before handling the outcome.
	if let Some(echo_task) = echo_task {
		echo_task
			.await
			.map_err(|error| tg::error!(!error, "the echo task panicked"))?
			.map_err(|error| tg::error!(!error, "failed to echo the process stdio"))?;
	}
	let outcome = outcome?;

	// If verbose, return the outcome.
	if options.verbose {
		let data = outcome.to_data();
		let value = serde_json::to_value(&data)
			.map_err(|error| tg::error!(!error, "failed to serialize the outcome"))?
			.into();
		return Ok(value);
	}

	// Set the exit.
	if outcome.exit != 0 {
		cli.exit.replace(outcome.exit.into());
	}

	// Handle an error.
	if let Some(error) = outcome.error {
		let error_options = error.to_referent().options;
		let error = error
			.to_data_or_id()
			.map_left(|data| {
				Box::new(tg::error::Object::try_from_data(data).unwrap_or_else(|_| {
					tg::error::Object {
						message: Some("invalid error".to_owned()),
						..Default::default()
					}
				}))
			})
			.map_right(|id| Box::new(tg::Error::with_id(id)));
		let mut source = process.clone().map(|_| error);
		source.options.location = error_options.location;
		source.options.tokens = error_options.tokens;
		let error = tg::Error::with_object(tg::error::Object {
			message: Some("the process failed".to_owned()),
			source: Some(source),
			values: [("id".to_owned(), process.node().id().to_string())].into(),
			..Default::default()
		});
		return Err(error);
	}

	// Handle non-zero exit.
	if outcome.exit >= 1 && outcome.exit < 128 {
		return Err(tg::error!("the process exited with code {}", outcome.exit));
	}
	if outcome.exit >= 128 {
		return Err(tg::error!(
			"the process exited with signal {}",
			outcome.exit - 128
		));
	}

	// Get the output.
	let output = outcome.output.unwrap_or(tg::Value::Null);

	// Check out the output if requested.
	if let Some(checkout) = options.checkout.clone() {
		let artifact: tg::Artifact = output
			.try_into()
			.map_err(|_| tg::error!("expected an artifact"))?;
		let path = if let Checkout::Path(path) = checkout {
			let path = tangram_util::fs::canonicalize_parent(path)
				.await
				.map_err(|error| tg::error!(!error, "failed to canonicalize the path"))?;
			Some(path)
		} else {
			None
		};
		let id = artifact.id();
		let options = tg::checkout::Options {
			dependencies: true,
			extension: None,
			force: options.checkout_force,
			lock: None,
			path,
		};
		let stream = artifact
			.checkout_with_instance(&client, options)
			.await
			.map_err(
				|error| tg::error!(!error, artifact = %id, "failed to create the checkout stream"),
			)?;
		let tg::checkout::Output { mut paths } = cli.render_progress_stream(stream).await.map_err(
			|error| tg::error!(!error, artifact = %id, "failed to check out the artifact"),
		)?;
		let path = paths.pop().unwrap();
		let value = path.display().to_string().into();
		return Ok(value);
	}

	Ok(output)
}

impl Signals {
	fn new() -> tg::Result<Self> {
		let alarm = signal(SignalKind::alarm())
			.map_err(|error| tg::error!(!error, "failed to install the SIGALRM handler"))?;
		let hangup = signal(SignalKind::hangup())
			.map_err(|error| tg::error!(!error, "failed to install the SIGHUP handler"))?;
		let interrupt = signal(SignalKind::interrupt())
			.map_err(|error| tg::error!(!error, "failed to install the SIGINT handler"))?;
		let quit = signal(SignalKind::quit())
			.map_err(|error| tg::error!(!error, "failed to install the SIGQUIT handler"))?;
		let terminate = signal(SignalKind::terminate())
			.map_err(|error| tg::error!(!error, "failed to install the SIGTERM handler"))?;
		let user_defined1 = signal(SignalKind::user_defined1())
			.map_err(|error| tg::error!(!error, "failed to install the SIGUSR1 handler"))?;
		let user_defined2 = signal(SignalKind::user_defined2())
			.map_err(|error| tg::error!(!error, "failed to install the SIGUSR2 handler"))?;
		let signals = Self {
			alarm,
			hangup,
			interrupt,
			quit,
			terminate,
			user_defined1,
			user_defined2,
		};
		Ok(signals)
	}

	async fn recv(&mut self) -> tg::Result<tg::process::Signal> {
		let signal = tokio::select! {
			signal = self.alarm.recv() => signal.map(|()| tg::process::Signal::SIGALRM),
			signal = self.hangup.recv() => signal.map(|()| tg::process::Signal::SIGHUP),
			signal = self.interrupt.recv() => signal.map(|()| tg::process::Signal::SIGINT),
			signal = self.quit.recv() => signal.map(|()| tg::process::Signal::SIGQUIT),
			signal = self.terminate.recv() => signal.map(|()| tg::process::Signal::SIGTERM),
			signal = self.user_defined1.recv() => signal.map(|()| tg::process::Signal::SIGUSR1),
			signal = self.user_defined2.recv() => signal.map(|()| tg::process::Signal::SIGUSR2),
		};
		signal.ok_or_else(|| tg::error!("the signal stream ended"))
	}
}

/// Forward a signal to a process, or release this run's lease on a cacheable process, which cannot be signaled, and return whether the lease is released.
async fn signal_process<O>(
	client: &tg::Client,
	process: &tg::Process<O>,
	signal: tg::process::Signal,
) -> tg::Result<bool> {
	// Get the process.
	let options = tg::process::get::Options::default();
	let data = process
		.get_with_instance(client, options)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the process"))?
		.data;

	// Terminate if the process is finished, because the signal can no longer reach it and tg run may be waiting for a blocked write of its output.
	if data.status.is_finished() {
		terminate_with_signal(signal);
	}

	// Release this run's lease on a cacheable process without waiting for other runs to release theirs, unless the signal is user-defined.
	if data.cacheable {
		if matches!(
			signal,
			tg::process::Signal::SIGUSR1 | tg::process::Signal::SIGUSR2
		) {
			return Ok(false);
		}
		if process.lease().is_some() {
			let options = tg::process::cancel::Options::default();
			process
				.cancel_with_instance(client, options)
				.await
				.map_err(|error| tg::error!(!error, "failed to cancel the process"))?;
		}
		return Ok(true);
	}

	// Forward the signal and keep the lease while the process handles it.
	let options = tg::process::signal::Options::default();
	process
		.signal_with_instance(client, signal, options)
		.await
		.map_err(|error| tg::error!(!error, "failed to signal the process"))?;

	Ok(false)
}

/// Cancel a process that this run holds a lease on, and wait for it to stop unless it is cacheable, because other runs may hold it.
async fn cancel_process<O, T>(
	client: &tg::Client,
	process: &tg::Process<O>,
	wait_future: impl Future<Output = tg::Result<T>>,
) {
	if process.lease().is_none() {
		return;
	}
	let state = match process.load_with_instance(client).await {
		Ok(state) => state,
		Err(error) => {
			tracing::warn!(?error, "failed to load the process");
			return;
		},
	};
	let options = tg::process::cancel::Options::default();
	if let Err(error) = process.cancel_with_instance(client, options).await {
		tracing::warn!(?error, "failed to cancel the process");
		return;
	}
	if !state.cacheable {
		wait_future.await.ok();
	}
}

/// Terminate on the next signal, because the signal handlers remain installed.
fn terminate_on_signal(mut signals: Signals) {
	tokio::spawn(async move {
		if let Ok(signal) = signals.recv().await {
			terminate_with_signal(signal);
		}
	});
}

/// Terminate with the default action of a signal, which does not shut down the runtime or flush the standard output, either of which can wait indefinitely for a blocked write.
fn terminate_with_signal(signal: tg::process::Signal) -> ! {
	// Get the number of the signal on this platform.
	let signal = match signal {
		tg::process::Signal::SIGABRT => libc::SIGABRT,
		tg::process::Signal::SIGALRM => libc::SIGALRM,
		tg::process::Signal::SIGFPE => libc::SIGFPE,
		tg::process::Signal::SIGHUP => libc::SIGHUP,
		tg::process::Signal::SIGILL => libc::SIGILL,
		tg::process::Signal::SIGINT => libc::SIGINT,
		tg::process::Signal::SIGKILL => libc::SIGKILL,
		tg::process::Signal::SIGPIPE => libc::SIGPIPE,
		tg::process::Signal::SIGQUIT => libc::SIGQUIT,
		tg::process::Signal::SIGSEGV => libc::SIGSEGV,
		tg::process::Signal::SIGTERM => libc::SIGTERM,
		tg::process::Signal::SIGUSR1 => libc::SIGUSR1,
		tg::process::Signal::SIGUSR2 => libc::SIGUSR2,
	};

	// SAFETY: signal, raise, and _exit have no memory safety preconditions.
	unsafe {
		libc::signal(signal, libc::SIG_DFL);
		libc::raise(signal);
		libc::_exit(128 + signal)
	}
}

async fn stop_view_task(view_task: Task<tg::Result<()>>) {
	view_task.stop();
	match view_task.wait().await {
		Ok(Ok(())) => {},
		Ok(Err(error)) => {
			tracing::warn!(?error, "failed to render the viewer");
			Cli::print_warning_message("failed to render the viewer");
		},
		Err(error) => {
			tracing::warn!(?error, "the viewer task panicked");
			Cli::print_warning_message("failed to render the viewer");
		},
	}
}

fn checkout_parser() -> impl clap::builder::TypedValueParser<Value = Checkout> {
	use clap::builder::TypedValueParser as _;
	clap::builder::PathBufValueParser::new().map(|value| {
		// Use an internal missing-value marker that cannot occur in a command-line argument.
		if value.as_os_str() == DEFAULT_CHECKOUT_VALUE {
			Checkout::Default
		} else {
			Checkout::Path(value)
		}
	})
}

#[cfg(test)]
mod tests {
	use {
		super::{Checkout, Options},
		clap::Parser as _,
		std::path::Path,
	};

	#[test]
	fn checkout_flag() {
		#[derive(clap::Parser)]
		struct Cli {
			#[command(flatten)]
			options: Options,
		}

		for args in [["tg", "--checkout"], ["tg", "-c"]] {
			let cli = Cli::try_parse_from(args).unwrap();
			assert!(matches!(cli.options.checkout, Some(Checkout::Default)));
		}
		let cli = Cli::try_parse_from(["tg"]).unwrap();
		assert!(cli.options.checkout.is_none());
		let cli = Cli::try_parse_from(["tg", "--checkout=output", "--checkout-force"]).unwrap();
		assert!(
			matches!(cli.options.checkout, Some(Checkout::Path(path)) if path == Path::new("output"))
		);
		assert!(Cli::try_parse_from(["tg", "--checkout="]).is_err());
		assert!(Cli::try_parse_from(["tg", "--checkout-force"]).is_err());
	}
}
