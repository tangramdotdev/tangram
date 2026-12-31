use {
	crate::build::Output,
	std::{collections::VecDeque, path::PathBuf},
	tangram_cli_core::Cli,
	tangram_client::prelude::*,
	tangram_futures::task::Task,
	tokio::signal::unix::{Signal, SignalKind, signal},
	usage_rs as usage,
};

/// Spawn and await a process. Put Tangram options before the reference.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	/// The reference to the command, artifact, or process.
	#[usage(double_dash = "automatic", value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Pass all arguments after the reference to the command.
	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

#[derive(Clone, Debug, Default, usage::Args)]
pub struct Options {
	/// Whether to check out the output.
	#[usage(
		conflicts = "--raw",
		long = "checkout",
		value_parser = parse_checkout,
		require_equals = true,
		short = 'c',
		value_name = "PATH",
	)]
	pub checkout: Option<Option<PathBuf>>,

	/// Whether to overwrite an existing file system object at the path.
	#[usage(long = "checkout-force", requires = "--checkout")]
	pub checkout_force: bool,

	/// If this flag is set, then exit immediately instead of waiting for the process to finish.
	#[usage(long = "detach", short = 'd')]
	pub detach: bool,

	/// Echo the process's logged stdout and stderr to stdout and stderr while waiting for the process to finish.
	#[usage(conflicts = "--detach", long = "echo")]
	pub echo: bool,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::ValueOptions,

	#[usage(flatten)]
	pub spawn: crate::spawn::Options,

	/// Display a sandboxed process in the viewer, logging stdout and stderr by default.
	#[usage(long = "view", value_enum, value_name = "VIEW")]
	pub view: Option<View>,
}

#[derive(
	Clone,
	Copy,
	Debug,
	usage::ValueEnum,
	derive_more::IsVariant,
	deser::Deserialize,
	deser::Serialize,
)]
#[deser(rename_all = "snake_case")]
pub enum View {
	None,
	Inline,
	Fullscreen,
}

#[derive(Clone, Copy)]
pub(crate) enum Mode {
	Build,
	BuildStage,
	Run,
}

/// The signals that tg run handles.
struct Signals {
	alarm: Signal,
	hangup: Signal,
	interrupt: Signal,
	pending: VecDeque<tg::process::Signal>,
	quit: Signal,
	terminate: Signal,
	termination_request: Option<tg::process::Signal>,
	user_defined1: Signal,
	user_defined2: Signal,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let options = args.options.clone();
	let output = run_inner(cli, args.options, args.reference, args.trailing, Mode::Run).await?;
	crate::build::print_build_output(cli, &options, output).await?;
	Ok(())
}

pub(crate) async fn run_inner(
	cli: &mut Cli,
	mut options: Options,
	reference: Option<tg::Reference>,
	trailing: Vec<String>,
	mode: Mode,
) -> tg::Result<Output> {
	// Resolve the viewer before spawning the process.
	if cli.args.verbosity.quiet() {
		if matches!(options.view, Some(View::Fullscreen | View::Inline)) {
			return Err(tg::error!(
				"cannot use --quiet with --view=inline or --view=fullscreen"
			));
		}
	} else if !options.echo && !options.detach {
		let default_view = match mode {
			Mode::Build | Mode::BuildStage => View::Inline,
			Mode::Run => View::None,
		};
		options.view.get_or_insert(default_view);
	}

	// Keep the terminal available for the viewer.
	if matches!(options.view, Some(View::Fullscreen | View::Inline)) {
		if !options.spawn.sandboxed() {
			return Err(tg::error!("the viewer requires a sandbox, use --sandbox"));
		}
		options.spawn.stdout.get_or_insert(tg::process::Stdio::Log);
		options.spawn.stderr.get_or_insert(tg::process::Stdio::Log);
	}

	// Validate the output format before spawning the process.
	if options.detach {
		options.print.string_options()?;
	} else if options.print.raw {
		return Err(tg::error!("--raw requires --detach"));
	} else {
		options.print.validate()?;
	}

	let client = cli.client().await?;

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
	let connection = if options.detach {
		tg::process::attach::Mode::Spawn
	} else {
		tg::process::attach::Mode::Run
	};

	// Queue signals sent to the CLI before the child is ready to receive them.
	let mut signals = if !options.detach && matches!(options.view, None | Some(View::None)) {
		Some(Signals::new()?)
	} else {
		None
	};

	// Queue signals while spawning the process.
	let spawned = {
		let spawn = Box::pin(crate::spawn::spawn(
			cli,
			std::mem::take(&mut options.spawn),
			reference,
			trailing,
			connection,
		));
		match &mut signals {
			Some(signals) => signals.during_spawn(spawn).await?,
			None => spawn.await?,
		}
	};

	let Some((process, output)) = spawned else {
		return Ok(Output::Reported);
	};

	// Return the spawn response for a detached process.
	if options.detach {
		process.detach().await?;
		return Ok(Output::Detached(output));
	}

	// Spawn the view task if necessary.
	let (view_task, view_receiver, view_ready_receiver) = match options.view {
		None | Some(View::None) => (None, None, None),
		Some(view) => {
			let (exit_sender, exit_receiver) = tokio::sync::oneshot::channel();
			let (view_sender, view_receiver) = tokio::sync::oneshot::channel();
			let (view_ready_sender, view_ready_receiver) = tokio::sync::oneshot::channel();
			let client = client.clone();
			let location = process
				.location()
				.and_then(|location| location.to_location());
			let root = tg::Named::new(
				tangram_cli_viewer::Item::Process(process.clone()),
				process.name().clone(),
			);
			let config = cli.viewer_config();
			let config_path = cli.config_path();
			let task = Task::spawn_blocking(move |stop| -> tg::Result<()> {
				let local_set = tokio::task::LocalSet::new();
				let runtime = tokio::runtime::Builder::new_current_thread()
					.enable_all()
					.build()
					.map_err(|error| tg::error!(!error, "failed to create the tokio runtime"))?;
				let _exit_sender = exit_sender;
				let outcome = local_set.block_on(&runtime, async move {
					let viewer_options = tangram_cli_viewer::Options {
						ancestors: false,
						collapse_process_children: matches!(view, View::Inline),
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
						graph: false,
						inline: matches!(view, View::Inline),
						location,
						style: None,
					};
					let mut viewer = tangram_cli_viewer::Viewer::new(
						&client,
						root,
						exit_receiver,
						viewer_options,
					)?;
					view_ready_sender.send(()).ok();
					let outcome = match view {
						View::Fullscreen => {
							viewer
								.run_fullscreen(stop, true, config_path.as_deref())
								.await?
						},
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
		let process = process.clone();
		tokio::spawn(async move { process.echo_with_instance(&client, echo).await })
	});

	// Await the process or a request to exit from the viewer.
	let mut wait_future =
		Box::pin(process.wait_with_instance(&client, tg::process::wait::Options::default()));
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
							() = cancel_process(&client, &process, &mut wait_future) => (),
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
						return Ok(Output::Reported);
					},
				}
			},
		}
	} else if let Some(mut signals) = signals {
		// Deliver signals in order while awaiting the process.
		let result = tokio::select! {
			result = &mut wait_future => result,
			signal = signals.deliver_until_released(&client, &process) => {
				let signal = signal?;
				terminate_on_signal(signals);
				if let Some(echo_task) = echo_task {
					echo_task.abort();
				}
				cli.exit.replace((128 + signal as u8).into());
				return Ok(Output::Reported);
			},
		};
		// Leave signal handling to the outer run after its build finishes.
		if !matches!(mode, Mode::BuildStage) {
			terminate_on_signal(signals);
		}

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

	// Set the exit.
	if outcome.exit != 0 {
		cli.exit.replace(outcome.exit.into());
	}

	// Check out an available artifact even when the process failed.
	let failed = outcome.error.is_some() || outcome.exit != 0;
	let output = match (options.checkout.clone(), outcome.output) {
		(Some(path), Some(value)) if value.is_artifact() => {
			let artifact = value.clone().try_into()?;
			match checkout_output(cli, &client, artifact, path, options.checkout_force).await {
				Ok(path) => Some(path),
				Err(error) if failed => {
					cli.print_error(error).await;
					Some(value)
				},
				Err(error) => return Err(error),
			}
		},
		(Some(_), _) if !failed => return Err(tg::error!("expected an artifact")),
		(_, output) => output,
	};

	// Report a failed process's output before propagating its error or exit status.
	if !failed {
		return Ok(Output::Value(output.unwrap_or(tg::Value::Null)));
	}
	if let Some(value) = output
		&& let Err(error) =
			crate::build::print_build_output(cli, &options, Output::Value(value)).await
	{
		cli.print_error(error).await;
	}

	// Handle an error.
	if let Some(error) = outcome.error {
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
		let source = tg::Named::new(error, process.name().clone());

		let error = tg::Error::with_object(tg::error::Object {
			message: Some("the process failed".to_owned()),
			source: Some(source),
			values: [("id".to_owned(), process.id().to_string())].into(),
			..Default::default()
		});
		return Err(error);
	}

	Ok(Output::Reported)
}

async fn checkout_output(
	cli: &mut Cli,
	client: &tg::Client,
	artifact: tg::Artifact,
	checkout: Option<PathBuf>,
	force: bool,
) -> tg::Result<tg::Value> {
	let path = if let Some(path) = checkout {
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
		force,
		lock: None,
		path,
	};
	let stream = artifact
		.checkout_with_instance(client, options)
		.await
		.map_err(
			|error| tg::error!(!error, artifact = %id, "failed to create the checkout stream"),
		)?;
	let tg::checkout::Output { mut paths } = cli
		.render_progress_stream(stream)
		.await
		.map_err(|error| tg::error!(!error, artifact = %id, "failed to check out the artifact"))?;
	let path = paths.pop().unwrap();
	let value = path.display().to_string().into();
	Ok(value)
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
			pending: VecDeque::new(),
			quit,
			terminate,
			termination_request: None,
			user_defined1,
			user_defined2,
		};
		Ok(signals)
	}

	async fn during_spawn<T>(
		&mut self,
		spawn: impl Future<Output = tg::Result<T>>,
	) -> tg::Result<T> {
		// Receive pending signals before handling a spawn failure.
		tokio::pin!(spawn);
		loop {
			tokio::select! {
				biased;
				result = self.enqueue() => result?,
				result = &mut spawn => {
					if let (Err(error), Some(signal)) = (&result, self.termination_request) {
						tracing::warn!(?error, "failed to spawn the process");
						terminate_with_signal(signal);
					}
					return result;
				},
			}
		}
	}

	async fn deliver_until_released<O>(
		&mut self,
		client: &tg::Client,
		process: &tg::Process<O>,
	) -> tg::Result<tg::process::Signal> {
		loop {
			let Some(signal) = self.pending.pop_front() else {
				self.enqueue().await?;
				continue;
			};

			// Keep the termination request pending until its delivery completes, even if delivery fails.
			let delivery = signal_process(client, process, signal);
			tokio::pin!(delivery);
			let result = loop {
				tokio::select! {
					result = &mut delivery => break result,
					result = self.enqueue() => result?,
				}
			};
			if self.termination_request == Some(signal) {
				self.termination_request = None;
			}
			match result {
				Ok(true) => return Ok(signal),
				Ok(false) => (),
				Err(error) => tracing::warn!(?error, "failed to handle the signal"),
			}
		}
	}

	async fn enqueue(&mut self) -> tg::Result<()> {
		let signal = self.recv().await?;
		if is_termination_request(signal) && self.termination_request.replace(signal).is_some() {
			terminate_with_signal(signal);
		}
		self.pending.push_back(signal);
		Ok(())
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

fn is_termination_request(signal: tg::process::Signal) -> bool {
	matches!(
		signal,
		tg::process::Signal::SIGINT | tg::process::Signal::SIGTERM
	)
}

/// Forward a signal to a process, or release this run's lease on a cacheable process, which cannot be signaled, and return whether the lease is released.
async fn signal_process<O>(
	client: &tg::Client,
	process: &tg::Process<O>,
	signal: tg::process::Signal,
) -> tg::Result<bool> {
	// Handle the signal here if the child has exited and its output is still being collected.
	if process.id().is_left() {
		if !process.try_signal_unsandboxed(signal).await? {
			terminate_with_signal(signal);
		}
		return Ok(false);
	}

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

	// Release this run's lease on a cacheable process only for a termination request.
	if data.cacheable {
		if !is_termination_request(signal) {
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
	let signal = signal.number();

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

fn parse_checkout(path: &std::ffi::OsStr) -> Result<PathBuf, &'static str> {
	if path.is_empty() {
		return Err("expected a checkout path");
	}
	Ok(path.into())
}

#[cfg(test)]
mod tests {
	use {
		super::{Options, usage},
		std::path::Path,
	};

	#[test]
	fn checkout_flag() {
		#[derive(usage::Cli)]
		struct Cli {
			#[usage(flatten)]
			options: Options,
		}

		for args in [["tg", "--checkout"], ["tg", "-c"]] {
			let cli = Cli::try_parse_from(&args.map(std::ffi::OsStr::new)).unwrap();
			assert!(matches!(cli.options.checkout, Some(None)));
		}
		let cli = Cli::try_parse_from(&["tg"].map(std::ffi::OsStr::new)).unwrap();
		assert!(cli.options.checkout.is_none());
		let cli = Cli::try_parse_from(
			&["tg", "--checkout=output", "--checkout-force"].map(std::ffi::OsStr::new),
		)
		.unwrap();
		assert!(matches!(cli.options.checkout, Some(Some(path)) if path == Path::new("output")));
		assert!(Cli::try_parse_from(&["tg", "--checkout="].map(std::ffi::OsStr::new)).is_err());
		assert!(
			Cli::try_parse_from(&["tg", "--checkout-force"].map(std::ffi::OsStr::new)).is_err()
		);
	}
}
