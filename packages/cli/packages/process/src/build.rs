use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub use crate::run::Options;

/// Build a target.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	/// The reference to build.
	#[usage(double_dash = "automatic", value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Pass all arguments after the reference to the command.
	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

pub enum Output {
	Detached(tg::process::spawn::Output),
	Reported,
	Value(tg::Value),
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let options = args.options.clone();
	let output = build(cli, args).await?;
	print_build_output(cli, &options, output).await
}

pub async fn print_build_output(
	cli: &mut Cli,
	options: &Options,
	output: Output,
) -> tg::Result<()> {
	match output {
		Output::Detached(output) => {
			Cli::print_id(&output.process, &output, &options.print.string_options()?).await?;
		},
		Output::Reported => (),
		Output::Value(value) => {
			if !value.is_null() || options.print.format().is_some() {
				cli.print_value(&value, options.print.clone(), None).await?;
			}
		},
	}

	Ok(())
}

pub fn build(cli: &mut Cli, args: Args) -> impl Future<Output = tg::Result<Output>> {
	build_inner(cli, args, crate::run::Mode::Build)
}

pub(crate) async fn build_inner(
	cli: &mut Cli,
	mut args: Args,
	mode: crate::run::Mode,
) -> tg::Result<Output> {
	match args.options.spawn.sandbox.get() {
		Some(tg::Either::Left(false)) => {
			return Err(tg::error!("a build must be sandboxed"));
		},
		Some(tg::Either::Right(_)) => {
			return Err(tg::error!("a build must not use an existing sandbox"));
		},
		_ => (),
	}
	args.options.spawn.sandbox.set(Some(tg::Either::Left(true)));

	if args.options.spawn.stdin.is_none() {
		args.options.spawn.stdin = Some(tg::process::Stdio::Null);
	}

	if args.options.spawn.stdout.is_none() {
		args.options.spawn.stdout = Some(tg::process::Stdio::Log);
	}

	if args.options.spawn.stderr.is_none() {
		args.options.spawn.stderr = Some(tg::process::Stdio::Log);
	}

	let cacheable = args.options.spawn.sandbox.arg.mounts.is_empty()
		&& args.options.spawn.sandbox.arg.ports.is_empty()
		&& args.options.spawn.sandbox.arg.network.get().is_none()
		&& matches!(args.options.spawn.stdin, Some(tg::process::Stdio::Null))
		&& matches!(args.options.spawn.stdout, Some(tg::process::Stdio::Log))
		&& matches!(args.options.spawn.stderr, Some(tg::process::Stdio::Log))
		&& !matches!(
			args.options.spawn.tty.tty.as_ref(),
			Some(tg::Either::Left(true) | tg::Either::Right(_))
		);
	let cacheable = cacheable || args.options.spawn.checksum.is_some();
	if !cacheable {
		return Err(tg::error!("a build must be cacheable"));
	}

	let output =
		crate::run::run_inner(cli, args.options, args.reference, args.trailing, mode).await?;

	Ok(output)
}

impl Output {
	pub fn into_value(self) -> tg::Result<tg::Value> {
		match self {
			Self::Detached(_) | Self::Reported => Err(tg::error!("expected a build value")),
			Self::Value(value) => Ok(value),
		}
	}
}
