use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

pub use crate::run::Options;

/// Build a target.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub options: Options,

	/// The reference to build.
	#[usage(value_terminator = "--")]
	pub reference: Option<tg::Reference>,

	/// Set arguments.
	#[usage(trailing_var_arg)]
	pub trailing: Vec<String>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let options = args.options.clone();
	let output = build(cli, args).await?;
	print_build_output(cli, &options, output).await
}

pub async fn print_build_output(
	cli: &mut Cli,
	options: &Options,
	output: tg::Value,
) -> tg::Result<()> {
	if options.detach && !options.verbose {
		let string = output
			.try_unwrap_string()
			.ok()
			.ok_or_else(|| tg::error!("expected a string"))?;
		let referent = string
			.parse::<tg::Referent<tg::Either<u32, tg::process::Id>>>()
			.map_err(|error| tg::error!(!error, "failed to parse the process referent"))?;
		Cli::print_referent(&referent, &options.print);
	} else if options.checkout.is_some() {
		Cli::print_display(output);
	} else if (options.detach && options.verbose) || !output.is_null() {
		cli.print_value(&output, options.print.clone(), None)
			.await?;
	}

	Ok(())
}

pub async fn build(cli: &mut Cli, mut args: Args) -> tg::Result<tg::Value> {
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

	if args.options.view.is_none() && !args.options.echo {
		args.options.view = Some(crate::run::View::Inline);
	}

	let output = crate::run::run_inner(cli, args.options, args.reference, args.trailing).await?;

	Ok(output)
}
