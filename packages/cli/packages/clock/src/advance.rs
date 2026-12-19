use {std::time::Duration, tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Advance the server's virtual clock.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The duration to advance the clock by.
	#[usage(value_parser = humantime::parse_duration)]
	pub duration: Duration,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::clock::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::clock::advance::Arg {
		duration: args.duration,
	};
	let output = client
		.advance_clock(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to advance the clock"))?;
	cli.print_record(&output, args.print).await?;
	Ok(())
}
