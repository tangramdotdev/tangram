use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Set the time of the server's virtual clock.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The time as an RFC 3339 timestamp.
	pub now: jiff::Timestamp,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::clock::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::clock::set::Arg { now: args.now };
	let output = client
		.set_clock(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to set the clock"))?;
	cli.print_record(&output, args.print).await?;
	Ok(())
}
