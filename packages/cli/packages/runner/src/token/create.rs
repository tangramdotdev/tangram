use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Create a runner token.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub runner: tg::runner::Id,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::token::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	args.print.validate_table()?;

	let client = cli.client().await?;
	let arg = tg::runner::token::create::Arg {
		location: args.location.get(),
	};
	let output = client
		.create_runner_token(&args.runner, arg)
		.await
		.map_err(
			|error| tg::error!(!error, runner = %args.runner, "failed to create a runner token"),
		)?;
	args.output.apply(&mut args.print, &output)?;
	cli.print_record(&output.data, args.print).await?;

	Ok(())
}
