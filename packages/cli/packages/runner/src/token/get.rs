use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a runner token.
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

	pub token: tg::Referent<tg::token::Id>,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::runner::token::get::Arg {
		location: args.location.get_for_options(&args.token),
	};
	let runner = args.runner;
	let token = args.token.node;
	let output = client
		.try_get_runner_token(&runner, &token, arg)
		.await
		.map_err(|error| tg::error!(!error, %runner, %token, "failed to get the runner token"))?
		.ok_or_else(|| tg::error!(%runner, %token, "failed to find the runner token"))?;
	args.output.apply(&mut args.print, &output)?;
	if !args.output.verbose {
		cli.print_info_location(output.location.as_ref())?;
	}
	cli.print_record(&output.data, args.print).await?;

	Ok(())
}
