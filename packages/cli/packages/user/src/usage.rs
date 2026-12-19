use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get the current user's usage.
///
/// Usage includes all regions of the selected server unless a specific region is selected with --location.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub period: tangram_cli_usage::PeriodArgs,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::usage::Args,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let location = args.location.get();
	let arg = tg::usage::Arg {
		location,
		..args.period.into()
	};
	let usage = client
		.try_get_user_usage(None, arg)
		.await?
		.ok_or_else(|| tg::error!("failed to find the user"))?;
	cli.print_record(&usage, args.print).await?;

	Ok(())
}
