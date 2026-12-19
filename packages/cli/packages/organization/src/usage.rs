use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get an organization's usage.
///
/// Usage includes all regions of the selected server unless a specific region is selected with --location.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub organization: tg::Referent<tg::organization::Selector>,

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
	let mut arg = tg::usage::Arg::from(args.period);
	arg.location = args.location.get_for_options(&args.organization);
	let usage = client
		.try_get_organization_usage(&args.organization.node, arg)
		.await?
		.ok_or_else(|| tg::error!("failed to find the organization"))?;
	cli.print_record(&usage, args.print).await?;

	Ok(())
}
