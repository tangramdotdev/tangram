use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get an organization.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,
	pub organization: tg::Referent<tg::organization::Selector>,
	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::organization::Args,
	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::organization::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.organization),
		time_to_live: args.time_to_live.get(),
	};
	let organization = client
		.try_get_organization(&args.organization.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, organization = %args.organization.node, "failed to get the organization"),
		)?
		.ok_or_else(|| tg::error!("failed to find the organization"))?;
	args.output.apply(&mut args.print, &organization)?;
	if !args.output.verbose {
		cli.print_info_location(organization.location.as_ref())?;
	}
	cli.print_record(&organization.data, args.print).await?;
	Ok(())
}
