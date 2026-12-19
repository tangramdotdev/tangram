use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a group.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	pub group: tg::Referent<tg::group::Selector>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::group::Args,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::group::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.group),
		time_to_live: args.time_to_live.get(),
	};
	let group = client
		.try_get_group(&args.group.node, arg)
		.await
		.map_err(|error| tg::error!(!error, group = %args.group.node, "failed to get the group"))?
		.ok_or_else(|| tg::error!("failed to find the group"))?;
	args.output.apply(&mut args.print, &group)?;
	if !args.output.verbose {
		cli.print_info_location(group.location.as_ref())?;
	}
	cli.print_record(&group.data, args.print).await?;
	Ok(())
}
