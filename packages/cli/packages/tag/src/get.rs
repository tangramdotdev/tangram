use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get a tag.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// Only use cached remote results. Do not fetch from remotes.
	#[usage(long)]
	pub cached: bool,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Fields,

	pub tag: tg::Referent<tg::tag::Selector>,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

tangram_cli_core::fields!(id, name, parent, specifier, target);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::tag::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.tag),
		time_to_live: args.time_to_live.get(),
	};
	let tag = client
		.try_get_tag(&args.tag.node, arg)
		.await
		.map_err(|error| tg::error!(!error, tag = %args.tag.node, "failed to get the tag"))?
		.ok_or_else(|| tg::error!("failed to find the tag"))?;
	if args.print.raw {
		return Cli::print_raw(&tag).await;
	}
	cli.print_info_location(tag.location.as_ref())?;
	cli.print_record(&tag.data, args.print).await?;
	Ok(())
}
