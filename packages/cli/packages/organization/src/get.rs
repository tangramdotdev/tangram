use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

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
	pub print: tangram_cli_core::print::Options,
	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::organization::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.organization),
		time_to_live: args.time_to_live.get(),
		tokens: args.organization.options.tokens,
	};
	let organization = client
		.try_get_organization(&args.organization.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, organization = %args.organization.node, "failed to get the organization"),
		)?
		.ok_or_else(|| tg::error!("failed to find the organization"))?;
	let tg::organization::get::Output {
		data,
		location,
		tokens,
	} = organization;
	cli.print_location_and_tokens(location.as_ref(), &tokens)?;
	cli.print_table(&data, args.print, |data| Ok(render(data)))
		.await?;
	Ok(())
}

#[must_use]
pub fn render(data: &tg::organization::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
	])
}
