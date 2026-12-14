use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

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
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub time_to_live: tangram_cli_reference::TimeToLive,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::group::get::Arg {
		cached: args.cached,
		location: args.location.get_for_options(&args.group),
		time_to_live: args.time_to_live.get(),
		tokens: args.group.options.tokens,
	};
	let group = client
		.try_get_group(&args.group.node, arg)
		.await
		.map_err(|error| tg::error!(!error, group = %args.group.node, "failed to get the group"))?
		.ok_or_else(|| tg::error!("failed to find the group"))?;
	let tg::group::get::Output {
		data,
		location,
		tokens,
	} = group;
	cli.print_location_and_tokens(location.as_ref(), &tokens)?;
	cli.print_table(&data, args.print, |data| Ok(render(data)))
		.await?;
	Ok(())
}

#[must_use]
pub fn render(data: &tg::group::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Name", Cell::text(&data.name)),
		("Specifier", Cell::text(&data.specifier)),
		(
			"Parent",
			data.parent.as_ref().map_or_else(Cell::empty, Cell::id),
		),
	])
}
