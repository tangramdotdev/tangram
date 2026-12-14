use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a grant.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub grant: tg::Referent<tg::grant::Id>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::grant::get::Arg {
		location: args.location.get_for_options(&args.grant),
	};
	let grant = args.grant.node;
	let output = client
		.try_get_grant(&grant, arg)
		.await
		.map_err(|error| tg::error!(!error, %grant, "failed to get the grant"))?
		.ok_or_else(|| tg::error!(%grant, "failed to find the grant"))?;
	let tg::grant::get::Output { data, location } = output;
	cli.print_location_and_tokens(location.as_ref(), &tg::authorization::Tokens::default())?;
	cli.print_table(&data, args.print, |data| Ok(render(data)))
		.await?;

	Ok(())
}

pub(super) fn render(data: &tg::grant::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Subject", Cell::text(&data.subject)),
		("Resource", Cell::id(&data.resource)),
		("Permissions", Cell::text(data.permissions)),
		("Creator", Cell::text(&data.creator)),
		("Created", Cell::timestamp(data.created_at)),
	])
}
