use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a runner.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub runner: tg::Referent<tg::runner::Id>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::runner::get::Arg {
		location: args.location.get_for_options(&args.runner),
	};
	let runner = args.runner.node;
	let output = client
		.try_get_runner(&runner, arg)
		.await
		.map_err(|error| tg::error!(!error, %runner, "failed to get the runner"))?
		.ok_or_else(|| tg::error!(%runner, "failed to find the runner"))?;
	let tg::runner::get::Output { data, location } = output;
	cli.print_location_and_tokens(location.as_ref(), &tg::authorization::Tokens::default())?;
	cli.print_table(&data, args.print, |data| {
		Ok(Table::record([
			("ID", Cell::id(&data.id)),
			("Created", Cell::timestamp(data.created_at)),
			(
				"Owner",
				data.owner.as_ref().map_or_else(Cell::empty, Cell::text),
			),
		]))
	})
	.await?;

	Ok(())
}
