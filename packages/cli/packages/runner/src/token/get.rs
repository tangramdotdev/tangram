use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a runner token.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub runner: tg::runner::Id,

	pub token: tg::Referent<tg::token::Id>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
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
	let tg::runner::token::get::Output { data, location } = output;
	cli.print_location_and_tokens(location.as_ref(), &tg::authorization::Tokens::default())?;
	cli.print_table(&data, args.print, |data| Ok(render(data)))
		.await?;

	Ok(())
}

pub(super) fn render(data: &tg::runner::token::Data) -> Table {
	Table::record([
		("ID", Cell::id(&data.id)),
		("Created", Cell::timestamp(data.created_at)),
		(
			"Token",
			data.token.as_ref().map_or_else(Cell::empty, Cell::text),
		),
	])
}
