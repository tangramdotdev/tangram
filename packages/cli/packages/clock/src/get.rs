use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get the time of the server's virtual clock.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let output = client
		.get_clock()
		.await
		.map_err(|error| tg::error!(!error, "failed to get the clock"))?;
	cli.print_table(&output, args.print, |data| {
		Ok(Table::record([("Now", Cell::text(data.now))]))
	})
	.await?;
	Ok(())
}
