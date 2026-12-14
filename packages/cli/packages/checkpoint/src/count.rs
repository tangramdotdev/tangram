use {
	tangram_cli_core::{
		Cli,
		print::{Cell, Table},
	},
	tangram_client::prelude::*,
	usage_rs as usage,
};

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub checkpoint: String,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	pub watch: u64,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let output = client
		.count_checkpoint_hits(&args.checkpoint, args.watch)
		.await
		.map_err(|error| tg::error!(!error, "failed to count the checkpoint hits"))?;
	cli.print_table(&output, args.print, |data| {
		Ok(Table::record([("Count", Cell::number(data.count))]))
	})
	.await?;
	Ok(())
}
