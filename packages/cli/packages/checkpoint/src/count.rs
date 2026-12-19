use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub checkpoint: String,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: tangram_cli_core::print::selection::checkpoint_count::Args,

	pub watch: u64,
}

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let output = client
		.count_checkpoint_hits(&args.checkpoint, args.watch)
		.await
		.map_err(|error| tg::error!(!error, "failed to count the checkpoint hits"))?;
	cli.print_record(&output, args.print).await?;
	Ok(())
}
