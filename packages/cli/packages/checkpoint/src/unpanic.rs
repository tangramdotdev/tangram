use {tangram_cli_core::Cli, tangram_client::prelude::*};

#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[arg(index = 1)]
	pub checkpoint: String,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	client
		.unpanic_checkpoint(&args.checkpoint)
		.await
		.map_err(|error| tg::error!(!error, "failed to remove the checkpoint panics"))?;
	Ok(())
}
