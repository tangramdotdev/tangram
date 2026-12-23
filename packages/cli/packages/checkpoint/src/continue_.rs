use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(index = 1)]
	pub checkpoint: String,

	#[usage(index = 3)]
	pub hit: u64,

	#[usage(index = 2)]
	pub watch: u64,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.create_client()?;
	client
		.continue_checkpoint_hit(&args.checkpoint, args.watch, args.hit)
		.await
		.map_err(|error| tg::error!(!error, "failed to continue the checkpoint hit"))?;
	Ok(())
}
