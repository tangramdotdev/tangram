use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Delete a watch.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	/// The watch's ID or path.
	#[arg(index = 1)]
	pub watch: tg::watch::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let watch = crate::resolve_selector(args.watch).await?;
	client
		.delete_watch(&watch)
		.await
		.map_err(|error| tg::error!(!error, %watch, "failed to delete the watch"))?;

	Ok(())
}
