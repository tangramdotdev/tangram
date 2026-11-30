use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Get a watch.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// The watch's ID or path.
	#[arg(index = 1)]
	pub watch: tg::watch::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let watch = crate::resolve_selector(args.watch).await?;
	let output = client
		.try_get_watch(&watch)
		.await
		.map_err(|error| tg::error!(!error, %watch, "failed to get the watch"))?
		.ok_or_else(|| tg::error!(%watch, "failed to find the watch"))?;
	cli.print_serde(output.data, args.print).await?;

	Ok(())
}
