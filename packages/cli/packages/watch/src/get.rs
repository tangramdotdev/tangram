use {
	tangram_cli_core::{Cli, print::Table},
	tangram_client::prelude::*,
	usage_rs as usage,
};

/// Get a watch.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	/// The watch's ID or path.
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
	cli.print_table(&output.data, args.print, Table::fields)
		.await?;

	Ok(())
}
