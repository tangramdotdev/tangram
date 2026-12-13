use {std::collections::BTreeSet, tangram_cli_core::Cli, tangram_client::prelude::*};

/// Index processes and objects.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	/// Also wait for the capture queue to be empty, and for the index updates that the captures produce.
	#[arg(long)]
	pub capture: bool,

	/// Also wait for the database index queue to be empty, so that the index reflects every database write.
	#[arg(long)]
	pub database: bool,

	/// Wait only for writes, skipping the update queues.
	#[arg(long, conflicts_with_all = ["updates", "usage"])]
	pub no_updates: bool,

	/// Wait for the selected update queues (`permission`, `storage_and_metadata`, `usage_propagation`, `usage_aggregation`). Defaults to all queues.
	#[arg(long, value_delimiter = ',')]
	pub updates: Option<Vec<tg::index::Update>>,

	/// Also do everything that --capture does, and aggregate usage for every hour before the server's current hour.
	#[arg(long)]
	pub usage: bool,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let updates = if args.no_updates {
		Some(BTreeSet::new())
	} else {
		args.updates.map(|updates| updates.into_iter().collect())
	};
	let arg = tg::index::Arg {
		capture: args.capture,
		database: args.database,
		updates,
		usage: args.usage,
	};
	let stream = client
		.index(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to index"))?;
	cli.render_progress_stream(stream).await?;
	Ok(())
}
