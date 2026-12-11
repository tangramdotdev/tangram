use {tangram_cli_core::Cli, tangram_client::prelude::*};

#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[arg(index = 1)]
	pub checkpoint: String,

	/// Count each matching hit without pausing it.
	#[arg(conflicts_with = "panic", long)]
	pub count: bool,

	/// Panic when a matching hit occurs.
	#[arg(long)]
	pub panic: bool,

	#[arg(default_value = "{}", long, value_parser = parse_params)]
	pub params: tg::checkpoint::Params,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let mode = if args.count {
		tg::checkpoint::watch::Mode::Count
	} else if args.panic {
		tg::checkpoint::watch::Mode::Panic
	} else {
		tg::checkpoint::watch::Mode::Pause
	};
	let arg = tg::checkpoint::watch::Arg {
		mode,
		params: args.params,
	};
	let output = client
		.watch_checkpoint(&args.checkpoint, arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to watch the checkpoint"))?;
	cli.print_serde(output, tangram_cli_core::print::Options::default())
		.await?;
	Ok(())
}

fn parse_params(value: &str) -> Result<tg::checkpoint::Params, serde_json::Error> {
	serde_json::from_str(value)
}
