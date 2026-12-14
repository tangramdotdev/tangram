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

	/// Count each matching hit without pausing it.
	#[usage(conflicts = "--panic", long)]
	pub count: bool,

	/// Panic when a matching hit occurs.
	#[usage(long)]
	pub panic: bool,

	#[usage(default = "{}", long, value_parser = parse_params)]
	pub params: tg::checkpoint::Params,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	args.print.validate_table()?;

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
	cli.print_table(&output, args.print, |data| {
		Ok(Table::record([("Watch", Cell::number(data.watch))]))
	})
	.await?;
	Ok(())
}

fn parse_params(value: &str) -> Result<tg::checkpoint::Params, serde_json::Error> {
	serde_json::from_str(value)
}
