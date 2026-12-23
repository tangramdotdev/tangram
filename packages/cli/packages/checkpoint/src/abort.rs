use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	pub checkpoint: String,

	#[usage(default = "{}", long, value_parser = parse_params)]
	pub params: tg::checkpoint::Params,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.create_client()?;
	let arg = tg::checkpoint::abort::Arg {
		params: args.params,
	};
	client
		.abort_checkpoint(&args.checkpoint, arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to register the checkpoint abort"))?;
	Ok(())
}

fn parse_params(value: &str) -> Result<tg::checkpoint::Params, serde_json::Error> {
	serde_json::from_str(value)
}
