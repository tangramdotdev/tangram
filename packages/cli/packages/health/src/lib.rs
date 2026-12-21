use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get the server's health.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[usage(flatten)]
	pub selection: Fields,
}

tangram_cli_core::fields!(database, diagnostics, processes, version);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.selection.apply(&mut args.print)?;

	let client = cli.client().await?;
	let arg = tg::health::Arg {
		fields: args
			.print
			.selection
			.names()
			.map(|names| names.iter().map(ToString::to_string).collect()),
	};
	let output = client
		.health(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the health"))?;
	cli.print_record(&output, args.print).await?;
	Ok(())
}
