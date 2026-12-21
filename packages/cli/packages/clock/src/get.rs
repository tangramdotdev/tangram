use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Get the time of the server's virtual clock.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	#[usage(flatten)]
	pub fields: Fields,

	#[usage(flatten)]
	pub print: tangram_cli_core::print::Options,
}

tangram_cli_core::fields!(now);

pub async fn run(cli: &mut Cli, mut args: Args) -> tg::Result<()> {
	args.fields.apply(&mut args.print)?;

	let client = cli.client().await?;
	let output = client
		.get_clock()
		.await
		.map_err(|error| tg::error!(!error, "failed to get the clock"))?;
	cli.print_record(&output, args.print).await?;
	Ok(())
}
