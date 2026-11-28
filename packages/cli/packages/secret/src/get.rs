use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Get a secret's metadata and checksum, without its value.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[arg(index = 1)]
	pub secret: tg::secret::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let output = client
		.try_get_secret(&args.secret, tg::secret::get::Arg::default())
		.await
		.map_err(|error| tg::error!(!error, secret = %args.secret, "failed to get the secret"))?
		.ok_or_else(|| tg::error!(secret = %args.secret, "failed to find the secret"))?;
	cli.print_serde(output.data, args.print).await?;
	Ok(())
}
