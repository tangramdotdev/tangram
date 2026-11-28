use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Delete a secret.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[arg(index = 1)]
	pub secret: tg::secret::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	client
		.try_delete_secret(&args.secret, tg::secret::delete::Arg::default())
		.await
		.map_err(|error| tg::error!(!error, secret = %args.secret, "failed to delete the secret"))?
		.ok_or_else(|| tg::error!(secret = %args.secret, "failed to find the secret"))?;
	Ok(())
}
