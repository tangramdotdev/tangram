use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Delete a secret.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[arg(index = 1)]
	pub secret: tg::Referent<tg::secret::Selector>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::secret::delete::Arg {
		location: args.location.get_for_options(&args.secret),
		tokens: args.secret.options.tokens,
	};
	client
		.try_delete_secret(&args.secret.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, secret = %args.secret.node, "failed to delete the secret"),
		)?
		.ok_or_else(|| tg::error!(secret = %args.secret.node, "failed to find the secret"))?;
	Ok(())
}
