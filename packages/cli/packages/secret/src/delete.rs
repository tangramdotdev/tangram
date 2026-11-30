use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Delete a secret.
#[derive(Clone, Debug, usage::Args)]
#[usage(args_override_self = false)]
pub struct Args {
	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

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
