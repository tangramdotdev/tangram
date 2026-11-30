use {
	tangram_cli_core::Cli, tangram_client::prelude::*, tokio::io::AsyncWriteExt as _,
	usage_rs as usage,
};

/// Print a secret's value.
#[derive(Clone, Debug, usage::Args)]
#[usage(args_override_self = false)]
pub struct Args {
	/// The checksum that the value must match.
	#[usage(long)]
	pub checksum: Option<tg::Checksum>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub secret: tg::Referent<tg::secret::Selector>,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::secret::read::Arg {
		checksum: args.checksum,
		location: args.location.get_for_options(&args.secret),
		tokens: args.secret.options.tokens,
	};
	let output = client
		.try_read_secret(&args.secret.node, arg)
		.await
		.map_err(
			|error| tg::error!(!error, secret = %args.secret.node, "failed to read the secret"),
		)?
		.ok_or_else(|| tg::error!(secret = %args.secret.node, "failed to find the secret"))?;
	let mut stdout = tokio::io::stdout();
	stdout
		.write_all(output.value.as_bytes())
		.await
		.map_err(|error| tg::error!(!error, "failed to write the value"))?;
	stdout
		.flush()
		.await
		.map_err(|error| tg::error!(!error, "failed to flush stdout"))?;
	Ok(())
}
