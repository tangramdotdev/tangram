use {tangram_cli_core::Cli, tangram_client::prelude::*, usage_rs as usage};

/// Print a secret's value.
#[derive(Clone, Debug, usage::Args)]
pub struct Args {
	/// The checksum that the value must match.
	#[usage(long)]
	pub checksum: Option<tg::Checksum>,

	#[usage(flatten)]
	pub location: tangram_cli_core::location::Args,

	pub secret: tg::secret::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let client = cli.client().await?;
	let arg = tg::secret::read::Arg {
		checksum: args.checksum,
		location: args.location.get(),
	};
	let output = client
		.try_read_secret(&args.secret, arg)
		.await
		.map_err(|error| tg::error!(!error, secret = %args.secret, "failed to read the secret"))?
		.ok_or_else(|| tg::error!(secret = %args.secret, "failed to find the secret"))?;
	tangram_cli_core::output::write(None, output.value.as_bytes()).await
}
