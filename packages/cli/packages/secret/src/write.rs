use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Replace a secret's value with one that is read from stdin, or prompted for without echo on a terminal, and print its checksum.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[arg(index = 1)]
	pub secret: tg::secret::Selector,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let value = crate::value::read().await?;
	let client = cli.client().await?;
	let arg = tg::secret::write::Arg { value };
	let output = client
		.try_write_secret(&args.secret, arg)
		.await
		.map_err(|error| tg::error!(!error, secret = %args.secret, "failed to write the secret"))?
		.ok_or_else(|| tg::error!(secret = %args.secret, "failed to find the secret"))?;
	if args.output.verbose {
		cli.print_serde(output.data, args.print).await?;
	} else {
		Cli::print_display(output.data.checksum);
	}
	Ok(())
}
