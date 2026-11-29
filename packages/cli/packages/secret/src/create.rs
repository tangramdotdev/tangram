use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Create a secret with a value that is read from stdin, or prompted for without echo on a terminal, and print its checksum.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub ancestors: tangram_cli_core::node::Ancestors,

	#[command(flatten)]
	pub location: tangram_cli_core::location::Args,

	#[command(flatten)]
	pub output: tangram_cli_core::print::OutputOptions,

	#[command(flatten)]
	pub print: tangram_cli_core::print::Options,

	#[arg(index = 1)]
	pub specifier: tg::Specifier,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let value = crate::value::read().await?;
	let client = cli.client().await?;
	let arg = tg::secret::create::Arg {
		ancestors: args.ancestors.get(),
		location: args.location.get(),
		specifier: args.specifier.clone(),
		value,
	};
	let output = client.create_secret(arg).await.map_err(
		|error| tg::error!(!error, specifier = %args.specifier, "failed to create the secret"),
	)?;
	if args.output.verbose {
		cli.print_serde(output.data, args.print).await?;
	} else {
		Cli::print_display(output.data.checksum);
	}
	Ok(())
}
