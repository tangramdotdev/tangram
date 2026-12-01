use {tangram_cli_core::Cli, tangram_client::prelude::*};

/// Print the current principal.
#[derive(Clone, Debug, clap::Args)]
#[group(skip)]
pub struct Args {
	#[command(flatten)]
	pub location: tangram_cli_core::location::Args,
}

pub async fn run(cli: &mut Cli, args: Args) -> tg::Result<()> {
	let location = args.location.to_location()?;
	let client = cli.client().await?;
	let arg = tg::whoami::Arg {
		location: location.map(Into::into),
	};
	let principal = client
		.whoami(arg)
		.await
		.map_err(|error| tg::error!(!error, "failed to get the principal"))?;
	Cli::print_display(principal);
	Ok(())
}
